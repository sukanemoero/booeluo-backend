package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Configurable schema (postgres.schema): pools bound with SearchPath like
// PoolConfig does, schemas created only by the migrator (CreateSchema).

// schemaName returns a random, valid, not yet existing schema name and
// drops the schema (if created) when the test ends.
func schemaName(t *testing.T, admin *pgx.Conn) string {
	t.Helper()
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "its_" + hex.EncodeToString(b[:])
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+pgx.Identifier{name}.Sanitize()+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", name, err)
		}
	})
	return name
}

func adminConn(t *testing.T) *pgx.Conn {
	t.Helper()
	dsn := os.Getenv(testDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping PostgreSQL integration test", testDSNEnv)
	}
	t.Parallel()
	c, err := pgx.Connect(testCtx(t), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// Registered first, so it runs after the schema drops.
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// schemaPool returns a pool whose search_path is SearchPath(schema), the
// value PoolConfig sets; the schema may not exist.
func schemaPool(t *testing.T, schema string) *pgxpool.Pool {
	t.Helper()
	pc, err := pgxpool.ParseConfig(os.Getenv(testDSNEnv))
	if err != nil {
		t.Fatal(err)
	}
	sp, err := SearchPath(schema)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = sp
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 4
	pool, err := Connect(testCtx(t), pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func schemaExists(t *testing.T, admin *pgx.Conn, name string) bool {
	t.Helper()
	var ok bool
	if err := admin.QueryRow(testCtx(t), "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", name).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func tableIn(t *testing.T, admin *pgx.Conn, schema, table string) bool {
	t.Helper()
	var ok bool
	if err := admin.QueryRow(testCtx(t), "SELECT to_regclass(quote_ident($1) || '.' || quote_ident($2)) IS NOT NULL", schema, table).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func schemaMigrator(t *testing.T, pool *pgxpool.Pool, schema string, create bool) *Migrator {
	t.Helper()
	m, err := NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.CreateSchema = create
	return m
}

// A missing schema is never silently replaced by public: Apply without
// CreateSchema fails with ErrSchemaMissing and changes nothing; Verify,
// the readiness check and the health check report it (schema_missing).
func TestIntegrationSchemaMissing(t *testing.T) {
	admin := adminConn(t)
	ctx := testCtx(t)
	name := schemaName(t, admin)
	pool := schemaPool(t, name)
	publicHadHistory := tableIn(t, admin, "public", "schema_migrations")

	// The trap this guards against: PostgreSQL skips the missing schema.
	var current string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&current); err != nil || current != "public" {
		t.Fatalf("current_schema() = %q, %v; want the public fallback", current, err)
	}

	_, err := schemaMigrator(t, pool, name, false).Apply(ctx)
	wantErr(t, err, ErrSchemaMissing)
	if schemaExists(t, admin, name) {
		t.Fatal("schema created without CreateSchema")
	}
	if !publicHadHistory && tableIn(t, admin, "public", "schema_migrations") {
		t.Fatal("migrations went to public")
	}
	wantErr(t, schemaMigrator(t, pool, name, false).Verify(ctx), ErrSchemaMissing)

	r, err := NewReadiness(pool, name)
	if err != nil {
		t.Fatal(err)
	}
	wantErr(t, r.Ready(ctx), ErrSchemaMissing)

	check, err := NewSchemaCheck(pool, name)
	if err != nil {
		t.Fatal(err)
	}
	if res := check.Check(ctx); res.Status != health.StatusFailing || res.Code != CodeSchemaMissing {
		t.Fatalf("schema check on a missing schema: %+v", res)
	}

	// An existing schema that is not the pool's current schema (a
	// migrator configured for another schema than the pool) is reported
	// the same way.
	other := schemaName(t, admin)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{other}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	wantErr(t, schemaMigrator(t, schemaPool(t, other), name, false).Verify(ctx), ErrSchemaMissing)
}

// An existing but unmigrated schema is schema_not_ready; after Apply with
// CreateSchema it is ready, and CreateSchema on an existing schema is a
// no-op.
func TestIntegrationSchemaCreateAndVerify(t *testing.T) {
	admin := adminConn(t)
	ctx := testCtx(t)
	name := schemaName(t, admin)
	pool := schemaPool(t, name)
	check, err := NewSchemaCheck(pool, name)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	wantErr(t, schemaMigrator(t, pool, name, false).Verify(ctx), ErrSchemaNotMigrated)
	if res := check.Check(ctx); res.Status != health.StatusFailing || res.Code != health.CodeSchemaNotReady {
		t.Fatalf("schema check on an unmigrated schema: %+v", res)
	}
	if _, err := admin.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}

	applied, err := schemaMigrator(t, pool, name, true).Apply(ctx)
	if err != nil || len(applied) == 0 {
		t.Fatalf("apply with CreateSchema = %v, %v", applied, err)
	}
	if !schemaExists(t, admin, name) || !tableIn(t, admin, name, "schema_migrations") || !tableIn(t, admin, name, "jobs") {
		t.Fatal("schema or tables missing after Apply")
	}
	if err := schemaMigrator(t, pool, name, false).Verify(ctx); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if res := check.Check(ctx); res.Status != health.StatusOK {
		t.Fatalf("schema check after migration: %+v", res)
	}
	// Re-running (with or without CreateSchema) is a no-op.
	for _, create := range []bool{true, false} {
		if applied, err := schemaMigrator(t, pool, name, create).Apply(ctx); err != nil || len(applied) != 0 {
			t.Fatalf("re-apply (create=%v) = %v, %v", create, applied, err)
		}
	}
	// Dropping the history makes it schema_not_ready again.
	if _, err := admin.Exec(ctx, "DROP TABLE "+pgx.Identifier{name, "schema_migrations"}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if res := check.Check(ctx); res.Status != health.StatusFailing || res.Code != health.CodeSchemaNotReady {
		t.Fatalf("schema check without history: %+v", res)
	}
}

// Two environments share one database: each schema is migrated
// independently, data is invisible across schemas and embeddings (pgvector
// in public) work in both.
func TestIntegrationTwoSchemasOneDatabase(t *testing.T) {
	admin := adminConn(t)
	ctx := testCtx(t)
	nameA, nameB := schemaName(t, admin), schemaName(t, admin)
	poolA, poolB := schemaPool(t, nameA), schemaPool(t, nameB)
	for _, x := range []struct {
		pool *pgxpool.Pool
		name string
	}{{poolA, nameA}, {poolB, nameB}} {
		if _, err := schemaMigrator(t, x.pool, x.name, true).Apply(ctx); err != nil {
			t.Fatalf("migrate %s: %v", x.name, err)
		}
		if err := schemaMigrator(t, x.pool, x.name, false).Verify(ctx); err != nil {
			t.Fatalf("verify %s: %v", x.name, err)
		}
		var current string
		if err := x.pool.QueryRow(ctx, "SELECT current_schema()").Scan(&current); err != nil || current != x.name {
			t.Fatalf("current_schema() = %q, %v; want %s", current, err, x.name)
		}
	}

	// Data written in A, including an embedding, is visible only in A.
	fa := &fixture{pool: poolA, assets: NewAssetStore(poolA), profiles: NewProfileStore(poolA),
		jobs: NewJobStore(poolA), steps: NewStepStore(poolA)}
	var err error
	fa.asset, _, err = fa.assets.Register(ctx, content("images/cat.png", "cat-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	fa.profile = jobs.Profile{ID: "mock-embedding-v1", Capability: jobs.CapabilityEmbedding, Provider: "mock",
		Model: "sha256-mock", ModelRevision: "1", Dimension: testDim, PreprocessingFingerprint: "raw-bytes-v1"}
	if _, err := fa.profiles.Register(ctx, fa.profile); err != nil {
		t.Fatal(err)
	}
	j, s := fa.createJob(t, "key-a", 3)
	l := fa.claim(t, fa.queue(t, s.ID), "w-a", time.Minute)
	if _, err := fa.steps.CompleteEmbedding(ctx, l, goodVector); err != nil {
		t.Fatalf("complete embedding in %s: %v", nameA, err)
	}
	if got, _ := fa.jobs.Get(ctx, j.ID); got.State != jobs.StateSucceeded {
		t.Fatalf("job in A = %+v", got)
	}
	rec, err := NewResultStore(poolA).EffectiveEmbedding(ctx, fa.asset.ID, fa.asset.Revision, fa.profile.ID)
	if err != nil || rec.Dimension != testDim {
		t.Fatalf("effective embedding in A = %+v, %v", rec, err)
	}
	var text string
	if err := poolA.QueryRow(ctx, "SELECT embedding::text FROM embeddings").Scan(&text); err != nil || text != "[0.1,-0.2,0.3,0.4]" {
		t.Fatalf("stored embedding in A = %q, %v", text, err)
	}

	fb := &fixture{pool: poolB}
	for _, table := range []string{"assets", "provider_profiles", "jobs", "job_steps", "job_events", "outbox", "embeddings"} {
		if n := fa.count(t, "SELECT count(*) FROM "+table); n == 0 && table != "outbox" {
			t.Errorf("%s: no rows in A", table)
		}
		if n := fb.count(t, "SELECT count(*) FROM "+table); n != 0 {
			t.Errorf("%s: %d rows visible from B", table, n)
		}
	}
	if _, err := NewJobStore(poolB).Get(ctx, j.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("job of A read through B: %v", err)
	}
	// The same natural keys can exist in both schemas independently.
	if _, created, err := NewAssetStore(poolB).Register(ctx, content("images/cat.png", "cat-bytes")); err != nil || !created {
		t.Fatalf("register in B: created=%v err=%v", created, err)
	}
	// pgvector stays in public; neither schema has its own copy.
	var extSchema string
	if err := admin.QueryRow(ctx, "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector'").Scan(&extSchema); err != nil || extSchema != "public" {
		t.Fatalf("vector extension schema = %q, %v", extSchema, err)
	}
}
