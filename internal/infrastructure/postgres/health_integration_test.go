package postgres

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationHealthChecks(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	schema, err := NewSchemaCheck(pool, testSchema(t, pool))
	if err != nil {
		t.Fatal(err)
	}
	db := NewDatabaseCheck(pool)
	if r := db.Check(ctx); r.Status != health.StatusOK {
		t.Fatalf("postgres: %+v", r)
	}
	if r := schema.Check(ctx); r.Status != health.StatusFailing || r.Code != health.CodeSchemaNotReady {
		t.Fatalf("schema before migration: %+v", r)
	}
	m, err := NewMigrator(pool, testSchema(t, pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if r := schema.Check(ctx); r.Status != health.StatusOK {
		t.Fatalf("schema after migration: %+v", r)
	}

	f := &fixture{pool: pool, profiles: NewProfileStore(pool)}
	want := jobs.Profile{ID: "mock-embedding-v1", Capability: jobs.CapabilityEmbedding, Provider: "mock",
		Model: "sha256-mock", ModelRevision: "1", Dimension: testDim, PreprocessingFingerprint: "raw-bytes-v1"}
	pc := NewProfileCheck(f.profiles, want)
	if r := pc.Check(ctx); r.Status != health.StatusFailing || r.Code != CodeProfileMissing {
		t.Fatalf("profile before registration: %+v", r)
	}
	if _, err := f.profiles.Register(ctx, want); err != nil {
		t.Fatal(err)
	}
	if r := pc.Check(ctx); r.Status != health.StatusOK {
		t.Fatalf("profile: %+v", r)
	}
	other := want
	other.ModelRevision = "other"
	if r := NewProfileCheck(f.profiles, other).Check(ctx); r.Status != health.StatusFailing || r.Code != CodeProfileMismatch {
		t.Fatalf("profile mismatch: %+v", r)
	}

	// An unreachable database.
	cfg := pool.Config().Copy()
	cfg.ConnConfig.Host, cfg.ConnConfig.Port = "127.0.0.1", 1
	dead, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer dead.Close()
	deadSchema, _ := NewSchemaCheck(dead, testSchema(t, pool))
	for _, c := range []health.Checker{NewDatabaseCheck(dead), deadSchema, NewProfileCheck(NewProfileStore(dead), want)} {
		if r := c.Check(ctx); r.Status != health.StatusFailing || r.Code != health.CodeDatabaseUnavailable {
			t.Fatalf("%s on a dead database: %+v", c.Name(), r)
		}
	}
}
