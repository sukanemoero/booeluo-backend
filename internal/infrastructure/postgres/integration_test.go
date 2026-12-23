package postgres

// Integration tests against a real PostgreSQL with pgvector. They are skipped
// unless BOOELUO_TEST_POSTGRES_DSN is set (see `make test-integration`). Each
// test creates its own schema (search_path "<schema>, public"), so tests run
// in parallel without sharing state, and drops it afterwards.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const testDSNEnv = "BOOELUO_TEST_POSTGRES_DSN"

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// emptySchemaPool returns a pool bound to a fresh, empty schema.
func emptySchemaPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv(testDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping PostgreSQL integration test", testDSNEnv)
	}
	t.Parallel()
	ctx := testCtx(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "it_" + hex.EncodeToString(b[:])

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		if _, err := admin.Exec(c, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(c)
	})

	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 8 // modest: up to -parallel tests share r1-pg (C1 OOM)
	pool, err := Connect(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	registerTestSchema(t, pool, schema)
	return pool
}

// testSchemas maps each test pool to the schema its search_path selects,
// so migrators and checks are always given the real per-test schema.
var testSchemas sync.Map

func registerTestSchema(t *testing.T, pool *pgxpool.Pool, schema string) {
	t.Helper()
	testSchemas.Store(pool, schema)
	t.Cleanup(func() { testSchemas.Delete(pool) })
}

// testSchema returns the schema registered for pool by emptySchemaPool.
func testSchema(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	v, ok := testSchemas.Load(pool)
	if !ok {
		t.Fatal("pool has no registered test schema")
	}
	return v.(string)
}

// testMigrator returns a migrator for ms in pool's test schema.
func testMigrator(t *testing.T, pool *pgxpool.Pool, ms []Migration) *Migrator {
	t.Helper()
	m, err := newMigrator(pool, testSchema(t, pool), ms, nil)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func migratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := emptySchemaPool(t)
	m, err := NewMigrator(pool, testSchema(t, pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(testCtx(t)); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

type fixture struct {
	pool     *pgxpool.Pool
	assets   *AssetStore
	profiles *ProfileStore
	jobs     *JobStore
	steps    *StepStore
	asset    jobs.Asset
	profile  jobs.Profile
}

const testDim = 4

var goodVector = []float32{0.1, -0.2, 0.3, 0.4}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	pool := migratedPool(t)
	ctx := testCtx(t)
	f := &fixture{pool: pool, assets: NewAssetStore(pool), profiles: NewProfileStore(pool),
		jobs: NewJobStore(pool), steps: NewStepStore(pool)}
	var err error
	f.asset, _, err = f.assets.Register(ctx, content("images/cat.png", "cat-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	f.profile = jobs.Profile{ID: "mock-embedding-v1", Capability: jobs.CapabilityEmbedding, Provider: "mock",
		Model: "sha256-mock", ModelRevision: "1", Dimension: testDim, PreprocessingFingerprint: "raw-bytes-v1"}
	if _, err := f.profiles.Register(ctx, f.profile); err != nil {
		t.Fatal(err)
	}
	return f
}

func content(ref, data string) jobs.AssetContent {
	return jobs.AssetContent{SourceType: jobs.SourceFixture, StorageRef: ref, Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))}
}

func (f *fixture) newJobRequest(key string, maxAttempts int) jobs.NewJob {
	steps := []jobs.StepSpec{{Name: "embedding", ProfileID: f.profile.ID, MaxAttempts: maxAttempts}}
	hash, err := jobs.JobRequest{AssetID: f.asset.ID, AssetRevision: f.asset.Revision, PlanVersion: "p0-embedding-v1",
		ProfileBindings: jobs.ProfileBindings(steps)}.Hash()
	if err != nil {
		panic(err)
	}
	return jobs.NewJob{
		Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: key,
		RequestHash:   hash,
		AssetID:       f.asset.ID,
		AssetRevision: f.asset.Revision,
		PlanVersion:   "p0-embedding-v1",
		Plan:          json.RawMessage(`{"steps":[{"name":"embedding","profile":"mock-embedding-v1"}]}`),
		Steps:         steps,
	}
}

func (f *fixture) createJob(t *testing.T, key string, maxAttempts int) (jobs.Job, jobs.Step) {
	t.Helper()
	ctx := testCtx(t)
	j, created, err := f.jobs.Create(ctx, f.newJobRequest(key, maxAttempts))
	if err != nil || !created {
		t.Fatalf("create job: created=%v err=%v", created, err)
	}
	steps, err := f.jobs.Steps(ctx, j.ID)
	if err != nil || len(steps) != 1 {
		t.Fatalf("steps: %v %v", steps, err)
	}
	return j, steps[0]
}

// testMessage builds the real versioned dispatch envelope.
var testMessage = DispatchMessage("")

func (f *fixture) queue(t *testing.T, stepID string) jobs.Dispatch {
	t.Helper()
	d, err := f.steps.Queue(testCtx(t), stepID, testMessage)
	if err != nil {
		t.Fatalf("queue: %v", err)
	}
	return d
}

func (f *fixture) claim(t *testing.T, d jobs.Dispatch, owner string, lease time.Duration) jobs.Lease {
	t.Helper()
	l, err := f.steps.Claim(testCtx(t), ClaimRequest{StepID: d.StepID, DispatchGeneration: d.DispatchGeneration, Owner: owner, Lease: lease})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return l
}

func (f *fixture) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(testCtx(t), sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", sql, err)
	}
	return n
}

func (f *fixture) step(t *testing.T, id string) jobs.Step {
	t.Helper()
	s, err := f.steps.Get(testCtx(t), id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want %v", err, target)
	}
}

// --- migrations ---------------------------------------------------------------

func TestIntegrationMigrate(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	m, err := NewMigrator(pool, testSchema(t, pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantErr(t, m.Verify(ctx), ErrSchemaNotMigrated)

	applied, err := m.Apply(ctx)
	if err != nil || len(applied) != len(m.migrations) || applied[0] != 1 {
		t.Fatalf("first apply = %v, %v", applied, err)
	}
	if err := m.Verify(ctx); err != nil {
		t.Fatalf("verify after apply: %v", err)
	}
	again, err := m.Apply(ctx)
	if err != nil || len(again) != 0 {
		t.Fatalf("second apply = %v, %v (want no-op)", again, err)
	}
	for _, table := range []string{"assets", "asset_revisions", "provider_profiles", "jobs", "job_steps", "job_events", "outbox", "embeddings"} {
		var ok bool
		if err := pool.QueryRow(ctx, "SELECT to_regclass(quote_ident(current_schema()) || '.' || $1) IS NOT NULL", table).Scan(&ok); err != nil || !ok {
			t.Errorf("table %s missing in current schema (%v)", table, err)
		}
	}

	// A migration known to the binary but not applied is reported as pending.
	extra := append(append([]Migration(nil), m.migrations...), Migration{Version: len(m.migrations) + 1, Name: "next", SQL: "SELECT 1", Checksum: hex.EncodeToString(make([]byte, 32))})
	wantErr(t, testMigrator(t, pool, extra).Verify(ctx), ErrSchemaNotMigrated)
}

func TestIntegrationMigrateConcurrent(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	schema := testSchema(t, pool)
	var total atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() {
			m, err := NewMigrator(pool, schema, nil)
			if err == nil {
				var applied []int
				applied, err = m.Apply(ctx)
				total.Add(int64(len(applied)))
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	ms, _ := Migrations()
	if total.Load() != int64(len(ms)) {
		t.Fatalf("applied %d migrations in total, want %d", total.Load(), len(ms))
	}
}

func TestIntegrationMigrateLockTimeout(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	// Another migrator holds the database-wide migration lock.
	holder, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLockKey); err != nil {
		t.Fatal(err)
	}
	held := true
	unlock := func() {
		if held {
			held = false
			if _, err := holder.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", migrationLockKey); err != nil {
				t.Errorf("unlock: %v", err)
			}
			holder.Release()
		}
	}
	t.Cleanup(unlock)

	m, err := NewMigrator(pool, testSchema(t, pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	m.LockTimeout = 300 * time.Millisecond
	applied, err := m.Apply(ctx)
	wantErr(t, err, ErrMigrationLockTimeout)
	if len(applied) != 0 {
		t.Fatalf("applied %v while locked out", applied)
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass(quote_ident(current_schema()) || '.schema_migrations') IS NOT NULL").Scan(&exists); err != nil || exists {
		t.Fatalf("schema changed while locked out: exists=%v err=%v", exists, err)
	}

	// Once the holder releases the lock, the same migrator proceeds.
	unlock()
	m.LockTimeout = 0 // default
	if applied, err := m.Apply(ctx); err != nil || len(applied) != len(m.migrations) {
		t.Fatalf("apply after release = %v, %v", applied, err)
	}
}

func TestIntegrationForeignKeyNames(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	rows, err := pool.Query(ctx, `SELECT conname FROM pg_constraint
		WHERE contype = 'f' AND connamespace = current_schema()::regnamespace`)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
		if _, ok := foreignKeyErrors[n]; !ok {
			t.Errorf("foreign key %s has no domain error mapping", n)
		}
	}
	for n := range foreignKeyErrors {
		if !got[n] {
			t.Errorf("mapped foreign key %s does not exist in the schema", n)
		}
	}
}

func TestIntegrationMigrateIncompatible(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	m, _ := NewMigrator(pool, testSchema(t, pool), nil)

	// Embedded file changed after it was applied.
	tampered := append([]Migration(nil), m.migrations...)
	tampered[0].SQL += "\n-- edited"
	sum := sha256.Sum256([]byte(tampered[0].SQL))
	tampered[0].Checksum = hex.EncodeToString(sum[:])
	_, err := testMigrator(t, pool, tampered).Apply(ctx)
	wantErr(t, err, ErrSchemaIncompatible)
	wantErr(t, testMigrator(t, pool, tampered).Verify(ctx), ErrSchemaIncompatible)

	// Recorded checksum tampered in the database.
	if _, err := pool.Exec(ctx, "UPDATE schema_migrations SET checksum = repeat('0', 64) WHERE version = 1"); err != nil {
		t.Fatal(err)
	}
	_, err = m.Apply(ctx)
	wantErr(t, err, ErrSchemaIncompatible)
	wantErr(t, m.Verify(ctx), ErrSchemaIncompatible)
	if _, err := pool.Exec(ctx, "UPDATE schema_migrations SET checksum = $1 WHERE version = 1", m.migrations[0].Checksum); err != nil {
		t.Fatal(err)
	}

	// Unknown newer migration recorded by a newer binary.
	if _, err := pool.Exec(ctx, "INSERT INTO schema_migrations (version, name, checksum) VALUES (999, 'future', repeat('a', 64))"); err != nil {
		t.Fatal(err)
	}
	_, err = m.Apply(ctx)
	wantErr(t, err, ErrSchemaIncompatible)
	wantErr(t, m.Verify(ctx), ErrSchemaIncompatible)
}

// --- transactions and uniqueness --------------------------------------------------

func TestIntegrationWithTxRollback(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	boom := errors.New("boom")
	err := WithTx(ctx, f.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO assets (source_type, source_key) VALUES ('fixture', 'rollback.png')"); err != nil {
			return err
		}
		return boom
	})
	wantErr(t, err, boom)

	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic was not re-raised")
			}
		}()
		_ = WithTx(ctx, f.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "INSERT INTO assets (source_type, source_key) VALUES ('fixture', 'panic.png')"); err != nil {
				return err
			}
			panic("boom")
		})
	}()
	if n := f.count(t, "SELECT count(*) FROM assets WHERE source_key IN ('rollback.png', 'panic.png')"); n != 0 {
		t.Fatalf("rolled back rows visible: %d", n)
	}

	// A failing step insert rolls back the whole job creation.
	req := f.newJobRequest("rollback-key", 3)
	req.Steps = append(req.Steps, jobs.StepSpec{Name: "other", ProfileID: "missing-profile", MaxAttempts: 1})
	_, _, err = f.jobs.Create(ctx, req)
	wantErr(t, err, jobs.ErrNotFound)
	if n := f.count(t, "SELECT count(*) FROM jobs") + f.count(t, "SELECT count(*) FROM job_steps") + f.count(t, "SELECT count(*) FROM job_events"); n != 0 {
		t.Fatalf("partial job creation persisted: %d rows", n)
	}
}

func TestIntegrationRegisterFixture(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	a, created, err := f.assets.Register(ctx, content("images/cat.png", "cat-bytes"))
	if err != nil || created || a.ID != f.asset.ID {
		t.Fatalf("re-register = %+v created=%v err=%v", a, created, err)
	}
	_, _, err = f.assets.Register(ctx, content("images/cat.png", "other-bytes"))
	wantErr(t, err, jobs.ErrConflict)
	_, _, err = f.assets.Register(ctx, content("../escape.png", "x"))
	wantErr(t, err, jobs.ErrInvalidArgument)

	// Re-registering an invalidated revision or a deleted asset is an
	// explicit error, not a silent no-op, and does not revive it.
	bird, _, err := f.assets.Register(ctx, content("images/bird.png", "bird"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.assets.InvalidateRevision(ctx, bird.ID, 1); err != nil {
		t.Fatal(err)
	}
	_, created, err = f.assets.Register(ctx, content("images/bird.png", "bird"))
	wantErr(t, err, jobs.ErrInputInvalidated)
	if created {
		t.Error("created reported for an invalidated asset")
	}
	if got, err := f.assets.Get(ctx, bird.ID); err != nil || got.RevisionLifecycle != jobs.RevisionInvalidated || got.Generation != 2 {
		t.Fatalf("invalidated asset = %+v, %v", got, err)
	}
	_, _, err = f.assets.Register(ctx, content("images/bird.png", "other"))
	wantErr(t, err, jobs.ErrConflict)
	fish, _, err := f.assets.Register(ctx, content("images/fish.png", "fish"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, "UPDATE assets SET lifecycle = 'deleted', generation = generation + 1 WHERE id = $1", fish.ID); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.assets.Register(ctx, content("images/fish.png", "fish"))
	wantErr(t, err, jobs.ErrInputInvalidated)

	// Invalidation of unknown assets or revisions.
	wantErr(t, f.assets.InvalidateRevision(ctx, "00000000-0000-0000-0000-000000000000", 1), jobs.ErrNotFound)
	wantErr(t, f.assets.InvalidateRevision(ctx, f.asset.ID, 2), jobs.ErrNotFound)
	wantErr(t, f.assets.InvalidateRevision(ctx, "not-a-uuid", 1), jobs.ErrInvalidArgument)
	// Idempotent: a second invalidation does not bump the generation again.
	if err := f.assets.InvalidateRevision(ctx, bird.ID, 1); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.assets.Get(ctx, bird.ID); got.Generation != 2 {
		t.Fatalf("repeated invalidation bumped generation to %d", got.Generation)
	}

	// Concurrent registration of the same new key creates one asset.
	var wg sync.WaitGroup
	ids := make(chan string, 8)
	for range 8 {
		wg.Go(func() {
			a, _, err := f.assets.Register(ctx, content("images/dog.png", "dog"))
			if err != nil {
				t.Error(err)
				return
			}
			ids <- a.ID
		})
	}
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Fatalf("concurrent registration produced %d assets", len(seen))
	}
	if a.Content.SHA256 != sha256.Sum256([]byte("cat-bytes")) || a.Revision != 1 || a.Generation != 1 {
		t.Errorf("asset = %+v", a)
	}
}

func TestIntegrationProfiles(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	created, err := f.profiles.Register(ctx, f.profile)
	if err != nil || created {
		t.Fatalf("re-register identical profile: created=%v err=%v", created, err)
	}
	changed := f.profile
	changed.Dimension = 8
	_, err = f.profiles.Register(ctx, changed)
	wantErr(t, err, jobs.ErrConflict)
	_, err = f.pool.Exec(ctx, "UPDATE provider_profiles SET dimension = 8 WHERE id = $1", f.profile.ID)
	if pgCode(err) != pgIntegrityViolation {
		t.Fatalf("profile update not blocked: %v", err)
	}
	got, err := f.profiles.Get(ctx, f.profile.ID)
	if err != nil || got != f.profile {
		t.Fatalf("Get = %+v, %v", got, err)
	}
}

func TestIntegrationJobIdempotency(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, _ := f.createJob(t, "key-1", 3)
	if j.State != jobs.StatePending || j.AssetGeneration != 1 || j.LastEventSeq != 1 {
		t.Errorf("job = %+v", j)
	}

	again, created, err := f.jobs.Create(ctx, f.newJobRequest("key-1", 3))
	if err != nil || created || again.ID != j.ID {
		t.Fatalf("replay = %v created=%v err=%v", again.ID, created, err)
	}
	other := f.newJobRequest("key-1", 3)
	other.RequestHash = jobs.RequestHash("different")
	_, _, err = f.jobs.Create(ctx, other)
	wantErr(t, err, jobs.ErrConflict)

	// Same key under another principal is a different request identity.
	p2 := f.newJobRequest("key-1", 3)
	p2.Principal = "someone-else"
	j2, created, err := f.jobs.Create(ctx, p2)
	if err != nil || !created || j2.ID == j.ID {
		t.Fatalf("other principal: %v created=%v err=%v", j2.ID, created, err)
	}

	// Concurrent identical requests create exactly one job.
	var wg sync.WaitGroup
	ids := make(chan string, 10)
	for range 10 {
		wg.Go(func() {
			j, _, err := f.jobs.Create(ctx, f.newJobRequest("key-concurrent", 3))
			if err != nil {
				t.Error(err)
				return
			}
			ids <- j.ID
		})
	}
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 || f.count(t, "SELECT count(*) FROM jobs WHERE idempotency_key = 'key-concurrent'") != 1 {
		t.Fatalf("concurrent creates produced %d jobs", len(seen))
	}

	// New jobs for an invalidated revision are refused; replays still work.
	if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.jobs.Create(ctx, f.newJobRequest("key-after-invalidate", 3))
	wantErr(t, err, jobs.ErrInputInvalidated)
	if _, created, err := f.jobs.Create(ctx, f.newJobRequest("key-1", 3)); err != nil || created {
		t.Fatalf("replay after invalidation: created=%v err=%v", created, err)
	}
}

func TestIntegrationUniqueConstraints(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, s := f.createJob(t, "key-u", 3)

	_, err := f.pool.Exec(ctx, "INSERT INTO job_steps (job_id, name, max_attempts) VALUES ($1, 'embedding', 1)", j.ID)
	if pgCode(err) != pgUniqueViolation {
		t.Fatalf("duplicate logical step: %v", err)
	}

	d := f.queue(t, s.ID)
	_, err = f.pool.Exec(ctx, `INSERT INTO outbox (message_id, subject, schema_version, payload)
		VALUES ($1, 'imagegraph.jobs.embedding', 1, '{}')`, d.MessageID)
	if pgCode(err) != pgUniqueViolation {
		t.Fatalf("duplicate outbox message_id: %v", err)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE message_id = $1 AND status = 'pending' AND step_id = $2", d.MessageID, s.ID); n != 1 {
		t.Fatalf("outbox rows = %d", n)
	}
	var payload map[string]any
	if err := f.pool.QueryRow(ctx, "SELECT payload FROM outbox WHERE message_id = $1", d.MessageID).Scan(&payload); err != nil ||
		payload["dispatch_generation"] != float64(1) || payload["message_id"] != d.MessageID {
		t.Fatalf("outbox payload = %v, %v", payload, err)
	}

	// Queueing an already queued step is not a legal transition and adds no outbox row.
	_, err = f.steps.Queue(ctx, s.ID, testMessage)
	wantErr(t, err, jobs.ErrInvalidTransition)
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE step_id = $1", s.ID); n != 1 {
		t.Fatalf("outbox rows after rejected queue = %d", n)
	}
}

// --- claim, lease and fencing --------------------------------------------------------

func TestIntegrationCompetingClaims(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, s := f.createJob(t, "key-c", 3)
	d := f.queue(t, s.ID)

	_, err := f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: d.DispatchGeneration + 1, Owner: "w-stale", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)

	const n = 16
	var wins, conflicts atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			<-start
			_, err := f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: d.DispatchGeneration, Owner: fmt.Sprintf("w-%d", i), Lease: time.Minute})
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, jobs.ErrConflict):
				conflicts.Add(1)
			default:
				t.Errorf("claim: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != n-1 {
		t.Fatalf("wins=%d conflicts=%d", wins.Load(), conflicts.Load())
	}
	st := f.step(t, s.ID)
	if st.State != jobs.StateRunning || st.Attempt != 1 || st.FencingToken != 1 || st.LeaseOwner == "" || st.LeaseExpiresAt == nil {
		t.Fatalf("step after claim = %+v", st)
	}
	if j, _ := f.jobs.Get(ctx, st.JobID); j.State != jobs.StateRunning {
		t.Fatalf("job state = %s", j.State)
	}
}

func TestIntegrationExpiredLease(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, s := f.createJob(t, "key-e", 3)
	// Claim and first renewal use long leases so they cannot expire on a slow
	// (e.g. -race, cold database) run; only the final renewal is short.
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)

	renewed, state, err := f.steps.Renew(ctx, l, 2*time.Minute)
	if err != nil || state != jobs.StateRunning || !renewed.ExpiresAt.After(l.ExpiresAt) {
		t.Fatalf("renew = %+v %s %v", renewed, state, err)
	}
	renewed, _, err = f.steps.Renew(ctx, renewed, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("shorten lease: %v", err)
	}
	// Waiting longer than the lease is deterministic: expiry uses DB time.
	time.Sleep(500 * time.Millisecond)

	_, _, err = f.steps.Renew(ctx, renewed, time.Minute)
	wantErr(t, err, jobs.ErrLeaseLost)
	_, err = f.steps.CompleteEmbedding(ctx, renewed, goodVector)
	wantErr(t, err, jobs.ErrLeaseLost)
	_, err = f.steps.Fail(ctx, renewed, jobs.Failure{Category: jobs.CategoryTransient, Code: "x"}, 0)
	wantErr(t, err, jobs.ErrLeaseLost)

	if st := f.step(t, s.ID); st.State != jobs.StateRunning || st.FencingToken != l.FencingToken {
		t.Fatalf("expired attempt changed the step: %+v", st)
	}
	if n := f.count(t, "SELECT count(*) FROM embeddings"); n != 0 {
		t.Fatalf("embeddings = %d", n)
	}
}

func TestIntegrationFencedAfterReclaim(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, s := f.createJob(t, "key-f", 3)
	old := f.claim(t, f.queue(t, s.ID), "w-old", 200*time.Millisecond)
	time.Sleep(400 * time.Millisecond)

	rec, err := f.steps.ReclaimExpired(ctx, 10, nil)
	if err != nil || len(rec) != 1 || rec[0].State != jobs.StateRetryWait || rec[0].Attempt != 1 {
		t.Fatalf("reclaim = %+v, %v", rec, err)
	}
	st := f.step(t, s.ID)
	if st.ErrorCode != jobs.CodeLeaseExpired || st.FencingToken != old.FencingToken+1 || st.LeaseOwner != "" || st.DueAt == nil {
		t.Fatalf("step after reclaim = %+v", st)
	}
	// Reclaim is not repeated.
	if rec, err := f.steps.ReclaimExpired(ctx, 10, nil); err != nil || len(rec) != 0 {
		t.Fatalf("second reclaim = %+v, %v", rec, err)
	}

	// Old attempt is fenced after reclaim, before any new claim.
	_, err = f.steps.CompleteEmbedding(ctx, old, goodVector)
	wantErr(t, err, jobs.ErrFenced)

	d2 := f.queue(t, s.ID)
	if d2.DispatchGeneration != 2 {
		t.Fatalf("generation = %d", d2.DispatchGeneration)
	}
	// The stale first dispatch cannot claim the redispatched step.
	_, err = f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: 1, Owner: "w-dup", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)

	cur := f.claim(t, d2, "w-new", time.Minute)
	if cur.Attempt != 2 || cur.FencingToken <= old.FencingToken {
		t.Fatalf("new lease = %+v", cur)
	}
	_, err = f.steps.CompleteEmbedding(ctx, old, goodVector)
	wantErr(t, err, jobs.ErrFenced)
	_, _, err = f.steps.Renew(ctx, old, time.Minute)
	wantErr(t, err, jobs.ErrFenced)
	// Same owner name but old token is still fenced.
	reused := old
	reused.Owner = "w-new"
	_, err = f.steps.CompleteEmbedding(ctx, reused, goodVector)
	wantErr(t, err, jobs.ErrFenced)

	res, err := f.steps.CompleteEmbedding(ctx, cur, goodVector)
	if err != nil || res.Reused {
		t.Fatalf("complete = %+v, %v", res, err)
	}
	var attempt int
	var token int64
	if err := f.pool.QueryRow(ctx, "SELECT attempt, fencing_token FROM embeddings WHERE id = $1", res.EmbeddingID).Scan(&attempt, &token); err != nil ||
		attempt != 2 || token != cur.FencingToken {
		t.Fatalf("provenance attempt=%d token=%d err=%v", attempt, token, err)
	}
}

func TestIntegrationReclaimExhaustsAttempts(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, s := f.createJob(t, "key-x", 1)
	f.claim(t, f.queue(t, s.ID), "w-1", 100*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	rec, err := f.steps.ReclaimExpired(ctx, 10, func(int) time.Duration { return time.Second })
	if err != nil || len(rec) != 1 || rec[0].State != jobs.StateFailed {
		t.Fatalf("reclaim = %+v, %v", rec, err)
	}
	st := f.step(t, s.ID)
	if st.State != jobs.StateFailed || st.FinishedAt == nil || st.ErrorCategory != jobs.CategoryTransient {
		t.Fatalf("step = %+v", st)
	}
	if got, _ := f.jobs.Get(ctx, j.ID); got.State != jobs.StateFailed || got.FinishedAt == nil {
		t.Fatalf("job = %+v", got)
	}
}

func TestIntegrationFailAndRetry(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, s := f.createJob(t, "key-r", 2)
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)

	_, err := f.steps.Fail(ctx, l, jobs.Failure{Category: "bogus", Code: "x"}, 0)
	wantErr(t, err, jobs.ErrInvalidArgument)

	state, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryTransient, Code: "provider_timeout", Message: "timed out"}, time.Hour)
	if err != nil || state != jobs.StateRetryWait {
		t.Fatalf("fail = %s, %v", state, err)
	}
	_, err = f.steps.Queue(ctx, s.ID, testMessage)
	wantErr(t, err, jobs.ErrInvalidTransition) // not due for an hour
	if _, err := f.pool.Exec(ctx, "UPDATE job_steps SET due_at = now() - interval '1 second' WHERE id = $1", s.ID); err != nil {
		t.Fatal(err)
	}
	l2 := f.claim(t, f.queue(t, s.ID), "w-2", time.Minute)
	// Transient failure on the last attempt is terminal.
	state, err = f.steps.Fail(ctx, l2, jobs.Failure{Category: jobs.CategoryTransient, Code: "provider_timeout"}, time.Second)
	if err != nil || state != jobs.StateFailed {
		t.Fatalf("final fail = %s, %v", state, err)
	}
	if got, _ := f.jobs.Get(ctx, j.ID); got.State != jobs.StateFailed {
		t.Fatalf("job state = %s", got.State)
	}

	// Permanent failure is terminal on the first attempt.
	j3, s3 := f.createJob(t, "key-p", 5)
	l3 := f.claim(t, f.queue(t, s3.ID), "w-3", time.Minute)
	state, err = f.steps.Fail(ctx, l3, jobs.Failure{Category: jobs.CategoryPermanent, Code: "input_hash_mismatch"}, 0)
	if err != nil || state != jobs.StateFailed {
		t.Fatalf("permanent fail = %s, %v", state, err)
	}
	if got, _ := f.jobs.Get(ctx, j3.ID); got.State != jobs.StateFailed {
		t.Fatalf("job state = %s", got.State)
	}
}

func TestIntegrationQueueRequiresDependencies(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	req := f.newJobRequest("key-dep", 1)
	req.Steps = []jobs.StepSpec{{Name: "decode", MaxAttempts: 1}, {Name: "embedding", DependsOn: []string{"decode"}, ProfileID: f.profile.ID, MaxAttempts: 1}}
	j, _, err := f.jobs.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	steps, _ := f.jobs.Steps(ctx, j.ID)
	var emb jobs.Step
	for _, s := range steps {
		if s.Name == "embedding" {
			emb = s
		}
	}
	_, err = f.steps.Queue(ctx, emb.ID, testMessage)
	wantErr(t, err, jobs.ErrInvalidTransition)
}

// --- result guards ---------------------------------------------------------------------

func TestIntegrationResultRejectedOnInvalidatedRevision(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, s := f.createJob(t, "key-i", 3)
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)
	if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
		t.Fatal(err)
	}
	_, err := f.steps.CompleteEmbedding(ctx, l, goodVector)
	wantErr(t, err, jobs.ErrInputInvalidated)
	if n := f.count(t, "SELECT count(*) FROM embeddings"); n != 0 {
		t.Fatalf("embeddings = %d", n)
	}
	if st := f.step(t, s.ID); st.State != jobs.StateRunning {
		t.Fatalf("step = %s", st.State)
	}

	// A generation bump alone (e.g. lifecycle change) also invalidates.
	t.Run("generation", func(t *testing.T) {
		f2 := newFixture(t)
		ctx := testCtx(t)
		_, s2 := f2.createJob(t, "key-g", 3)
		l2 := f2.claim(t, f2.queue(t, s2.ID), "w-1", time.Minute)
		if _, err := f2.pool.Exec(ctx, "UPDATE assets SET generation = generation + 1"); err != nil {
			t.Fatal(err)
		}
		_, err := f2.steps.CompleteEmbedding(ctx, l2, goodVector)
		wantErr(t, err, jobs.ErrInputInvalidated)
	})
}

func TestIntegrationResultRejectedOnCancel(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, s := f.createJob(t, "key-cancel", 3)
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)

	got, err := f.jobs.RequestCancel(ctx, j.ID)
	if err != nil || got.State != jobs.StateCancelRequested || got.CancelRequestedAt == nil {
		t.Fatalf("cancel = %+v, %v", got, err)
	}
	if _, state, err := f.steps.Renew(ctx, l, time.Minute); err != nil || state != jobs.StateCancelRequested {
		t.Fatalf("renew during cancel = %s, %v", state, err)
	}
	_, err = f.steps.CompleteEmbedding(ctx, l, goodVector)
	wantErr(t, err, jobs.ErrCanceled)
	if n := f.count(t, "SELECT count(*) FROM embeddings"); n != 0 {
		t.Fatalf("embeddings = %d", n)
	}
	if st := f.step(t, s.ID); st.State != jobs.StateCanceled {
		t.Fatalf("step = %s", st.State)
	}
	if got, _ := f.jobs.Get(ctx, j.ID); got.State != jobs.StateCanceled || got.FinishedAt == nil {
		t.Fatalf("job = %+v", got)
	}
	// The canceled step is never revived.
	_, err = f.steps.Queue(ctx, s.ID, testMessage)
	wantErr(t, err, jobs.ErrCanceled)
	if again, err := f.jobs.RequestCancel(ctx, j.ID); err != nil || again.State != jobs.StateCanceled {
		t.Fatalf("repeated cancel = %+v, %v", again, err)
	}

	// Cancel of a queued step: the dispatched message can no longer claim it.
	j2, s2 := f.createJob(t, "key-cancel-2", 3)
	d2 := f.queue(t, s2.ID)
	if _, err := f.jobs.RequestCancel(ctx, j2.ID); err != nil {
		t.Fatal(err)
	}
	_, err = f.steps.Claim(ctx, ClaimRequest{StepID: s2.ID, DispatchGeneration: d2.DispatchGeneration, Owner: "w-2", Lease: time.Minute})
	wantErr(t, err, jobs.ErrCanceled)
}

func TestIntegrationOneEffectiveEmbedding(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j1, s1 := f.createJob(t, "key-1", 3)
	_, s2 := f.createJob(t, "key-2", 3)
	l1 := f.claim(t, f.queue(t, s1.ID), "w-1", time.Minute)
	l2 := f.claim(t, f.queue(t, s2.ID), "w-2", time.Minute)

	r1, err := f.steps.CompleteEmbedding(ctx, l1, goodVector)
	if err != nil || r1.Reused {
		t.Fatalf("first = %+v, %v", r1, err)
	}
	r2, err := f.steps.CompleteEmbedding(ctx, l2, []float32{1, 1, 1, 1})
	if err != nil || !r2.Reused || r2.EmbeddingID != r1.EmbeddingID {
		t.Fatalf("second = %+v, %v", r2, err)
	}
	// Duplicate completion of an already succeeded attempt is fenced.
	_, err = f.steps.CompleteEmbedding(ctx, l1, goodVector)
	wantErr(t, err, jobs.ErrFenced)
	if n := f.count(t, "SELECT count(*) FROM embeddings"); n != 1 {
		t.Fatalf("embeddings = %d", n)
	}
	var text string
	var jobID string
	if err := f.pool.QueryRow(ctx, "SELECT embedding::text, job_id FROM embeddings").Scan(&text, &jobID); err != nil ||
		text != "[0.1,-0.2,0.3,0.4]" || jobID != j1.ID {
		t.Fatalf("stored embedding %q job %s err %v", text, jobID, err)
	}
	if got, _ := f.jobs.Get(ctx, j1.ID); got.State != jobs.StateSucceeded || got.FinishedAt == nil {
		t.Fatalf("job = %+v", got)
	}
	evs, err := f.jobs.ListEvents(ctx, j1.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, e := range evs {
		types = append(types, e.Type)
	}
	want := []string{EventJobAccepted, EventStepQueued, EventJobStateChanged, EventStepRunning, EventJobStateChanged, EventStepSucceeded, EventJobStateChanged}
	if fmt.Sprint(types) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", types, want)
	}
}

func TestIntegrationVectorValidation(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, s := f.createJob(t, "key-v", 3)
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)
	for name, v := range map[string][]float32{
		"dimension": {1, 2, 3},
		"nan":       {1, float32(math.NaN()), 0, 0},
		"inf":       {1, float32(math.Inf(-1)), 0, 0},
		"zero":      {0, 0, 0, 0},
		"subnormal": {1, math.SmallestNonzeroFloat32, 0, 0},
	} {
		_, err := f.steps.CompleteEmbedding(ctx, l, v)
		if !errors.Is(err, jobs.ErrInvalidVector) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if st := f.step(t, s.ID); st.State != jobs.StateRunning || f.count(t, "SELECT count(*) FROM embeddings") != 0 {
		t.Fatalf("invalid vector changed state: %+v", st)
	}
	// The database also rejects a vector whose dimension differs from the
	// profile's, independent of application validation.
	_, err := f.pool.Exec(ctx, `INSERT INTO embeddings (asset_id, asset_revision, profile_id, dimension, embedding, job_id, step_id, attempt, fencing_token)
		VALUES ($1, 1, $2, 4, '[1,2,3]'::public.vector, $3, $4, 1, 1)`, f.asset.ID, f.profile.ID, s.JobID, s.ID)
	if pgCode(err) != pgCheckViolation {
		t.Fatalf("dimension check: %v", err)
	}
	_, err = f.pool.Exec(ctx, `INSERT INTO embeddings (asset_id, asset_revision, profile_id, dimension, embedding, job_id, step_id, attempt, fencing_token)
		VALUES ($1, 1, $2, 3, '[1,2,3]'::public.vector, $3, $4, 1, 1)`, f.asset.ID, f.profile.ID, s.JobID, s.ID)
	if pgCode(err) != pgForeignKeyViolation || !errors.Is(mapErr(err), jobs.ErrInvalidVector) {
		t.Fatalf("profile dimension foreign key: %v", err)
	}
	// pgvector input errors on the cast used by CompleteEmbedding map to
	// ErrInvalidVector (22003 out of float32 range, 22P02 unparsable).
	for lit, code := range map[string]string{"[3.5e38,1,1,1]": pgNumericValueOutOfRange, "[1,x,1,1]": pgInvalidTextRepresentation} {
		var dims int
		err := f.pool.QueryRow(ctx, "SELECT vector_dims($1::text::public.vector)", lit).Scan(&dims)
		if pgCode(err) != code || !errors.Is(mapVectorErr(err), jobs.ErrInvalidVector) {
			t.Errorf("%s: %v", lit, err)
		}
	}
	if _, err := f.steps.CompleteEmbedding(ctx, l, goodVector); err != nil {
		t.Fatalf("valid vector: %v", err)
	}
}

func TestIntegrationStepIdentityImmutable(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, s := f.createJob(t, "key-imm", 3)
	j2, _ := f.createJob(t, "key-imm-2", 3)
	other := jobs.Profile{ID: "mock-embedding-v2", Capability: jobs.CapabilityEmbedding, Provider: "mock",
		Model: "sha256-mock", ModelRevision: "2", Dimension: testDim, PreprocessingFingerprint: "raw-bytes-v1"}
	if _, err := f.profiles.Register(ctx, other); err != nil {
		t.Fatal(err)
	}
	for name, set := range map[string]string{
		"job_id":       "job_id = '" + j2.ID + "'",
		"name":         "name = 'renamed'",
		"depends_on":   "depends_on = '{embedding}'",
		"profile_id":   "profile_id = 'mock-embedding-v2'",
		"profile_null": "profile_id = NULL",
		"max_attempts": "max_attempts = 5",
	} {
		_, err := f.pool.Exec(ctx, "UPDATE job_steps SET "+set+" WHERE id = $1", s.ID)
		if pgCode(err) != pgIntegrityViolation || !errors.Is(mapErr(err), jobs.ErrConflict) {
			t.Errorf("%s: update not rejected: %v", name, err)
		}
	}
	// Setting identity columns to their current values and changing
	// execution state are allowed.
	if _, err := f.pool.Exec(ctx, "UPDATE job_steps SET name = name, max_attempts = max_attempts, updated_at = now() WHERE id = $1", s.ID); err != nil {
		t.Fatalf("no-op identity update: %v", err)
	}
	l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)
	if _, err := f.steps.CompleteEmbedding(ctx, l, goodVector); err != nil {
		t.Fatalf("state updates blocked: %v", err)
	}
	st := f.step(t, s.ID)
	if st.State != jobs.StateSucceeded || st.Name != "embedding" || st.MaxAttempts != 3 || st.ProfileID != f.profile.ID || st.JobID != j.ID {
		t.Fatalf("step = %+v", st)
	}
}

// --- events -------------------------------------------------------------------------

func TestIntegrationEventCursor(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	j, _ := f.createJob(t, "key-ev", 1)

	const writers, perWriter = 8, 25
	var wg sync.WaitGroup
	done := make(chan struct{})
	readerErr := make(chan error, 1)
	// The reader replays from its cursor while writers commit concurrently;
	// it must never observe a gap (seq n+1 visible before seq n).
	go func() {
		var cursor int64
		for {
			// Sample done before reading: only a read that started after
			// every writer committed may end the replay.
			finished := false
			select {
			case <-done:
				finished = true
			default:
			}
			evs, err := f.jobs.ListEvents(ctx, j.ID, cursor, 50)
			if err != nil {
				readerErr <- err
				return
			}
			for _, e := range evs {
				if e.Seq != cursor+1 {
					readerErr <- fmt.Errorf("gap: cursor %d then seq %d", cursor, e.Seq)
					return
				}
				cursor = e.Seq
			}
			if finished && len(evs) == 0 {
				if cursor != 1+writers*perWriter {
					readerErr <- fmt.Errorf("reader stopped at %d", cursor)
					return
				}
				readerErr <- nil
				return
			}
		}
	}()
	for w := range writers {
		wg.Go(func() {
			for i := range perWriter {
				// Some transactions roll back after allocating a cursor;
				// that must not leave a gap.
				_ = WithTx(ctx, f.pool, func(tx pgx.Tx) error {
					if _, err := appendEvent(ctx, tx, j.ID, "test.rolled_back", nil); err != nil {
						return err
					}
					return errors.New("rollback")
				})
				if _, err := f.jobs.AppendEvent(ctx, j.ID, "test.event", map[string]int{"writer": w, "i": i}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	close(done)
	if err := <-readerErr; err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, "SELECT count(*) FROM job_events WHERE job_id = $1 AND type = 'test.rolled_back'", j.ID); n != 0 {
		t.Fatalf("rolled back events visible: %d", n)
	}
	var maxSeq, count int64
	if err := f.pool.QueryRow(ctx, "SELECT max(seq), count(*) FROM job_events WHERE job_id = $1", j.ID).Scan(&maxSeq, &count); err != nil ||
		maxSeq != count || count != 1+writers*perWriter {
		t.Fatalf("max=%d count=%d err=%v", maxSeq, count, err)
	}
	// Replay from a cursor returns exactly the later events.
	evs, err := f.jobs.ListEvents(ctx, j.ID, 100, 10)
	if err != nil || len(evs) != 10 || evs[0].Seq != 101 || evs[9].Seq != 110 {
		t.Fatalf("replay = %d events, %v", len(evs), err)
	}
	_, err = f.jobs.AppendEvent(ctx, j.ID, "Bad Type", nil)
	wantErr(t, err, jobs.ErrInvalidArgument)
}
