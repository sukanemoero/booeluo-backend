package coordinator_test

// Integration tests of the coordinator module against a real PostgreSQL
// (skipped unless BOOELUO_TEST_POSTGRES_DSN is set, see `make
// test-integration`). Each test uses its own schema and drops it afterwards.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/coordinator"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "itc_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 4
	pool, err := postgres.Connect(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	m, err := postgres.NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	return pool
}

// seed registers a fixture asset and the P0 profile and creates n jobs from
// the fixed P0 plan.
func seed(t *testing.T, pool *pgxpool.Pool, n int) []jobs.Job {
	t.Helper()
	ctx := context.Background()
	data := "fixture-bytes"
	asset, _, err := postgres.NewAssetStore(pool).Register(ctx, jobs.AssetContent{SourceType: jobs.SourceFixture,
		StorageRef: "images/a.png", Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.NewProfileStore(pool).Register(ctx, jobs.Profile{ID: jobs.P0EmbeddingProfileID,
		Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "sha256-mock", ModelRevision: "1",
		Dimension: 4, PreprocessingFingerprint: "raw-bytes-v1"}); err != nil {
		t.Fatal(err)
	}
	var out []jobs.Job
	for i := range n {
		nj, err := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "dev", Scope: "POST/v1/jobs",
			IdempotencyKey: "key-" + string(rune('a'+i)), AssetID: asset.ID, AssetRevision: asset.Revision})
		if err != nil {
			t.Fatal(err)
		}
		j, _, err := postgres.NewJobStore(pool).Create(ctx, nj)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, j)
	}
	return out
}

func newCoordinator(t *testing.T, pool *pgxpool.Pool, batch int) *coordinator.Coordinator {
	t.Helper()
	c, err := coordinator.New(postgres.NewSchedulerStore(pool), coordinator.Options{
		PollInterval: time.Hour, BatchSize: batch, ReclaimBatchSize: batch,
		Redispatch: jobs.RedispatchPolicy{StaleAfter: 15 * time.Minute, MaxRedispatches: 3},
		Retry:      jobs.RetryPolicy{Base: time.Millisecond, Max: time.Millisecond},
		Rand:       func() float64 { return 0 },
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func count(t *testing.T, pool *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A tick schedules the P0 embedding step with its outbox row; repeated ticks
// change nothing; a restarted coordinator resumes from the database (an
// expired lease is reclaimed and the step redispatched).
func TestIntegrationTickRestart(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	js := seed(t, pool, 2)
	c := newCoordinator(t, pool, 10)

	res, err := c.Tick(ctx)
	if err != nil || len(res.Changes) != 2 || res.Backlog {
		t.Fatalf("first tick = %+v, %v", res, err)
	}
	for range 3 {
		if res, err := c.Tick(ctx); err != nil || len(res.Changes) != 0 {
			t.Fatalf("repeated tick = %+v, %v", res, err)
		}
	}
	if n := count(t, pool, "SELECT count(*) FROM outbox"); n != 2 {
		t.Fatalf("outbox rows = %d", n)
	}
	if n := count(t, pool, "SELECT count(*) FROM jobs WHERE state = 'queued'"); n != 2 {
		t.Fatalf("queued jobs = %d", n)
	}

	// A worker claims one step and crashes; its lease expires.
	steps, err := postgres.NewJobStore(pool).Steps(ctx, js[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.NewStepStore(pool).Claim(ctx, postgres.ClaimRequest{StepID: steps[0].ID,
		DispatchGeneration: steps[0].DispatchGeneration, Owner: "w-crashed", Lease: 100 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // past the lease (database time)

	// "Restart": a fresh coordinator with no in-memory state.
	restarted := newCoordinator(t, pool, 10)
	res, err = restarted.Tick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Reclaim (running -> retry_wait, due after 0-1ms jitter) is in this
	// tick; the requeue happens in this or the next tick once due.
	if s := restarted.Stats(); s.Reclaimed != 1 {
		t.Fatalf("stats after restart tick = %+v (changes %+v)", s, res.Changes)
	}
	deadline := time.Now().Add(30 * time.Second)
	for restarted.Stats().Queued < 1 {
		if time.Now().After(deadline) {
			t.Fatal("reclaimed step was not requeued")
		}
		if _, err := restarted.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	st, err := postgres.NewStepStore(pool).Get(ctx, steps[0].ID)
	if err != nil || st.State != jobs.StateQueued || st.DispatchGeneration != 2 || st.Attempt != 1 {
		t.Fatalf("step after restart = %+v, %v", st, err)
	}
}

// Two coordinators ticking concurrently never double-queue.
func TestIntegrationConcurrentCoordinators(t *testing.T) {
	pool := testPool(t)
	seed(t, pool, 12)
	a, b := newCoordinator(t, pool, 5), newCoordinator(t, pool, 5)
	var wg sync.WaitGroup
	for _, c := range []*coordinator.Coordinator{a, b} {
		wg.Go(func() {
			for range 5 {
				if _, err := c.Tick(context.Background()); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if n := count(t, pool, "SELECT count(*) FROM outbox"); n != 12 {
		t.Fatalf("outbox rows = %d, want 12", n)
	}
	if n := count(t, pool, "SELECT count(*) FROM job_steps WHERE state = 'queued' AND dispatch_generation = 1"); n != 12 {
		t.Fatalf("queued steps = %d", n)
	}
	if q := a.Stats().Queued + b.Stats().Queued; q != 12 {
		t.Fatalf("queued by both = %d", q)
	}
}
