package natsjs_test

// End-to-end worker tests over a real JetStream server and PostgreSQL
// (same gating and stream handling as integration_test.go): fixture ->
// job -> coordinator queue -> outbox relay publish -> worker-embedding
// runtime consuming from the durable consumer -> persisted vector.

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/coordinator"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const workerFixture = "P3\n1 1\n255\n1 2 3\n"

// workerEnv is a provisioned broker, a migrated schema with a registered
// fixture and profile, and the worker's collaborators.
type workerEnv struct {
	t      *testing.T
	conn   *natsjs.Conn
	pool   *pgxpool.Pool
	inputs *fixturefs.Inputs
	asset  jobs.Asset
}

func newWorkerEnv(t *testing.T) *workerEnv {
	t.Helper()
	conn := provisioned(t)
	pool := migratedPool(t)
	ctx := testCtx(t)
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "images"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "images", "w.ppm"), []byte(workerFixture), 0o644); err != nil {
		t.Fatal(err)
	}
	root, err := fixturefs.Open(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	content, err := root.Inspect("images/w.ppm")
	_ = root.Close()
	if err != nil {
		t.Fatal(err)
	}
	asset, _, err := postgres.NewAssetStore(pool).Register(ctx, content)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.NewProfileStore(pool).Register(ctx, mock.Profile()); err != nil {
		t.Fatal(err)
	}
	inputs, err := fixturefs.OpenInputs(dir, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inputs.Close() })
	return &workerEnv{t: t, conn: conn, pool: pool, inputs: inputs, asset: asset}
}

// submit creates a job, lets the coordinator queue it and the relay
// publish its dispatch.
func (e *workerEnv) submit(key string) jobs.Job {
	e.t.Helper()
	ctx := testCtx(e.t)
	nj, err := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: key,
		AssetID: e.asset.ID, AssetRevision: e.asset.Revision})
	if err != nil {
		e.t.Fatal(err)
	}
	j, _, err := postgres.NewJobStore(e.pool).Create(ctx, nj)
	if err != nil {
		e.t.Fatal(err)
	}
	c, err := coordinator.New(postgres.NewSchedulerStore(e.pool), coordinator.Options{PollInterval: time.Hour, BatchSize: 10,
		ReclaimBatchSize: 10, Redispatch: jobs.RedispatchPolicy{StaleAfter: 15 * time.Minute, MaxRedispatches: 3},
		Retry: jobs.RetryPolicy{Base: time.Second, Max: time.Second}, Logger: quietLog()})
	if err != nil {
		e.t.Fatal(err)
	}
	if res, err := c.Tick(ctx); err != nil || len(res.Changes) != 1 {
		e.t.Fatalf("coordinator tick = %+v, %v", res, err)
	}
	relay := newRelay(e.t, e.pool, natsjs.NewPublisher(e.conn.JetStream()), 5)
	if res, err := relay.RunOnce(ctx); err != nil || res.Claimed != 1 || relay.Stats().Published != 1 {
		e.t.Fatalf("relay = %+v, %v", res, err)
	}
	return j
}

func (e *workerEnv) handler() worker.Handler {
	e.t.Helper()
	emb, err := mock.New(mock.Profile())
	if err != nil {
		e.t.Fatal(err)
	}
	h, err := embedding.New(postgres.NewAssetStore(e.pool), postgres.NewProfileStore(e.pool), postgres.NewStepStore(e.pool),
		e.inputs, emb, quietLog())
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

func (e *workerEnv) runtime(h worker.Handler, drain time.Duration) *worker.Runtime {
	e.t.Helper()
	src, err := natsjs.NewPullConsumer(testCtx(e.t), e.conn.JetStream(), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		e.t.Fatal(err)
	}
	r, err := worker.New(src, postgres.NewStepStore(e.pool), postgres.NewJobStore(e.pool), h, worker.Options{
		Owner: "it-worker", Concurrency: 1, LeaseDuration: 10 * time.Second, RenewInterval: time.Second,
		HandlerTimeout: 30 * time.Second, StoreTimeout: 2 * time.Second, FetchMaxWait: time.Second, NakDelay: time.Second,
		DrainDeadline: drain, Retry: jobs.RetryPolicy{Base: time.Second, Max: time.Second}, Logger: quietLog()})
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

// start runs r until the returned cancel is called; the channel yields
// Run's result once. Cleanup stops a runtime the test left running.
func (e *workerEnv) start(r *worker.Runtime) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		done <- r.Run(ctx)
		close(finished)
	}()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
		case <-time.After(30 * time.Second):
			e.t.Error("worker runtime did not stop")
		}
	})
	return cancel, done
}

func (e *workerEnv) waitStep(j jobs.Job, want jobs.State) jobs.Step {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		steps, err := postgres.NewJobStore(e.pool).Steps(testCtx(e.t), j.ID)
		if err != nil {
			e.t.Fatal(err)
		}
		if steps[0].State == want {
			return steps[0]
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("step state %s, want %s (%+v)", steps[0].State, want, steps[0])
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *workerEnv) waitFor(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *workerEnv) embeddings() (n int, vec string) {
	e.t.Helper()
	if err := e.pool.QueryRow(testCtx(e.t), `SELECT count(*), coalesce(min(embedding::text), '') FROM embeddings`).Scan(&n, &vec); err != nil {
		e.t.Fatal(err)
	}
	return n, vec
}

func (e *workerEnv) consumerIdle() bool {
	c, err := e.conn.JetStream().Consumer(testCtx(e.t), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		e.t.Fatal(err)
	}
	info, err := c.Info(testCtx(e.t))
	if err != nil {
		e.t.Fatal(err)
	}
	return info.NumAckPending == 0 && info.NumPending == 0
}

// The full P0 path; then a duplicate publication (new broker message ID,
// beyond deduplication) of the same dispatch is acknowledged without a
// second result.
func TestIntegrationWorkerEndToEnd(t *testing.T) {
	e := newWorkerEnv(t)
	j := e.submit("e2e")
	r := e.runtime(e.handler(), 5*time.Second)
	cancel, done := e.start(r)

	st := e.waitStep(j, jobs.StateSucceeded)
	emb, _ := mock.New(mock.Profile())
	want, _ := emb.Embed(context.Background(), []byte(workerFixture))
	if n, vec := e.embeddings(); n != 1 || vec != postgres.FormatVector(want) {
		t.Fatalf("embeddings n=%d vec=%s", n, vec)
	}
	if st.Attempt != 1 {
		t.Fatalf("attempts = %d", st.Attempt)
	}
	e.waitFor("message acknowledged", func() bool { return streamMsgs(t, e.conn, natsjs.JobsStream) == 0 && e.consumerIdle() })

	// Duplicate publication of the same envelope.
	var payload []byte
	if err := e.pool.QueryRow(testCtx(t), `SELECT payload FROM outbox LIMIT 1`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if _, err := natsjs.NewPublisher(e.conn.JetStream()).Publish(testCtx(t), messaging.JobsSubject("embedding"),
		messaging.NewTraceID(), payload); err != nil {
		t.Fatal(err)
	}
	e.waitFor("duplicate acknowledged", func() bool {
		return r.Stats().Acked == 2 && streamMsgs(t, e.conn, natsjs.JobsStream) == 0 && e.consumerIdle()
	})
	if n, _ := e.embeddings(); n != 1 {
		t.Fatalf("embeddings after duplicate = %d", n)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := r.Stats(); s.Succeeded != 1 || s.Claimed != 1 || s.Naked != 0 || s.Terminated != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// A malformed message is terminated once and not redelivered.
func TestIntegrationWorkerTerminatesPoison(t *testing.T) {
	e := newWorkerEnv(t)
	if _, err := e.conn.JetStream().Publish(testCtx(t), messaging.JobsSubject("embedding"), []byte(`{"schema_version":1}`),
		jetstream.WithMsgID(messaging.NewTraceID())); err != nil {
		t.Fatal(err)
	}
	r := e.runtime(e.handler(), 5*time.Second)
	cancel, done := e.start(r)
	e.waitFor("poison terminated", func() bool { return r.Stats().Terminated == 1 })
	e.waitFor("consumer idle", e.consumerIdle)
	time.Sleep(2 * time.Second) // a redelivery would arrive well within this
	if s := r.Stats(); s.Fetched != 1 || s.Terminated != 1 || s.Claimed != 0 {
		t.Fatalf("stats = %+v", s)
	}
	if n := streamMsgs(t, e.conn, natsjs.JobsStream); n != 0 {
		t.Fatalf("stream still holds %d messages", n)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// gatedHandler blocks the first attempt until released (or canceled).
type gatedHandler struct {
	worker.Handler
	started, release chan struct{}
	once             sync.Once
}

func (g *gatedHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	g.once.Do(func() { close(g.started) })
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.Handler.Handle(ctx, t)
}

// SIGTERM (Run's context canceled) while an attempt runs: no new fetches;
// the attempt finishes within the drain deadline, is committed and
// acknowledged, and Run returns.
func TestIntegrationWorkerDrainOnShutdown(t *testing.T) {
	e := newWorkerEnv(t)
	j := e.submit("drain")
	g := &gatedHandler{Handler: e.handler(), started: make(chan struct{}), release: make(chan struct{})}
	r := e.runtime(g, 10*time.Second)
	cancel, done := e.start(r)
	<-g.started
	cancel()
	select {
	case err := <-done:
		t.Fatalf("Run returned before draining: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	close(g.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	e.waitStep(j, jobs.StateSucceeded)
	if n, _ := e.embeddings(); n != 1 {
		t.Fatalf("embeddings = %d", n)
	}
	e.waitFor("message acknowledged", func() bool { return streamMsgs(t, e.conn, natsjs.JobsStream) == 0 && e.consumerIdle() })
}

// Shutdown with an attempt that does not finish within the drain deadline:
// it is canceled and recorded as a retryable worker_shutdown failure
// (retry_wait), the message is acknowledged, and Run returns; the
// coordinator redispatches the retry later.
func TestIntegrationWorkerDrainDeadline(t *testing.T) {
	e := newWorkerEnv(t)
	j := e.submit("drain-deadline")
	g := &gatedHandler{Handler: e.handler(), started: make(chan struct{}), release: make(chan struct{})}
	r := e.runtime(g, 300*time.Millisecond)
	cancel, done := e.start(r)
	<-g.started
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st := e.waitStep(j, jobs.StateRetryWait)
	if st.ErrorCode != worker.CodeWorkerShutdown || st.LeaseOwner != "" {
		t.Fatalf("step = %+v", st)
	}
	if n, _ := e.embeddings(); n != 0 {
		t.Fatal("result written")
	}
	e.waitFor("message acknowledged", func() bool { return streamMsgs(t, e.conn, natsjs.JobsStream) == 0 && e.consumerIdle() })
}
