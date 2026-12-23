package embedding_test

// Integration tests of the embedding worker (shared runtime + embedding
// handler + mock embedder + read-only input adapter) against a real
// PostgreSQL (skipped unless BOOELUO_TEST_POSTGRES_DSN is set, see `make
// test-integration`). Broker deliveries are in-memory fakes carrying the
// real committed outbox payloads; the JetStream path is covered by the
// natsjs integration tests. Each test uses its own schema.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const fixtureData = "P3\n1 1\n255\n12 34 56\n"

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// env is one isolated schema with a registered fixture and profile.
type env struct {
	t        *testing.T
	pool     *pgxpool.Pool
	dsn      string
	schema   string
	dir      string
	inputs   *fixturefs.Inputs
	assets   *postgres.AssetStore
	jobs     *postgres.JobStore
	steps    *postgres.StepStore
	profiles *postgres.ProfileStore
	asset    jobs.Asset
}

func newEnv(t *testing.T) *env {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	t.Parallel()
	ctx := testCtx(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	e := &env{t: t, dsn: dsn, schema: "ite_" + hex.EncodeToString(b[:])}
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+e.schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+e.schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	e.pool = e.newPool()
	m, err := postgres.NewMigrator(e.pool, e.schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	e.assets, e.jobs, e.steps, e.profiles = postgres.NewAssetStore(e.pool), postgres.NewJobStore(e.pool),
		postgres.NewStepStore(e.pool), postgres.NewProfileStore(e.pool)

	e.dir = t.TempDir()
	if err := os.MkdirAll(filepath.Join(e.dir, "images"), 0o755); err != nil {
		t.Fatal(err)
	}
	e.writeFixture(fixtureData)
	root, err := fixturefs.Open(e.dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	content, err := root.Inspect("images/one.ppm")
	_ = root.Close()
	if err != nil {
		t.Fatal(err)
	}
	if e.asset, _, err = e.assets.Register(ctx, content); err != nil {
		t.Fatal(err)
	}
	if _, err := e.profiles.Register(ctx, mock.Profile()); err != nil {
		t.Fatal(err)
	}
	if e.inputs, err = fixturefs.OpenInputs(e.dir, "", 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.inputs.Close() })
	return e
}

// newPool returns a pool bound to the test schema.
func (e *env) newPool() *pgxpool.Pool {
	pc, err := pgxpool.ParseConfig(e.dsn)
	if err != nil {
		e.t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = e.schema + ",public"
	pc.MaxConns = 4
	pool, err := postgres.Connect(testCtx(e.t), pc)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(pool.Close)
	return pool
}

func (e *env) writeFixture(data string) {
	if err := os.WriteFile(filepath.Join(e.dir, "images", "one.ppm"), []byte(data), 0o644); err != nil {
		e.t.Fatal(err)
	}
}

// dispatch creates a job on the fixture and queues its embedding step,
// returning the committed outbox payload as a delivery.
func (e *env) dispatch(key string) (jobs.Job, *delivery) {
	e.t.Helper()
	ctx := testCtx(e.t)
	nj, err := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: key,
		AssetID: e.asset.ID, AssetRevision: e.asset.Revision})
	if err != nil {
		e.t.Fatal(err)
	}
	j, _, err := e.jobs.Create(ctx, nj)
	if err != nil {
		e.t.Fatal(err)
	}
	steps, err := e.jobs.Steps(ctx, j.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	return j, e.queue(steps[0].ID)
}

// queue queues (or requeues a due retry of) the step and returns the new
// dispatch as a delivery.
func (e *env) queue(stepID string) *delivery {
	e.t.Helper()
	ctx := testCtx(e.t)
	d, err := e.steps.Queue(ctx, stepID, postgres.DispatchMessage(""))
	if err != nil {
		e.t.Fatal(err)
	}
	var payload []byte
	if err := e.pool.QueryRow(ctx, `SELECT payload FROM outbox WHERE message_id = $1`, d.MessageID).Scan(&payload); err != nil {
		e.t.Fatal(err)
	}
	return &delivery{subject: messaging.JobsSubject(jobs.P0EmbeddingStep), data: payload}
}

func (e *env) handler(committer embedding.Committer) worker.Handler {
	e.t.Helper()
	emb, err := mock.New(mock.Profile())
	if err != nil {
		e.t.Fatal(err)
	}
	if committer == nil {
		committer = e.steps
	}
	h, err := embedding.New(e.assets, e.profiles, committer, e.inputs, emb, quietLog())
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

func options(owner string) worker.Options {
	return worker.Options{Owner: owner, Concurrency: 1, LeaseDuration: 2 * time.Second, RenewInterval: 200 * time.Millisecond,
		HandlerTimeout: 30 * time.Second, StoreTimeout: time.Second, FetchMaxWait: time.Second, NakDelay: time.Second,
		DrainDeadline: 5 * time.Second, Retry: jobs.RetryPolicy{Base: 50 * time.Millisecond, Max: 50 * time.Millisecond},
		Logger: quietLog()}
}

func (e *env) runtime(steps worker.StepStore, h worker.Handler, opts worker.Options) *worker.Runtime {
	e.t.Helper()
	if steps == nil {
		steps = e.steps
	}
	r, err := worker.New(noSource{}, steps, e.jobs, h, opts)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func (e *env) step(stepID string) jobs.Step {
	e.t.Helper()
	st, err := e.steps.Get(testCtx(e.t), stepID)
	if err != nil {
		e.t.Fatal(err)
	}
	return st
}

func (e *env) stepOf(j jobs.Job) jobs.Step {
	e.t.Helper()
	steps, err := e.jobs.Steps(testCtx(e.t), j.ID)
	if err != nil || len(steps) != 1 {
		e.t.Fatalf("steps = %v, %v", steps, err)
	}
	return steps[0]
}

func (e *env) jobState(id string) jobs.State {
	e.t.Helper()
	j, err := e.jobs.Get(testCtx(e.t), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return j.State
}

func (e *env) embeddings() (n int, vec string, attempt int) {
	e.t.Helper()
	ctx := testCtx(e.t)
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM embeddings`).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	if n == 1 {
		if err := e.pool.QueryRow(ctx, `SELECT embedding::text, attempt FROM embeddings`).Scan(&vec, &attempt); err != nil {
			e.t.Fatal(err)
		}
	}
	return n, vec, attempt
}

// expectedVector is the pgvector text of the deterministic mock vector.
func expectedVector(t *testing.T, data string) string {
	t.Helper()
	emb, _ := mock.New(mock.Profile())
	v, err := emb.Embed(context.Background(), []byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return postgres.FormatVector(v)
}

// noSource is never fetched from: tests drive ProcessDelivery directly.
type noSource struct{}

func (noSource) Fetch(ctx context.Context, _ int) ([]messaging.Delivery, error) {
	<-ctx.Done()
	return nil, nil
}

// delivery is an in-memory broker delivery recording its settlement.
type delivery struct {
	subject string
	data    []byte
	mu      sync.Mutex
	acks    int
	naks    int
	terms   int
}

func (d *delivery) Subject() string      { return d.subject }
func (d *delivery) Data() []byte         { return d.data }
func (d *delivery) NumDelivered() uint64 { return 1 }
func (d *delivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acks++
	return nil
}
func (d *delivery) Nak(context.Context, time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks++
	return nil
}
func (d *delivery) Term(context.Context, string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.terms++
	return nil
}
func (d *delivery) InProgress(context.Context) error { return nil }

func (d *delivery) counts() (acks, naks, terms int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acks, d.naks, d.terms
}

func (d *delivery) copy() *delivery { return &delivery{subject: d.subject, data: d.data} }

// gated wraps a handler: it signals started and waits for release (or
// cancellation) before running the real handler.
type gated struct {
	worker.Handler
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func gate(h worker.Handler) *gated {
	return &gated{Handler: h, started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gated) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	g.once.Do(func() { close(g.started) })
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.Handler.Handle(ctx, t)
}

func processAsync(r *worker.Runtime, d *delivery) <-chan worker.Outcome {
	ch := make(chan worker.Outcome, 1)
	go func() { ch <- r.ProcessDelivery(context.Background(), d) }()
	return ch
}

func expect(t *testing.T, out worker.Outcome, d *delivery, action worker.Action, state jobs.State) {
	t.Helper()
	acks, naks, terms := d.counts()
	if out.Action != action || out.State != state {
		t.Fatalf("outcome = %+v, want %s/%s", out, action, state)
	}
	want := map[worker.Action][3]int{worker.ActionAck: {1, 0, 0}, worker.ActionNak: {0, 1, 0}, worker.ActionTerm: {0, 0, 1}}[action]
	if [3]int{acks, naks, terms} != want {
		t.Fatalf("delivery settled acks=%d naks=%d terms=%d, want %v", acks, naks, terms, want)
	}
}

// Fixture -> dispatch -> worker: the deterministic vector is persisted, the
// job succeeds, the delivery is acknowledged. A duplicate delivery of the
// same message afterwards is acknowledged without a second result.
func TestIntegrationSucceedsAndDuplicateIsIdempotent(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	r := e.runtime(nil, e.handler(nil), options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), d), d, worker.ActionAck, jobs.StateSucceeded)
	n, vec, attempt := e.embeddings()
	if n != 1 || vec != expectedVector(t, fixtureData) || attempt != 1 {
		t.Fatalf("embeddings: n=%d vec=%s attempt=%d", n, vec, attempt)
	}
	if st := e.jobState(j.ID); st != jobs.StateSucceeded {
		t.Fatalf("job %s", st)
	}

	dup := d.copy()
	expect(t, r.ProcessDelivery(testCtx(t), dup), dup, worker.ActionAck, "")
	if n, _, _ := e.embeddings(); n != 1 {
		t.Fatalf("duplicate produced %d embeddings", n)
	}
}

// A duplicate delivered while another attempt owns the lease is not
// acknowledged (nak with delay); after the owner commits, the redelivery is
// acknowledged. One effective result.
func TestIntegrationConcurrentDuplicate(t *testing.T) {
	e := newEnv(t)
	_, d := e.dispatch("k1")
	g := gate(e.handler(nil))
	first := processAsync(e.runtime(nil, g, options("w1")), d)
	<-g.started

	second := e.runtime(nil, e.handler(nil), options("w2"))
	dup := d.copy()
	out := second.ProcessDelivery(testCtx(t), dup)
	expect(t, out, dup, worker.ActionNak, "")
	if out.Delay != options("w2").LeaseDuration {
		t.Fatalf("conflict nak delay = %s", out.Delay)
	}
	close(g.release)
	expect(t, <-first, d, worker.ActionAck, jobs.StateSucceeded)
	redelivered := d.copy()
	expect(t, second.ProcessDelivery(testCtx(t), redelivered), redelivered, worker.ActionAck, "")
	if n, _, _ := e.embeddings(); n != 1 {
		t.Fatalf("embeddings = %d", n)
	}
}

// stalledSteps simulates a stalled worker whose renewals never reach the
// database (it believes its lease is fine).
type stalledSteps struct{ *postgres.StepStore }

func (s stalledSteps) Renew(_ context.Context, l jobs.Lease, _ time.Duration) (jobs.Lease, jobs.State, error) {
	return l, jobs.StateRunning, nil
}

// A stalled attempt whose lease expired is reclaimed; a new attempt on the
// redispatched (newer generation) message succeeds; the old attempt cannot
// commit (fenced, not acknowledged); the old message is then acknowledged as
// stale.
func TestIntegrationLostLeaseAndStaleGeneration(t *testing.T) {
	e := newEnv(t)
	j, d1 := e.dispatch("k1")
	stepID := e.stepOf(j).ID
	g := gate(e.handler(nil))
	oldOpts := options("w-old")
	oldOpts.LeaseDuration, oldOpts.RenewInterval = time.Second, 100*time.Millisecond
	oldOpts.StoreTimeout = 500 * time.Millisecond
	old := processAsync(e.runtime(stalledSteps{e.steps}, g, oldOpts), d1)
	<-g.started

	// Wait (database time) for the lease to expire, then reclaim as the
	// coordinator does and redispatch.
	ctx := testCtx(t)
	deadline := time.Now().Add(30 * time.Second)
	for {
		rec, err := e.steps.ReclaimExpired(ctx, 10, func(int) time.Duration { return 0 })
		if err != nil {
			t.Fatal(err)
		}
		if len(rec) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lease was not reclaimed")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if st := e.step(stepID); st.State != jobs.StateRetryWait || st.ErrorCode != jobs.CodeLeaseExpired {
		t.Fatalf("after reclaim: %+v", st)
	}
	d2 := e.queue(stepID)
	expect(t, e.runtime(nil, e.handler(nil), options("w-new")).ProcessDelivery(ctx, d2), d2, worker.ActionAck, jobs.StateSucceeded)

	// The stalled attempt resumes: its commit is fenced.
	close(g.release)
	expect(t, <-old, d1, worker.ActionNak, "")
	n, _, attempt := e.embeddings()
	if n != 1 || attempt != 2 {
		t.Fatalf("embeddings n=%d attempt=%d, want the new attempt's result only", n, attempt)
	}
	// Redelivery of the old (generation 1) message: stale, acknowledged.
	stale := d1.copy()
	out := e.runtime(nil, e.handler(nil), options("w-new")).ProcessDelivery(ctx, stale)
	expect(t, out, stale, worker.ActionAck, "")
	if st := e.step(stepID); st.State != jobs.StateSucceeded || st.DispatchGeneration != 2 {
		t.Fatalf("step = %+v", st)
	}
}

// Cancellation requested while the handler runs: renewal observes
// cancel_requested, the handler is stopped, the step ends canceled, no
// result, delivery acknowledged.
func TestIntegrationCancelDuringRun(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	g := gate(e.handler(nil))
	ch := processAsync(e.runtime(nil, g, options("w1")), d)
	<-g.started
	if _, err := e.jobs.RequestCancel(testCtx(t), j.ID); err != nil {
		t.Fatal(err)
	}
	expect(t, <-ch, d, worker.ActionAck, jobs.StateCanceled)
	if st := e.stepOf(j); st.State != jobs.StateCanceled {
		t.Fatalf("step %s", st.State)
	}
	if n, _, _ := e.embeddings(); n != 0 {
		t.Fatal("canceled attempt wrote a result")
	}
	if st := e.jobState(j.ID); st != jobs.StateCanceled {
		t.Fatalf("job %s", st)
	}
}

// Cancellation that races with the result (renewal has not seen it yet):
// cancel wins at commit; no result.
func TestIntegrationCancelWinsAtCommit(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	g := gate(e.handler(nil))
	opts := options("w1")
	opts.LeaseDuration, opts.RenewInterval = 20*time.Second, 10*time.Second
	ch := processAsync(e.runtime(nil, g, opts), d)
	<-g.started
	if _, err := e.jobs.RequestCancel(testCtx(t), j.ID); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	expect(t, <-ch, d, worker.ActionAck, jobs.StateCanceled)
	if n, _, _ := e.embeddings(); n != 0 {
		t.Fatal("result written despite cancellation")
	}
}

// The bound revision is invalidated mid-run: the commit is refused and the
// step is superseded; no result.
func TestIntegrationRevisionInvalidatedMidRun(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	g := gate(e.handler(nil))
	ch := processAsync(e.runtime(nil, g, options("w1")), d)
	<-g.started
	if err := e.assets.InvalidateRevision(testCtx(t), e.asset.ID, e.asset.Revision); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	expect(t, <-ch, d, worker.ActionAck, jobs.StateSuperseded)
	if st := e.stepOf(j); st.State != jobs.StateSuperseded || st.ErrorCode != jobs.CodeInputInvalidated {
		t.Fatalf("step %+v", st)
	}
	if n, _, _ := e.embeddings(); n != 0 {
		t.Fatal("result written for an invalidated revision")
	}
}

// failingHandler returns err on every call.
type failingHandler struct {
	worker.Handler
	err error
}

func (f failingHandler) Handle(context.Context, worker.Task) (worker.Commit, error) {
	return nil, f.err
}

// A transient handler error schedules an application retry (retry_wait with
// a due time) and acknowledges the delivery once: no broker retry on top.
// A permanent error fails the step.
func TestIntegrationTransientAndPermanentFailures(t *testing.T) {
	e := newEnv(t)
	j1, d1 := e.dispatch("k1")
	r := e.runtime(nil, failingHandler{e.handler(nil), worker.Transient("provider_busy", "provider busy", nil)}, options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), d1), d1, worker.ActionAck, jobs.StateRetryWait)
	st := e.stepOf(j1)
	if st.State != jobs.StateRetryWait || st.ErrorCode != "provider_busy" || st.ErrorCategory != jobs.CategoryTransient ||
		st.DueAt == nil || st.LeaseOwner != "" || st.Attempt != 1 {
		t.Fatalf("step %+v", st)
	}

	j2, d2 := e.dispatch("k2")
	r = e.runtime(nil, failingHandler{e.handler(nil), worker.Permanent("bad_input", "bad input", nil)}, options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), d2), d2, worker.ActionAck, jobs.StateFailed)
	if st := e.stepOf(j2); st.State != jobs.StateFailed || st.ErrorCode != "bad_input" {
		t.Fatalf("step %+v", st)
	}
	if st := e.jobState(j2.ID); st != jobs.StateFailed {
		t.Fatalf("job %s", st)
	}
}

// Stored bytes that differ from the registered revision: permanent failure
// with an explicit code; no embedding is computed or stored.
func TestIntegrationHashMismatch(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	e.writeFixture("P3\n1 1\n255\n99 34 56\n") // same size, different digest
	r := e.runtime(nil, e.handler(nil), options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), d), d, worker.ActionAck, jobs.StateFailed)
	st := e.stepOf(j)
	if st.State != jobs.StateFailed || st.ErrorCode != embedding.CodeInputMismatch || st.ErrorCategory != jobs.CategoryPermanent {
		t.Fatalf("step %+v", st)
	}
	if n, _, _ := e.embeddings(); n != 0 {
		t.Fatal("embedding stored for mismatching input")
	}
}

// A malformed message is terminated and changes nothing durable.
func TestIntegrationMalformedMessage(t *testing.T) {
	e := newEnv(t)
	j, _ := e.dispatch("k1")
	bad := &delivery{subject: messaging.JobsSubject("embedding"), data: []byte(`{"schema_version":1,"job_id":"nope"}`)}
	r := e.runtime(nil, e.handler(nil), options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), bad), bad, worker.ActionTerm, "")
	if st := e.stepOf(j); st.State != jobs.StateQueued || st.Attempt != 0 {
		t.Fatalf("step %+v", st)
	}
}

// The database is unavailable at commit (closed pool): the delivery is not
// acknowledged and the step keeps its lease; once the lease expires the
// coordinator's reclaim recovers it.
func TestIntegrationDatabaseUnavailableAtCommit(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	commitPool := e.newPool()
	g := gate(e.handler(postgres.NewStepStore(commitPool)))
	opts := options("w1")
	opts.LeaseDuration, opts.RenewInterval, opts.StoreTimeout = time.Second, 100*time.Millisecond, 500*time.Millisecond
	ch := processAsync(e.runtime(nil, g, opts), d)
	<-g.started
	commitPool.Close()
	close(g.release)
	out := <-ch
	expect(t, out, d, worker.ActionNak, "")
	if st := e.stepOf(j); st.State != jobs.StateRunning || st.LeaseOwner != "w1" {
		t.Fatalf("step after failed commit = %+v", st)
	}
	if n, _, _ := e.embeddings(); n != 0 {
		t.Fatal("result written")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		rec, err := e.steps.ReclaimExpired(testCtx(t), 10, func(int) time.Duration { return 0 })
		if err != nil {
			t.Fatal(err)
		}
		if len(rec) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not reclaimed")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if st := e.stepOf(j); st.State != jobs.StateRetryWait {
		t.Fatalf("step after reclaim = %+v", st)
	}
}

// A redelivery after the step was superseded at claim (input invalidated
// before any attempt) is acknowledged on that durable outcome.
func TestIntegrationSupersededAtClaim(t *testing.T) {
	e := newEnv(t)
	j, d := e.dispatch("k1")
	if err := e.assets.InvalidateRevision(testCtx(t), e.asset.ID, e.asset.Revision); err != nil {
		t.Fatal(err)
	}
	r := e.runtime(nil, e.handler(nil), options("w1"))
	expect(t, r.ProcessDelivery(testCtx(t), d), d, worker.ActionAck, jobs.StateSuperseded)
	if st := e.stepOf(j); st.State != jobs.StateSuperseded {
		t.Fatalf("step %+v", st)
	}
}
