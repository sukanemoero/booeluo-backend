package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

const (
	jobID   = "11111111-1111-4111-8111-111111111111"
	stepID  = "22222222-2222-4222-8222-222222222222"
	assetID = "33333333-3333-4333-8333-333333333333"
	msgID   = "44444444-4444-4444-8444-444444444444"
	traceID = "55555555-5555-4555-8555-555555555555"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func envelope(t *testing.T, step string) []byte {
	t.Helper()
	profile := ""
	if step == "embedding" {
		profile = "mock-embedding-v1"
	}
	b, err := messaging.Dispatch{SchemaVersion: 1, MessageID: msgID, JobID: jobID, StepID: stepID, AssetID: assetID,
		AssetRevision: 1, DispatchGeneration: 3, Step: step, ProfileID: profile, TraceID: traceID}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// fakeDelivery records how it was settled.
type fakeDelivery struct {
	subject string
	data    []byte

	mu         sync.Mutex
	acks, naks int
	terms      []string
	nakDelays  []time.Duration
	inProgress atomic.Int64
	ackErr     error
}

func newDelivery(t *testing.T) *fakeDelivery {
	return &fakeDelivery{subject: "imagegraph.jobs.embedding", data: envelope(t, "embedding")}
}

func (d *fakeDelivery) Subject() string      { return d.subject }
func (d *fakeDelivery) Data() []byte         { return d.data }
func (d *fakeDelivery) NumDelivered() uint64 { return 1 }
func (d *fakeDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acks++
	return d.ackErr
}
func (d *fakeDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks++
	d.nakDelays = append(d.nakDelays, delay)
	return nil
}
func (d *fakeDelivery) Term(_ context.Context, reason string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.terms = append(d.terms, reason)
	return nil
}
func (d *fakeDelivery) InProgress(context.Context) error { d.inProgress.Add(1); return nil }

func (d *fakeDelivery) settled() (acks, naks, terms int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acks, d.naks, len(d.terms)
}

type failCall struct {
	f     jobs.Failure
	delay time.Duration
}

// fakeSteps is a scriptable StepStore.
type fakeSteps struct {
	mu         sync.Mutex
	step       jobs.Step
	getErr     error
	claimErr   error
	renew      func(n int) (jobs.State, error)
	renews     int
	failErr    error
	failState  jobs.State
	fails      []failCall
	supersedes int
	supErr     error
	claims     int
}

func newSteps() *fakeSteps {
	return &fakeSteps{step: jobs.Step{ID: stepID, JobID: jobID, Name: "embedding", ProfileID: "mock-embedding-v1",
		State: jobs.StateQueued, DispatchGeneration: 3}, failState: jobs.StateRetryWait}
}

func (s *fakeSteps) Get(context.Context, string) (jobs.Step, error) { return s.step, s.getErr }
func (s *fakeSteps) Claim(_ context.Context, r jobs.ClaimRequest) (jobs.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	if s.claimErr != nil {
		return jobs.Lease{}, s.claimErr
	}
	return jobs.Lease{JobID: jobID, StepID: r.StepID, Owner: r.Owner, Attempt: 2, FencingToken: 7,
		DispatchGeneration: r.DispatchGeneration}, nil
}
func (s *fakeSteps) Renew(_ context.Context, l jobs.Lease, _ time.Duration) (jobs.Lease, jobs.State, error) {
	s.mu.Lock()
	s.renews++
	n := s.renews
	renew := s.renew
	s.mu.Unlock()
	if renew == nil {
		return l, jobs.StateRunning, nil
	}
	st, err := renew(n)
	return l, st, err
}
func (s *fakeSteps) Fail(_ context.Context, _ jobs.Lease, f jobs.Failure, d time.Duration) (jobs.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails = append(s.fails, failCall{f, d})
	if s.failErr != nil {
		return "", s.failErr
	}
	if f.Category == jobs.CategoryPermanent {
		return jobs.StateFailed, nil
	}
	return s.failState, nil
}
func (s *fakeSteps) Supersede(context.Context, jobs.Lease, string) (jobs.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.supersedes++
	if s.supErr != nil {
		return "", s.supErr
	}
	return jobs.StateSuperseded, nil
}
func (s *fakeSteps) failCalls() []failCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]failCall(nil), s.fails...)
}

type fakeJobs struct{ job jobs.Job }

func (j fakeJobs) Get(context.Context, string) (jobs.Job, error) { return j.job, nil }

func goodJob() fakeJobs {
	return fakeJobs{job: jobs.Job{ID: jobID, AssetID: assetID, AssetRevision: 1, AssetGeneration: 1}}
}

// funcHandler adapts a function to Handler.
type funcHandler func(ctx context.Context, t Task) (Commit, error)

func (funcHandler) Step() string { return "embedding" }
func (h funcHandler) Handle(ctx context.Context, t Task) (Commit, error) {
	return h(ctx, t)
}

func succeed(commitErr error, committed *atomic.Int64) funcHandler {
	return func(ctx context.Context, t Task) (Commit, error) {
		return func(ctx context.Context, l jobs.Lease) error {
			if l.FencingToken != 7 || l.Attempt != 2 {
				return fmt.Errorf("unexpected lease %+v", l)
			}
			if committed != nil {
				committed.Add(1)
			}
			return commitErr
		}, nil
	}
}

func testOptions() Options {
	return Options{Owner: "worker-test", Concurrency: 1, LeaseDuration: time.Second, RenewInterval: 20 * time.Millisecond,
		HandlerTimeout: 5 * time.Second, StoreTimeout: 500 * time.Millisecond, FetchMaxWait: 100 * time.Millisecond,
		NakDelay: 3 * time.Second, DrainDeadline: 5 * time.Second,
		Retry: jobs.RetryPolicy{Base: time.Second, Max: time.Minute}, Rand: func() float64 { return 0.5 }, Logger: quietLog()}
}

func newRuntime(t *testing.T, src Source, steps *fakeSteps, h Handler, opts Options) *Runtime {
	t.Helper()
	if src == nil {
		src = &fakeSource{}
	}
	r, err := New(src, steps, goodJob(), h, opts)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestOptionsValidate(t *testing.T) {
	if err := testOptions().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Options){
		"owner":           func(o *Options) { o.Owner = "has space" },
		"concurrency":     func(o *Options) { o.Concurrency = -1 },
		"lease":           func(o *Options) { o.LeaseDuration = 0 },
		"renew vs lease":  func(o *Options) { o.RenewInterval = 600 * time.Millisecond },
		"store vs lease":  func(o *Options) { o.StoreTimeout = 990 * time.Millisecond },
		"handler timeout": func(o *Options) { o.HandlerTimeout = 0 },
		"drain":           func(o *Options) { o.DrainDeadline = 0 },
		"retry":           func(o *Options) { o.Retry = jobs.RetryPolicy{Base: time.Minute, Max: time.Second} },
	} {
		o := testOptions()
		mut(&o)
		if err := o.Validate(); err == nil {
			t.Errorf("%s: invalid options accepted", name)
		}
	}
}

// Poison and inconsistent messages are terminated before any claim.
func TestTerminatesInvalidMessages(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*fakeDelivery, *fakeSteps)
		want   string
	}{
		"malformed JSON":  {func(d *fakeDelivery, _ *fakeSteps) { d.data = []byte("{") }, "malformed dispatch"},
		"unknown field":   {func(d *fakeDelivery, _ *fakeSteps) { d.data = append(d.data[:len(d.data)-1], []byte(`,"x":1}`)...) }, "malformed"},
		"future version":  {func(d *fakeDelivery, _ *fakeSteps) { d.data = []byte(`{"schema_version":2}`) }, "unsupported"},
		"subject differs": {func(d *fakeDelivery, _ *fakeSteps) { d.subject = "imagegraph.jobs.other" }, "malformed"},
		"other step": {func(d *fakeDelivery, _ *fakeSteps) {
			d.subject, d.data = "imagegraph.jobs.thumbnail", envelope(t, "thumbnail")
		}, "not handled"},
		"unknown step":    {func(_ *fakeDelivery, s *fakeSteps) { s.getErr = fmt.Errorf("%w: step", jobs.ErrNotFound) }, "unknown step"},
		"job mismatch":    {func(_ *fakeDelivery, s *fakeSteps) { s.step.JobID = assetID }, "job_id"},
		"profile differs": {func(_ *fakeDelivery, s *fakeSteps) { s.step.ProfileID = "other-profile" }, "profile_id"},
	} {
		t.Run(name, func(t *testing.T) {
			d, steps := newDelivery(t), newSteps()
			tc.mutate(d, steps)
			var called atomic.Int64
			r := newRuntime(t, nil, steps, succeed(nil, &called), testOptions())
			out := r.ProcessDelivery(context.Background(), d)
			if out.Action != ActionTerm || len(d.terms) != 1 || d.acks+d.naks != 0 {
				t.Fatalf("outcome %+v, delivery acks=%d naks=%d terms=%v", out, d.acks, d.naks, d.terms)
			}
			if !contains(out.Reason, tc.want) {
				t.Fatalf("reason %q does not mention %q", out.Reason, tc.want)
			}
			if steps.claims != 0 || called.Load() != 0 {
				t.Fatal("poison message was claimed or handled")
			}
		})
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// Claim outcomes map to ack only on durable proof; a live owner or a
// database error never acknowledges.
func TestClaimOutcomeMapping(t *testing.T) {
	opts := testOptions()
	for name, tc := range map[string]struct {
		err    error
		action Action
		delay  time.Duration
	}{
		"stale generation":    {fmt.Errorf("%w: gen", jobs.ErrStaleDispatch), ActionAck, 0},
		"terminal step":       {fmt.Errorf("%w: step is succeeded", jobs.ErrInvalidTransition), ActionAck, 0},
		"canceled":            {fmt.Errorf("%w: step is canceled", jobs.ErrCanceled), ActionAck, 0},
		"input invalidated":   {fmt.Errorf("%w: superseded", jobs.ErrInputInvalidated), ActionAck, 0},
		"owned by live lease": {fmt.Errorf("%w: owned", jobs.ErrConflict), ActionNak, opts.LeaseDuration},
		"retryable db":        {fmt.Errorf("%w: deadlock", jobs.ErrRetryable), ActionNak, opts.NakDelay},
		"db down":             {errors.New("connection refused"), ActionNak, opts.NakDelay},
		"step vanished":       {fmt.Errorf("%w: step", jobs.ErrNotFound), ActionTerm, 0},
	} {
		t.Run(name, func(t *testing.T) {
			d, steps := newDelivery(t), newSteps()
			steps.claimErr = tc.err
			var called atomic.Int64
			r := newRuntime(t, nil, steps, succeed(nil, &called), opts)
			out := r.ProcessDelivery(context.Background(), d)
			if out.Action != tc.action || out.Delay != tc.delay {
				t.Fatalf("outcome = %+v, want %s delay %s", out, tc.action, tc.delay)
			}
			acks, naks, terms := d.settled()
			if acks+naks+terms != 1 || called.Load() != 0 {
				t.Fatalf("settled acks=%d naks=%d terms=%d handler calls=%d", acks, naks, terms, called.Load())
			}
		})
	}
}

// Handler and commit outcomes: ack only after a durable commit, failure
// record or supersede; a failed commit is never acknowledged.
func TestAttemptOutcomeMapping(t *testing.T) {
	opts := testOptions()
	retryDelay := opts.Retry.Delay(2, opts.Rand)
	for name, tc := range map[string]struct {
		handler    funcHandler
		failErr    error
		supErr     error
		action     Action
		state      jobs.State
		failCode   string
		failDelay  time.Duration
		supersedes int
	}{
		"success":            {handler: succeed(nil, nil), action: ActionAck, state: jobs.StateSucceeded},
		"cancel wins commit": {handler: succeed(fmt.Errorf("%w: rejected", jobs.ErrCanceled), nil), action: ActionAck, state: jobs.StateCanceled},
		"commit invalidated": {handler: succeed(fmt.Errorf("%w: rev", jobs.ErrInputInvalidated), nil), action: ActionAck,
			state: jobs.StateSuperseded, supersedes: 1},
		"commit invalid vector": {handler: succeed(fmt.Errorf("%w: dim", jobs.ErrInvalidVector), nil), action: ActionAck,
			state: jobs.StateFailed, failCode: CodeInvalidResult},
		"commit db down":    {handler: succeed(errors.New("connection reset"), nil), action: ActionNak},
		"commit retryable":  {handler: succeed(fmt.Errorf("%w: deadlock", jobs.ErrRetryable), nil), action: ActionNak},
		"commit fenced":     {handler: succeed(fmt.Errorf("%w: token", jobs.ErrFenced), nil), action: ActionNak},
		"commit lease lost": {handler: succeed(fmt.Errorf("%w: expired", jobs.ErrLeaseLost), nil), action: ActionNak},
		"transient failure": {handler: func(context.Context, Task) (Commit, error) {
			return nil, Transient("provider_busy", "busy", nil)
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: "provider_busy", failDelay: retryDelay},
		"transient after above backoff": {handler: func(context.Context, Task) (Commit, error) {
			return nil, TransientAfter("wait_visible", "waiting", 90*time.Second, nil)
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: "wait_visible", failDelay: 90 * time.Second},
		"transient after below backoff": {handler: func(context.Context, Task) (Commit, error) {
			return nil, TransientAfter("wait_visible", "waiting", time.Millisecond, nil)
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: "wait_visible", failDelay: retryDelay},
		"transient after capped": {handler: func(context.Context, Task) (Commit, error) {
			return nil, TransientAfter("wait_visible", "waiting", 48*time.Hour, nil)
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: "wait_visible", failDelay: jobs.MaxRetryDelay},
		"transient after negative": {handler: func(context.Context, Task) (Commit, error) {
			return nil, TransientAfter("wait_visible", "waiting", -time.Hour, nil)
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: "wait_visible", failDelay: retryDelay},
		"permanent ignores retry after": {handler: func(context.Context, Task) (Commit, error) {
			return nil, &Failure{Failure: jobs.Failure{Category: jobs.CategoryPermanent, Code: "bad", Message: "bad"},
				RetryAfter: time.Hour}
		}, action: ActionAck, state: jobs.StateFailed, failCode: "bad"},
		"permanent failure": {handler: func(context.Context, Task) (Commit, error) {
			return nil, Permanent("input_content_mismatch", "bad bytes", nil)
		}, action: ActionAck, state: jobs.StateFailed, failCode: "input_content_mismatch"},
		"plain error": {handler: func(context.Context, Task) (Commit, error) {
			return nil, errors.New("/secret/path exploded")
		}, action: ActionAck, state: jobs.StateRetryWait, failCode: CodeHandlerError, failDelay: retryDelay},
		"panic": {handler: func(context.Context, Task) (Commit, error) { panic("boom") },
			action: ActionAck, state: jobs.StateRetryWait, failCode: CodeHandlerPanic, failDelay: retryDelay},
		"nil commit": {handler: func(context.Context, Task) (Commit, error) { return nil, nil },
			action: ActionAck, state: jobs.StateRetryWait, failCode: CodeHandlerError, failDelay: retryDelay},
		"input invalidated": {handler: func(context.Context, Task) (Commit, error) {
			return nil, fmt.Errorf("%w: generation moved", jobs.ErrInputInvalidated)
		}, action: ActionAck, state: jobs.StateSuperseded, supersedes: 1},
		"supersede refused": {handler: func(context.Context, Task) (Commit, error) {
			return nil, jobs.ErrInputInvalidated
		}, supErr: fmt.Errorf("%w: still active", jobs.ErrInvalidTransition), action: ActionAck, state: jobs.StateRetryWait,
			failCode: CodeSupersedeDenied, failDelay: retryDelay, supersedes: 1},
		"supersede db down": {handler: func(context.Context, Task) (Commit, error) {
			return nil, jobs.ErrInputInvalidated
		}, supErr: errors.New("db down"), action: ActionNak, supersedes: 1},
		"failure record db down": {handler: func(context.Context, Task) (Commit, error) {
			return nil, Transient("x", "y", nil)
		}, failErr: errors.New("db down"), action: ActionNak, failCode: "x", failDelay: retryDelay},
	} {
		t.Run(name, func(t *testing.T) {
			d, steps := newDelivery(t), newSteps()
			steps.failErr, steps.supErr = tc.failErr, tc.supErr
			r := newRuntime(t, nil, steps, tc.handler, opts)
			out := r.ProcessDelivery(context.Background(), d)
			acks, naks, terms := d.settled()
			if out.Action != tc.action || out.State != tc.state || terms != 0 {
				t.Fatalf("outcome = %+v (acks=%d naks=%d), want %s/%s", out, acks, naks, tc.action, tc.state)
			}
			if (tc.action == ActionAck) != (acks == 1 && naks == 0) {
				t.Fatalf("acks=%d naks=%d for %s", acks, naks, tc.action)
			}
			if tc.action == ActionNak && out.Delay != opts.NakDelay {
				t.Fatalf("nak delay = %s", out.Delay)
			}
			fails := steps.failCalls()
			if tc.failCode == "" && len(fails) != 0 || tc.failCode != "" && (len(fails) != 1 || fails[0].f.Code != tc.failCode || fails[0].delay != tc.failDelay) {
				t.Fatalf("fail calls = %+v, want code %q delay %s", fails, tc.failCode, tc.failDelay)
			}
			if len(fails) == 1 && fails[0].f.Code == CodeHandlerError && contains(fails[0].f.Message, "/secret") {
				t.Fatal("unclassified handler error text was persisted")
			}
			if steps.supersedes != tc.supersedes {
				t.Fatalf("supersedes = %d", steps.supersedes)
			}
		})
	}
}

// blockUntilDone is a handler that waits for its context.
func blockUntilDone(started chan<- struct{}) funcHandler {
	return func(ctx context.Context, _ Task) (Commit, error) {
		if started != nil {
			close(started)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

// A refused renewal (fenced or expired lease) cancels the handler; nothing
// is committed and the delivery is not acknowledged.
func TestLostLeaseCancelsHandler(t *testing.T) {
	for name, err := range map[string]error{
		"fenced":     fmt.Errorf("%w: reclaimed", jobs.ErrFenced),
		"lease lost": fmt.Errorf("%w: expired", jobs.ErrLeaseLost),
	} {
		t.Run(name, func(t *testing.T) {
			d, steps := newDelivery(t), newSteps()
			steps.renew = func(n int) (jobs.State, error) {
				if n < 3 {
					return jobs.StateRunning, nil
				}
				return "", err
			}
			r := newRuntime(t, nil, steps, blockUntilDone(nil), testOptions())
			out := r.ProcessDelivery(context.Background(), d)
			acks, naks, _ := d.settled()
			if out.Action != ActionNak || acks != 0 || naks != 1 || len(steps.failCalls()) != 0 || steps.supersedes != 0 {
				t.Fatalf("outcome %+v acks=%d naks=%d fails=%v", out, acks, naks, steps.failCalls())
			}
			if d.inProgress.Load() < 3 {
				t.Fatalf("InProgress sent %d times, want one per renewal", d.inProgress.Load())
			}
			if r.Stats().LeaseLost != 1 {
				t.Fatalf("stats = %+v", r.Stats())
			}
		})
	}
}

// Renewals that keep failing (database unreachable): the attempt gives up
// once LeaseDuration - RenewInterval has passed since the last confirmed
// renewal, one interval before the database lease expires. The clock is
// advanced by the renewals themselves, so the count is exact.
func TestUnconfirmedLeaseCancelsHandler(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	opts := testOptions()
	opts.LeaseDuration, opts.RenewInterval, opts.StoreTimeout = time.Second, 50*time.Millisecond, 100*time.Millisecond
	var mu sync.Mutex
	clock := time.Unix(0, 0)
	steps.renew = func(int) (jobs.State, error) {
		mu.Lock()
		clock = clock.Add(240 * time.Millisecond)
		mu.Unlock()
		return "", errors.New("connection refused")
	}
	r := newRuntime(t, nil, steps, blockUntilDone(nil), opts)
	r.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	out := r.ProcessDelivery(context.Background(), d)
	if out.Action != ActionNak || len(steps.failCalls()) != 0 {
		t.Fatalf("outcome %+v fails=%v", out, steps.failCalls())
	}
	// 240ms per failed renewal: 4 x 240 = 960ms >= 950ms (lease - renew)
	// gives up at the 4th; waiting for the full lease would need a 5th.
	steps.mu.Lock()
	n := steps.renews
	steps.mu.Unlock()
	if n != 4 {
		t.Fatalf("gave up after %d failed renewals, want 4", n)
	}
}

// cancel_requested seen on renewal stops the handler and the attempt is
// finished through Fail, which the store turns into canceled.
func TestCancelRequestedStopsAttempt(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	steps.failState = jobs.StateCanceled
	steps.renew = func(n int) (jobs.State, error) { return jobs.StateCancelRequested, nil }
	r := newRuntime(t, nil, steps, blockUntilDone(nil), testOptions())
	out := r.ProcessDelivery(context.Background(), d)
	fails := steps.failCalls()
	if out.Action != ActionAck || out.State != jobs.StateCanceled || len(fails) != 1 || fails[0].f.Code != CodeCancelRequested {
		t.Fatalf("outcome %+v fails=%+v", out, fails)
	}
}

func TestHandlerTimeout(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	opts := testOptions()
	opts.HandlerTimeout = 50 * time.Millisecond
	r := newRuntime(t, nil, steps, blockUntilDone(nil), opts)
	out := r.ProcessDelivery(context.Background(), d)
	fails := steps.failCalls()
	if out.Action != ActionAck || len(fails) != 1 || fails[0].f.Code != CodeHandlerTimeout || fails[0].f.Category != jobs.CategoryTransient {
		t.Fatalf("outcome %+v fails=%+v", out, fails)
	}
}

// Canceling the attempt context (shutdown after the drain deadline) records
// a retryable worker_shutdown failure and acknowledges.
func TestShutdownCancelRecordsRetryableFailure(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	r := newRuntime(t, nil, steps, blockUntilDone(nil), testOptions())
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	out := r.ProcessDelivery(ctx, d)
	fails := steps.failCalls()
	if out.Action != ActionAck || len(fails) != 1 || fails[0].f.Code != CodeWorkerShutdown {
		t.Fatalf("outcome %+v fails=%+v", out, fails)
	}
}

// An ack that fails after a durable outcome is reported but changes nothing:
// a redelivery observes the committed state.
func TestAckFailureReported(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	d.ackErr = errors.New("connection closed")
	r := newRuntime(t, nil, steps, succeed(nil, nil), testOptions())
	out := r.ProcessDelivery(context.Background(), d)
	if out.Action != ActionAck || out.State != jobs.StateSucceeded || out.SettleErr == nil {
		t.Fatalf("outcome %+v", out)
	}
}

// fakeSource serves pushed deliveries: a Fetch returns as soon as at least
// one is available (up to max) or ctx is done. It records requested batch
// sizes and how many fetches are currently waiting.
type fakeSource struct {
	mu       sync.Mutex
	queue    []messaging.Delivery
	requests []int
	waiting  int
	wake     chan struct{}
	onFetch  func(n int)
}

func (s *fakeSource) push(d ...messaging.Delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, d...)
	if s.wake != nil {
		close(s.wake)
		s.wake = nil
	}
}

func (s *fakeSource) take(max int) []messaging.Delivery {
	k := min(max, len(s.queue))
	out := s.queue[:k:k]
	s.queue = s.queue[k:]
	return out
}

func (s *fakeSource) Fetch(ctx context.Context, max int) ([]messaging.Delivery, error) {
	s.mu.Lock()
	s.requests = append(s.requests, max)
	n := len(s.requests)
	hook := s.onFetch
	out := s.take(max)
	s.mu.Unlock()
	if hook != nil {
		hook(n)
	}
	for len(out) == 0 {
		s.mu.Lock()
		if s.wake == nil {
			s.wake = make(chan struct{})
		}
		w := s.wake
		s.waiting++
		s.mu.Unlock()
		select {
		case <-w:
		case <-ctx.Done():
		}
		s.mu.Lock()
		s.waiting--
		out = s.take(max)
		s.mu.Unlock()
		if ctx.Err() != nil {
			break
		}
	}
	return out, nil
}

func (s *fakeSource) maxRequested() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := 0
	for _, r := range s.requests {
		m = max(m, r)
	}
	return m
}

func (s *fakeSource) waitingFetches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiting
}

func runAsync(r *Runtime) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	return cancel, done
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Fetches never ask for more than the free capacity; with every slot busy
// no fetch is outstanding.
func TestRunFetchesOnlyFreeCapacity(t *testing.T) {
	src := &fakeSource{}
	release := make(chan struct{})
	var started atomic.Int64
	h := funcHandler(func(ctx context.Context, _ Task) (Commit, error) {
		started.Add(1)
		<-release
		return func(context.Context, jobs.Lease) error { return nil }, nil
	})
	opts := testOptions()
	opts.Concurrency = 2
	ds := []*fakeDelivery{newDelivery(t), newDelivery(t), newDelivery(t)}
	src.push(ds[0], ds[1], ds[2])
	r := newRuntime(t, src, newSteps(), h, opts)
	cancel, done := runAsync(r)
	waitFor(t, "two attempts", func() bool { return started.Load() == 2 })
	// Both slots are busy: nothing is fetching, the third message stays
	// queued (deterministic: only a free slot calls Fetch).
	src.mu.Lock()
	queued, requests := len(src.queue), len(src.requests)
	src.mu.Unlock()
	if started.Load() != 2 || queued != 1 || requests != 2 || src.maxRequested() != 1 || src.waitingFetches() != 0 {
		t.Fatalf("started %d queued %d requests %d max fetch %d waiting %d",
			started.Load(), queued, requests, src.maxRequested(), src.waitingFetches())
	}
	close(release)
	waitFor(t, "third attempt", func() bool { return started.Load() == 3 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for i, d := range ds {
		if a, n, tm := d.settled(); a != 1 || n+tm != 0 {
			t.Fatalf("delivery %d: acks=%d naks=%d terms=%d", i, a, n, tm)
		}
	}
}

// A single message is processed as soon as it arrives, even with several
// slots and a fetch window far longer than the test (1h): processing never
// waits for a batch to fill. InProgress is sent on receipt, before the
// claim. A freed slot fetches again at once while the other slot's fetch is
// still pending, so later messages start without waiting for any window.
func TestRunDispatchesEachMessageOnArrivalAndRefillsSlots(t *testing.T) {
	src := &fakeSource{}
	steps := newSteps()
	var started atomic.Int64
	inProgressAtClaim := make(chan int64, 4)
	releases := make(chan struct{}, 4)
	h := funcHandler(func(ctx context.Context, tk Task) (Commit, error) {
		started.Add(1)
		select {
		case <-releases:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return func(context.Context, jobs.Lease) error { return nil }, nil
	})
	opts := testOptions()
	opts.Concurrency = 3
	opts.FetchMaxWait = time.Hour
	// No renewal tick (and its InProgress) can happen during the test.
	opts.LeaseDuration, opts.RenewInterval = time.Hour, 10*time.Minute
	r := newRuntime(t, src, steps, h, opts)
	claimSteps := &claimSpy{fakeSteps: steps}
	claimSteps.setOnClaim(func() {})
	r.steps = claimSteps
	cancel, done := runAsync(r)
	defer func() {
		cancel()
		<-done
	}()
	waitFor(t, "all slots fetching", func() bool { return src.waitingFetches() == 3 })

	d1 := newDelivery(t)
	claimSteps.setOnClaim(func() { inProgressAtClaim <- d1.inProgress.Load() })
	src.push(d1)
	waitFor(t, "first attempt", func() bool { return started.Load() == 1 })
	if n := <-inProgressAtClaim; n != 1 {
		t.Fatalf("InProgress calls before claim = %d, want 1 (on receipt)", n)
	}
	// The two other slots are still waiting on their pending fetches.
	waitFor(t, "two pending fetches", func() bool { return src.waitingFetches() == 2 })

	releases <- struct{}{}
	waitFor(t, "first acknowledged", func() bool { a, _, _ := d1.settled(); return a == 1 })
	// The freed slot fetches again immediately: three fetches wait.
	waitFor(t, "slot refilled", func() bool { return src.waitingFetches() == 3 })
	claimSteps.setOnClaim(func() {})
	d2, d3, d4 := newDelivery(t), newDelivery(t), newDelivery(t)
	src.push(d2, d3, d4)
	waitFor(t, "three concurrent attempts", func() bool { return started.Load() == 4 })
	if src.maxRequested() != 1 {
		t.Fatalf("max fetch size %d, want 1 per slot", src.maxRequested())
	}
	for range 3 {
		releases <- struct{}{}
	}
	for _, d := range []*fakeDelivery{d2, d3, d4} {
		waitFor(t, "acknowledged", func() bool { a, _, _ := d.settled(); return a == 1 })
	}
}

// claimSpy calls onClaim before delegating a claim.
type claimSpy struct {
	*fakeSteps
	mu      sync.Mutex
	onClaim func()
}

func (c *claimSpy) setOnClaim(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onClaim = f
}

func (c *claimSpy) Claim(ctx context.Context, r jobs.ClaimRequest) (jobs.Lease, error) {
	c.mu.Lock()
	f := c.onClaim
	c.mu.Unlock()
	f()
	return c.fakeSteps.Claim(ctx, r)
}

// A commit that panics is a failed commit: not acknowledged (Nak).
func TestCommitPanicIsNotAcknowledged(t *testing.T) {
	d, steps := newDelivery(t), newSteps()
	h := funcHandler(func(context.Context, Task) (Commit, error) {
		return func(context.Context, jobs.Lease) error { panic("driver bug") }, nil
	})
	r := newRuntime(t, nil, steps, h, testOptions())
	out := r.ProcessDelivery(context.Background(), d)
	acks, naks, _ := d.settled()
	if out.Action != ActionNak || acks != 0 || naks != 1 || len(steps.failCalls()) != 0 || r.Stats().CommitErrors != 1 {
		t.Fatalf("outcome %+v acks=%d naks=%d fails=%v stats=%+v", out, acks, naks, steps.failCalls(), r.Stats())
	}
}

// Shutdown waits for the in-flight attempt to finish within the drain
// deadline: its result is committed and acknowledged.
func TestRunDrainsInFlight(t *testing.T) {
	src := &fakeSource{}
	d := newDelivery(t)
	src.push(d)
	started := make(chan struct{})
	release := make(chan struct{})
	var committed atomic.Int64
	h := funcHandler(func(ctx context.Context, _ Task) (Commit, error) {
		close(started)
		<-release
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return func(context.Context, jobs.Lease) error { committed.Add(1); return nil }, nil
	})
	r := newRuntime(t, src, newSteps(), h, testOptions())
	cancel, done := runAsync(r)
	<-started
	cancel()
	select {
	case <-done:
		t.Fatal("Run returned before the in-flight attempt finished")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if a, _, _ := d.settled(); a != 1 || committed.Load() != 1 {
		t.Fatalf("acks=%d committed=%d", a, committed.Load())
	}
}

// After the drain deadline the in-flight attempt is canceled and recorded
// as a retryable worker_shutdown failure; Run returns.
func TestRunDrainDeadlineCancelsInFlight(t *testing.T) {
	src := &fakeSource{}
	d := newDelivery(t)
	src.push(d)
	started := make(chan struct{})
	steps := newSteps()
	opts := testOptions()
	opts.DrainDeadline = 100 * time.Millisecond
	r := newRuntime(t, src, steps, blockUntilDone(started), opts)
	cancel, done := runAsync(r)
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	fails := steps.failCalls()
	if a, _, _ := d.settled(); a != 1 || len(fails) != 1 || fails[0].f.Code != CodeWorkerShutdown {
		t.Fatalf("acks=%d fails=%+v", a, fails)
	}
}

// A delivery fetched while shutdown begins is not started: it is made
// redeliverable at once.
func TestRunDoesNotStartWorkAfterShutdown(t *testing.T) {
	src := &fakeSource{}
	d := newDelivery(t)
	src.push(d)
	steps := newSteps()
	r := newRuntime(t, src, steps, succeed(nil, nil), testOptions())
	ctx, cancel := context.WithCancel(context.Background())
	src.onFetch = func(int) { cancel() }
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if a, n, _ := d.settled(); a != 0 || n != 1 || steps.claims != 0 {
		t.Fatalf("acks=%d naks=%d claims=%d", a, n, steps.claims)
	}
}

// Regression: the drain deadline starts at shutdown, not at startup. A
// message arriving after DrainDeadline has elapsed since Run started is
// processed normally (its attempt is not canceled as worker_shutdown).
func TestRunDrainDeadlineCountsFromShutdown(t *testing.T) {
	src := &fakeSource{}
	steps := newSteps()
	var committed atomic.Int64
	opts := testOptions()
	opts.DrainDeadline = 50 * time.Millisecond
	inner := succeed(nil, &committed)
	h := funcHandler(func(ctx context.Context, tk Task) (Commit, error) {
		if err := ctx.Err(); err != nil {
			return nil, err // a database call would fail the same way
		}
		return inner(ctx, tk)
	})
	r := newRuntime(t, src, steps, h, opts)
	cancel, done := runAsync(r)
	defer func() {
		cancel()
		<-done
	}()
	waitFor(t, "fetching", func() bool { return src.waitingFetches() == 1 })
	time.Sleep(200 * time.Millisecond) // well past the drain deadline
	d := newDelivery(t)
	src.push(d)
	waitFor(t, "settled", func() bool { a, n, tm := d.settled(); return a+n+tm > 0 })
	if a, _, _ := d.settled(); a != 1 || committed.Load() != 1 || len(steps.failCalls()) != 0 {
		t.Fatalf("committed=%d fails=%+v", committed.Load(), steps.failCalls())
	}
	select {
	case err := <-done:
		t.Fatalf("Run returned before shutdown: %v", err)
	default:
	}
}

// Slot loops record progress on every fetch cycle, also when nothing
// arrives (liveness does not depend on work or dependencies).
func TestSlotProgress(t *testing.T) {
	r := newRuntime(t, &fakeSource{}, newSteps(), funcHandler(func(context.Context, Task) (Commit, error) { return nil, nil }), testOptions())
	start := r.OldestSlotProgress()
	if start.IsZero() || time.Since(start) > time.Minute {
		t.Fatalf("initial progress %v", start)
	}
	cancel, done := runAsync(r)
	deadline := time.Now().Add(10 * time.Second)
	for !r.OldestSlotProgress().After(start) {
		if time.Now().After(deadline) {
			t.Fatal("slot progress did not advance")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// The runtime retry delay is the larger of the backoff and the handler's
// minimum, the minimum capped at jobs.MaxRetryDelay.
func TestRetryDelayCombinesBackoffAndMinimum(t *testing.T) {
	for _, tc := range []struct{ backoff, after, want time.Duration }{
		{time.Second, 0, time.Second},
		{time.Second, -time.Minute, time.Second},
		{time.Second, 5*time.Minute + 31*time.Second, 5*time.Minute + 31*time.Second},
		{5 * time.Minute, time.Minute, 5 * time.Minute},
		{0, 2 * jobs.MaxRetryDelay, jobs.MaxRetryDelay},
	} {
		if got := retryDelay(tc.backoff, tc.after); got != tc.want {
			t.Errorf("retryDelay(%s, %s) = %s, want %s", tc.backoff, tc.after, got, tc.want)
		}
	}
}
