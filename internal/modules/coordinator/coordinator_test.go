package coordinator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

type fakeStore struct {
	mu        sync.Mutex
	calls     []string
	limits    map[string]int
	policy    jobs.RedispatchPolicy
	delay     func(int) time.Duration
	results   map[string][]jobs.StepChange
	errs      map[string]error
	lagging   int
	onQueue   func()
	ticksSeen int
}

func newFake() *fakeStore {
	return &fakeStore{limits: map[string]int{}, results: map[string][]jobs.StepChange{}, errs: map[string]error{}}
}

func (f *fakeStore) call(name string, limit int) ([]jobs.StepChange, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, name)
	f.limits[name] = limit
	return f.results[name], f.errs[name]
}

func (f *fakeStore) ReclaimExpired(_ context.Context, limit int, d func(int) time.Duration) ([]jobs.StepChange, error) {
	f.mu.Lock()
	f.delay = d
	f.mu.Unlock()
	return f.call("reclaim", limit)
}

func (f *fakeStore) SettleBlocked(_ context.Context, limit int) ([]jobs.StepChange, error) {
	return f.call("settle", limit)
}

func (f *fakeStore) RecoverDispatches(_ context.Context, p jobs.RedispatchPolicy, limit int) ([]jobs.StepChange, int, error) {
	f.mu.Lock()
	f.policy = p
	f.mu.Unlock()
	ch, err := f.call("recover", limit)
	return ch, f.lagging, err
}

func (f *fakeStore) QueueDue(_ context.Context, limit int) ([]jobs.StepChange, error) {
	ch, err := f.call("queue", limit)
	f.mu.Lock()
	f.ticksSeen++
	cb := f.onQueue
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return ch, err
}

func (f *fakeStore) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func testOptions() Options {
	return Options{
		PollInterval: time.Hour, BatchSize: 2, ReclaimBatchSize: 3,
		Redispatch: jobs.RedispatchPolicy{StaleAfter: 15 * time.Minute, MaxRedispatches: 3},
		Retry:      jobs.RetryPolicy{Base: time.Second, Max: time.Minute},
		Rand:       func() float64 { return 0.5 },
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestNewValidates(t *testing.T) {
	if _, err := New(nil, testOptions()); err == nil {
		t.Fatal("nil store accepted")
	}
	for name, mod := range map[string]func(*Options){
		"poll":         func(o *Options) { o.PollInterval = 0 },
		"batch":        func(o *Options) { o.BatchSize = 0 },
		"reclaim":      func(o *Options) { o.ReclaimBatchSize = 0 },
		"stale":        func(o *Options) { o.Redispatch.StaleAfter = 0 },
		"redispatches": func(o *Options) { o.Redispatch.MaxRedispatches = -1 },
		"retry":        func(o *Options) { o.Retry = jobs.RetryPolicy{Base: time.Minute, Max: time.Second} },
	} {
		o := testOptions()
		mod(&o)
		if _, err := New(newFake(), o); err == nil {
			t.Errorf("%s: invalid options accepted", name)
		}
	}
}

func TestTickPhases(t *testing.T) {
	f := newFake()
	f.results["reclaim"] = []jobs.StepChange{{From: jobs.StateRunning, To: jobs.StateRetryWait, Code: jobs.CodeLeaseExpired, Reason: jobs.CodeLeaseExpired}}
	f.results["settle"] = []jobs.StepChange{{From: jobs.StatePending, To: jobs.StateCanceled, Code: jobs.CodeDependencyFailed}}
	f.results["recover"] = []jobs.StepChange{
		{From: jobs.StateQueued, To: jobs.StateQueued, Reason: jobs.RedispatchReasonDead},
		{From: jobs.StateQueued, To: jobs.StateFailed, Code: jobs.CodeRedispatchExhausted},
	}
	f.results["queue"] = []jobs.StepChange{{From: jobs.StatePending, To: jobs.StateQueued}, {From: jobs.StateRetryWait, To: jobs.StateSuperseded, Code: jobs.CodeInputInvalidated}}
	f.lagging = 4
	c, err := New(f, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := f.Calls(); len(got) != 4 || got[0] != "reclaim" || got[1] != "settle" || got[2] != "recover" || got[3] != "queue" {
		t.Fatalf("phase order = %v", got)
	}
	if f.limits["reclaim"] != 3 || f.limits["queue"] != 2 || f.policy.StaleAfter != 15*time.Minute {
		t.Fatalf("limits = %v policy = %+v", f.limits, f.policy)
	}
	// Retry delay uses the policy with injected jitter.
	if d := f.delay(2); d != time.Second { // base 1s * 2 * 0.5
		t.Fatalf("retry delay = %s", d)
	}
	if len(res.Changes) != 6 || !res.Backlog || res.LaggingDispatches != 4 {
		t.Fatalf("result = %+v", res)
	}
	s := c.Stats()
	want := Stats{Ticks: 1, Queued: 1, Redispatched: 1, Reclaimed: 1, Settled: 1, Failed: 1, Superseded: 1}
	if s != want {
		t.Fatalf("stats = %+v, want %+v", s, want)
	}
}

func TestTickContinuesAfterPhaseError(t *testing.T) {
	f := newFake()
	f.errs["settle"] = errors.New("db down")
	c, _ := New(f, testOptions())
	res, err := c.Tick(context.Background())
	if err == nil || res.Backlog {
		t.Fatalf("tick = %+v, %v", res, err)
	}
	if got := f.Calls(); len(got) != 4 {
		t.Fatalf("phases after an error = %v", got)
	}
	if c.Stats().FailedTicks != 1 {
		t.Fatalf("stats = %+v", c.Stats())
	}
	// A canceled context runs no phase.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f2 := newFake()
	c2, _ := New(f2, testOptions())
	if _, err := c2.Tick(ctx); err != nil || len(f2.Calls()) != 0 {
		t.Fatalf("canceled tick: %v %v", err, f2.Calls())
	}
}

// Run ticks again at once while there is a backlog, then waits for the poll
// interval (one hour here), and returns nil on cancellation.
func TestRunBacklogAndShutdown(t *testing.T) {
	f := newFake()
	f.results["queue"] = []jobs.StepChange{{To: jobs.StateQueued}, {To: jobs.StateQueued}} // == batch size: backlog
	reachedIdle := make(chan struct{})
	f.onQueue = func() {
		f.mu.Lock()
		n := f.ticksSeen
		if n == 3 {
			f.results["queue"] = nil // backlog drained
		}
		f.mu.Unlock()
		if n == 4 {
			close(reachedIdle)
		}
	}
	c, _ := New(f, testOptions())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	<-reachedIdle
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	// Four ticks: three with a full batch, one idle; then the hour-long
	// poll wait was interrupted by shutdown.
	if s := c.Stats(); s.Ticks != 4 || s.Queued != 6 {
		t.Fatalf("stats = %+v", s)
	}
}

// The loop records progress after every tick.
func TestLastProgressAdvances(t *testing.T) {
	c, err := New(newFake(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	start := c.LastProgress()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for !c.LastProgress().After(start) {
		if time.Now().After(deadline) {
			t.Fatal("progress did not advance")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
