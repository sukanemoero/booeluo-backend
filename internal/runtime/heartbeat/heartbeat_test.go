package heartbeat

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
)

const testID = "00000000-0000-4000-8000-000000000001"

type fakeStore struct {
	mu       sync.Mutex
	beats    []heartbeat.Beat
	stopped  []string
	err      error
	stopErr  error
	block    bool // Upsert blocks until its context ends
	cleanups []time.Duration
	cleanErr error
	written  chan struct{}
	cleaned  chan struct{}
}

func newFakeStore() *fakeStore {
	return &fakeStore{written: make(chan struct{}, 100), cleaned: make(chan struct{}, 100)}
}

func (f *fakeStore) Upsert(ctx context.Context, b heartbeat.Beat) error {
	if f.block {
		<-ctx.Done()
		f.written <- struct{}{}
		return ctx.Err()
	}
	f.mu.Lock()
	err := f.err
	if err == nil {
		f.beats = append(f.beats, b)
	}
	f.mu.Unlock()
	f.written <- struct{}{}
	return err
}

func (f *fakeStore) MarkStopped(_ context.Context, id, role string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = append(f.stopped, id+"/"+role)
	return f.stopErr
}

func (f *fakeStore) Cleanup(_ context.Context, retention time.Duration, limit int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit != DefaultCleanupBatch {
		return 0, errors.New("unexpected limit")
	}
	f.cleanups = append(f.cleanups, retention)
	f.cleaned <- struct{}{}
	return 2, f.cleanErr
}

func (f *fakeStore) setErr(err error) { f.mu.Lock(); f.err = err; f.mu.Unlock() }

func (f *fakeStore) snapshot() ([]heartbeat.Beat, []string, []time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]heartbeat.Beat(nil), f.beats...), append([]string(nil), f.stopped...), append([]time.Duration(nil), f.cleanups...)
}

// fakeReady returns a fixed report and records the maxAge asked for.
type fakeReady struct {
	mu     sync.Mutex
	rep    corehealth.Report
	maxAge []time.Duration
}

func (r *fakeReady) Cached(_ context.Context, maxAge time.Duration) corehealth.Report {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.maxAge = append(r.maxAge, maxAge)
	return r.rep
}

func (r *fakeReady) set(rep corehealth.Report) { r.mu.Lock(); r.rep = rep; r.mu.Unlock() }

type fakeTicker struct{ c chan time.Time }

func (t *fakeTicker) C() <-chan time.Time { return t.c }
func (t *fakeTicker) Stop()               {}

type harness struct {
	t      *testing.T
	store  *fakeStore
	ready  *fakeReady
	ticker *fakeTicker
	logs   *syncBuffer
	w      *Writer
	cancel context.CancelFunc
	done   chan error
	now    time.Time
	nowMu  sync.Mutex
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func okReport() corehealth.Report {
	return corehealth.Report{Status: corehealth.StatusOK, Checks: []corehealth.CheckReport{
		{Name: "postgres", Required: true, Result: corehealth.Result{Status: corehealth.StatusOK, Code: "ok", Duration: 4 * time.Millisecond}}}}
}

func start(t *testing.T, mut func(*Options)) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), ready: &fakeReady{rep: okReport()}, ticker: &fakeTicker{c: make(chan time.Time)},
		logs: &syncBuffer{}, now: time.Unix(1000, 0)}
	opts := Options{InstanceID: testID, Role: "outbox", Label: "blue-1", Interval: 10 * time.Second, StaleAfter: 30 * time.Second,
		Ready: h.ready, Store: h.store, Logger: slog.New(slog.NewTextHandler(h.logs, nil)),
		NewTicker: func(d time.Duration) Ticker {
			if d != 10*time.Second {
				t.Errorf("ticker interval %s", d)
			}
			return h.ticker
		},
		Now: func() time.Time { h.nowMu.Lock(); defer h.nowMu.Unlock(); return h.now }}
	if mut != nil {
		mut(&opts)
	}
	w, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	h.w = w
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel, h.done = cancel, make(chan error, 1)
	go func() { h.done <- w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-h.done })
	return h
}

func (h *harness) waitWrite() {
	h.t.Helper()
	select {
	case <-h.store.written:
	case <-time.After(10 * time.Second):
		h.t.Fatal("no write")
	}
}

func (h *harness) tick() {
	h.t.Helper()
	select {
	case h.ticker.c <- time.Time{}:
	case <-time.After(10 * time.Second):
		h.t.Fatal("writer did not take the tick")
	}
	h.waitWrite()
}

func (h *harness) advance(d time.Duration) { h.nowMu.Lock(); h.now = h.now.Add(d); h.nowMu.Unlock() }

func (h *harness) stop() error {
	h.t.Helper()
	h.cancel()
	select {
	case err := <-h.done:
		h.done <- err // for the cleanup
		return err
	case <-time.After(10 * time.Second):
		h.t.Fatal("Run did not return")
		return nil
	}
}

// One beat at startup and one per tick, with the role's cached report
// (maxAge = interval) mapped to fixed identifiers; shutdown marks the
// instance stopped and Run returns nil.
func TestWriterSchedulingAndShutdown(t *testing.T) {
	h := start(t, nil)
	h.waitWrite()
	beats, _, _ := h.store.snapshot()
	if len(beats) != 1 {
		t.Fatalf("beats at startup = %d", len(beats))
	}
	b := beats[0]
	if b.InstanceID != testID || b.Role != "outbox" || b.Label != "blue-1" || b.Status != heartbeat.StatusReady ||
		b.StaleAfter != 30*time.Second || len(b.Checks) != 1 || b.Checks[0].DurationMS != 4 {
		t.Fatalf("beat = %+v", b)
	}
	h.ready.set(corehealth.Report{Status: corehealth.StatusFailing, Checks: []corehealth.CheckReport{{Name: "nats", Required: true,
		Result: corehealth.Failing("nats_disconnected", errors.New("nats: no servers available at 10.1.1.1:4222"))}}})
	h.tick()
	h.tick()
	beats, _, _ = h.store.snapshot()
	if len(beats) != 3 || beats[2].Status != heartbeat.StatusNotReady || beats[2].Checks[0].Code != "nats_disconnected" {
		t.Fatalf("beats = %+v", beats)
	}
	for _, a := range h.ready.maxAge {
		if a != 10*time.Second {
			t.Fatalf("report maxAge %s, want the interval", a)
		}
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if _, stopped, _ := h.store.snapshot(); len(stopped) != 1 || stopped[0] != testID+"/outbox" {
		t.Fatalf("stopped = %v", stopped)
	}
	if strings.Contains(h.logs.String(), "10.1.1.1") {
		t.Fatal("check details logged by the writer")
	}
}

// Failures are logged once per transition, never crash the writer, and
// recovery is logged once.
func TestWriterTransitionLogging(t *testing.T) {
	h := start(t, nil)
	h.waitWrite()
	count := func(msg string) int { return strings.Count(h.logs.String(), msg) }
	// A beat logs its transition after the write returns: poll.
	waitCount := func(msg string, n int) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for count(msg) < n {
			if time.Now().After(deadline) {
				t.Fatalf("%q logged %d times, want %d:\n%s", msg, count(msg), n, h.logs)
			}
			time.Sleep(time.Millisecond)
		}
	}
	h.store.setErr(errors.New("database is down"))
	for range 5 {
		h.tick()
	}
	waitCount("heartbeat write failing", 1)
	h.store.setErr(nil)
	h.tick()
	h.tick()
	waitCount("heartbeat write recovered", 1)
	h.store.setErr(errors.New("down again"))
	h.tick()
	waitCount("heartbeat write failing", 2)
	if err := h.stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	// Exactly once per transition, never per beat.
	if f, r := count("heartbeat write failing"), count("heartbeat write recovered"); f != 2 || r != 1 {
		t.Fatalf("failing logged %d times, recovered %d times:\n%s", f, r, h.logs)
	}
}

// A hanging store is bounded by the write timeout and the stopped write
// by the stop timeout: the writer never blocks the role.
func TestWriterBoundedWrites(t *testing.T) {
	h := start(t, func(o *Options) {
		o.WriteTimeout, o.StopTimeout = 50*time.Millisecond, 50*time.Millisecond
		o.Store.(*fakeStore).block = true
	})
	h.waitWrite()
	start := time.Now()
	if err := h.stop(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("shutdown took %s", d)
	}
}

// A failing stopped write is logged, not returned.
func TestWriterStopFailure(t *testing.T) {
	h := start(t, func(o *Options) { o.Store.(*fakeStore).stopErr = errors.New("database is down") })
	h.waitWrite()
	if err := h.stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if !strings.Contains(h.logs.String(), "will turn stale") {
		t.Fatalf("logs:\n%s", h.logs)
	}
}

// Only the retention owner cleans up, at most once per CleanupEvery, after
// a successful write.
func TestWriterRetentionOwner(t *testing.T) {
	h := start(t, nil)
	h.waitWrite()
	h.tick()
	_ = h.stop()
	if _, _, c := h.store.snapshot(); len(c) != 0 {
		t.Fatalf("non-owner cleaned up %v", c)
	}

	h = start(t, func(o *Options) { o.Cleaner = o.Store.(*fakeStore); o.Retention = 24 * time.Hour })
	waitClean := func() {
		t.Helper()
		select {
		case <-h.store.cleaned:
		case <-time.After(10 * time.Second):
			t.Fatal("no cleanup")
		}
	}
	h.waitWrite()
	waitClean()
	h.tick() // within CleanupEvery: no cleanup
	h.advance(time.Minute)
	h.tick()
	waitClean()
	h.store.setErr(errors.New("down"))
	h.advance(time.Minute)
	h.tick() // failed write: no cleanup
	h.tick()
	if err := h.stop(); err != nil {
		t.Fatal(err)
	}
	if _, _, c := h.store.snapshot(); len(c) != 2 || c[0] != 24*time.Hour {
		t.Fatalf("cleanups = %v", c)
	}
	if !strings.Contains(h.logs.String(), "deleted=2") {
		t.Fatalf("logs:\n%s", h.logs)
	}
}

func TestNewValidates(t *testing.T) {
	base := Options{InstanceID: testID, Role: "api", Interval: 10 * time.Second, StaleAfter: 30 * time.Second,
		Ready: &fakeReady{}, Store: newFakeStore()}
	if _, err := New(base); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Options){
		"bad id":              func(o *Options) { o.InstanceID = "x" },
		"migrate":             func(o *Options) { o.Role = "migrate" },
		"bad label":           func(o *Options) { o.Label = "a b" },
		"no interval":         func(o *Options) { o.Interval = 0 },
		"stale below 2x":      func(o *Options) { o.StaleAfter = 19 * time.Second },
		"no store":            func(o *Options) { o.Store = nil },
		"no ready":            func(o *Options) { o.Ready = nil },
		"retention too short": func(o *Options) { o.Cleaner = newFakeStore(); o.Retention = 59 * time.Second },
	} {
		o := base
		mut(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	o := base
	o.Version = "(devel)"
	if w, err := New(o); err != nil || w.opts.Version != "" {
		t.Fatalf("odd version: %v", err)
	}
}

// A slow readiness check is bounded by the beat's report timeout: the beat
// is skipped (logged once as failing), later beats wait for the same
// pending evaluation instead of starting more, and the result is written
// once it arrives.
func TestWriterSlowReport(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	slow := corehealth.CheckFunc("postgres", func(context.Context) corehealth.Result {
		calls.Add(1)
		<-release // ignores its context, like a hung driver call
		return corehealth.OK()
	})
	agg := corehealth.MustAggregator(corehealth.AggregatorOptions{Timeout: time.Minute, CacheTTL: -1,
		Logger: slog.New(slog.DiscardHandler)}, corehealth.Registration{Checker: slow, Required: true})
	h := start(t, func(o *Options) { o.Ready = agg; o.ReportTimeout = 30 * time.Millisecond })
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	// The first beat and three more ticks: each beat gives up after its
	// budget; the writer keeps taking ticks (it is not blocked).
	for range 3 {
		select {
		case h.ticker.c <- time.Time{}:
		case <-time.After(10 * time.Second):
			t.Fatal("writer blocked by a slow report")
		}
	}
	if beats, _, _ := h.store.snapshot(); len(beats) != 0 {
		t.Fatalf("beats written without a report: %d", len(beats))
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("checker started %d times while pending, want 1", n)
	}
	close(release)
	// The beat still waiting (or the next one) receives the pending
	// report and writes it.
	deadline := time.After(10 * time.Second)
	for written := false; !written; {
		select {
		case <-h.store.written:
			written = true
		case h.ticker.c <- time.Time{}:
		case <-deadline:
			t.Fatal("pending report never written")
		}
	}
	if err := h.stop(); err != nil {
		t.Fatal(err)
	}
	beats, _, _ := h.store.snapshot()
	if len(beats) < 1 || beats[0].Status != heartbeat.StatusReady || calls.Load() != 1 {
		t.Fatalf("beats after release = %+v (checker calls %d)", beats, calls.Load())
	}
	logs := h.logs.String()
	// Logged once for all skipped beats (recovery logging is covered by
	// TestWriterTransitionLogging; here the stop may race it).
	if strings.Count(logs, "heartbeat write failing") != 1 || !strings.Contains(logs, "report timeout") {
		t.Fatalf("logs:\n%s", logs)
	}
}
