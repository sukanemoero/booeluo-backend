package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

func TestBackoff(t *testing.T) {
	b := Backoff{Base: time.Second, Max: 30 * time.Second}
	one := func() float64 { return 0.999999999 }
	zero := func() float64 { return 0 }
	cases := []struct {
		attempt int
		lo, hi  time.Duration
	}{
		{0, 500 * time.Millisecond, time.Second},
		{1, 500 * time.Millisecond, time.Second},
		{2, time.Second, 2 * time.Second},
		{3, 2 * time.Second, 4 * time.Second},
		{5, 8 * time.Second, 16 * time.Second},
		{6, 15 * time.Second, 30 * time.Second},
		{1000, 15 * time.Second, 30 * time.Second},
	}
	for _, c := range cases {
		if got := b.Delay(c.attempt, zero); got != c.lo {
			t.Errorf("attempt %d rnd 0: %s, want %s", c.attempt, got, c.lo)
		}
		if got := b.Delay(c.attempt, one); got < c.hi-time.Millisecond || got > c.hi {
			t.Errorf("attempt %d rnd ~1: %s, want ~%s", c.attempt, got, c.hi)
		}
	}
	if got := b.Delay(3, func() float64 { return 7 }); got != 2*time.Second {
		t.Errorf("out-of-range rnd: %s", got)
	}
	if got := (Backoff{}).Delay(3, zero); got != 0 {
		t.Errorf("zero policy: %s", got)
	}
}

type call struct {
	op    string
	id    int64
	delay time.Duration
}

type fakeStore struct {
	mu        sync.Mutex
	batches   [][]messaging.OutboxRecord
	calls     []call
	markErr   error
	claimErr  error
	deadAfter int
	claims    int
	onClaim   func(ctx context.Context)
	onMark    func()
}

func (s *fakeStore) Claim(ctx context.Context, owner string, limit int, ttl time.Duration) ([]messaging.OutboxRecord, error) {
	if s.onClaim != nil {
		s.onClaim(ctx)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	if s.claimErr != nil {
		return nil, s.claimErr
	}
	if len(s.batches) == 0 {
		return nil, nil
	}
	b := s.batches[0]
	s.batches = s.batches[1:]
	return b, nil
}

func (s *fakeStore) add(c call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
}

func (s *fakeStore) MarkPublished(ctx context.Context, owner string, id int64) error {
	s.add(call{op: "published", id: id})
	if s.onMark != nil {
		s.onMark()
	}
	return s.markErr
}

func (s *fakeStore) claimCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claims
}

func (s *fakeStore) RecordFailure(ctx context.Context, owner string, id int64, delay time.Duration, maxAttempts int, reason string) (messaging.FailureOutcome, error) {
	s.add(call{op: "failure", id: id, delay: delay})
	if s.deadAfter > 0 {
		return messaging.FailureOutcome{Attempts: s.deadAfter, Dead: true}, nil
	}
	return messaging.FailureOutcome{Attempts: 1}, nil
}

func (s *fakeStore) MarkDead(ctx context.Context, owner string, id int64, reason string) error {
	s.add(call{op: "dead", id: id})
	return nil
}

func (s *fakeStore) Release(ctx context.Context, owner string, ids []int64) (int, error) {
	for _, id := range ids {
		s.add(call{op: "release", id: id})
	}
	return len(ids), nil
}

type fakePub struct {
	fail      map[string]bool
	errFor    map[string]error
	duplicate bool
	published []string
	onPublish func()
}

func (p *fakePub) Publish(ctx context.Context, subject, msgID string, payload []byte) (messaging.PublishAck, error) {
	if p.onPublish != nil {
		p.onPublish()
	}
	if err := p.errFor[msgID]; err != nil {
		return messaging.PublishAck{}, err
	}
	if p.fail[msgID] {
		return messaging.PublishAck{}, errors.New("nats: timeout")
	}
	p.published = append(p.published, msgID)
	return messaging.PublishAck{Stream: "IMAGEGRAPH_JOBS", Sequence: uint64(len(p.published)), Duplicate: p.duplicate}, nil
}

var uuids = []string{
	"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002",
	"00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000004",
}

const (
	testJob   = "10000000-0000-4000-8000-000000000000"
	testStep  = "20000000-0000-4000-8000-000000000000"
	testAsset = "30000000-0000-4000-8000-000000000000"
)

func record(t *testing.T, id int64, msgID string) messaging.OutboxRecord {
	t.Helper()
	env, err := messaging.NewDispatch(jobs.Dispatch{MessageID: msgID, JobID: testJob, StepID: testStep, StepName: "embedding",
		AssetID: testAsset, AssetRevision: 1, ProfileID: "mock-embedding-v1", DispatchGeneration: id}, "")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := env.Marshal()
	return messaging.OutboxRecord{ID: id, MessageID: msgID, Subject: env.Subject(), SchemaVersion: 1, Payload: b,
		JobID: testJob, StepID: testStep, Attempts: 2}
}

func newRelay(t *testing.T, s Store, p Publisher) *Relay {
	t.Helper()
	r, err := New(s, p, Options{Owner: "test", BatchSize: 4, PollInterval: time.Millisecond, ClaimTTL: time.Minute,
		PublishTimeout: time.Second, MaxAttempts: 5, Backoff: Backoff{Base: time.Second, Max: time.Minute},
		Rand: func() float64 { return 0 }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRunOncePublishesAndMarks(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1])}}}
	p := &fakePub{duplicate: true}
	r := newRelay(t, s, p)
	res, err := r.RunOnce(context.Background())
	if err != nil || res.Claimed != 2 || res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	want := []call{{op: "published", id: 1}, {op: "published", id: 2}}
	if len(s.calls) != 2 || s.calls[0] != want[0] || s.calls[1] != want[1] {
		t.Fatalf("calls = %+v", s.calls)
	}
	if st := r.Stats(); st.Published != 2 || st.Duplicates != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRunOnceFailureReleasesRest(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1]), record(t, 3, uuids[2])}}}
	p := &fakePub{fail: map[string]bool{uuids[1]: true}}
	r := newRelay(t, s, p)
	res, err := r.RunOnce(context.Background())
	if err != nil || !res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	// Attempt 3 (record has 2 prior attempts): base 1s * 2^2 = 4s, equal
	// jitter with rnd 0 gives 2s.
	want := []call{{op: "published", id: 1}, {op: "failure", id: 2, delay: 2 * time.Second}, {op: "release", id: 3}}
	if len(s.calls) != len(want) {
		t.Fatalf("calls = %+v", s.calls)
	}
	for i := range want {
		if s.calls[i] != want[i] {
			t.Fatalf("calls = %+v, want %+v", s.calls, want)
		}
	}
	if st := r.Stats(); st.Published != 1 || st.Failed != 1 || st.Released != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRunOnceDeadAfterMaxAttempts(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0])}}, deadAfter: 5}
	r := newRelay(t, s, &fakePub{fail: map[string]bool{uuids[0]: true}})
	if _, err := r.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := r.Stats(); st.Dead != 1 || st.Failed != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRunOncePoisonNeverPublished(t *testing.T) {
	bad := record(t, 1, uuids[0])
	bad.Payload = []byte(`{"schema_version":1,"message_id":"x"}`)
	mismatch := record(t, 2, uuids[1])
	mismatch.MessageID = uuids[3] // envelope disagrees with the row
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{bad, mismatch, record(t, 3, uuids[2])}}}
	p := &fakePub{}
	r := newRelay(t, s, p)
	if _, err := r.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(p.published) != 1 || p.published[0] != uuids[2] {
		t.Fatalf("published = %v", p.published)
	}
	if s.calls[0].op != "dead" || s.calls[1].op != "dead" || s.calls[2].op != "published" {
		t.Fatalf("calls = %+v", s.calls)
	}
	if st := r.Stats(); st.Dead != 2 || st.Published != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRunOnceMarkFailureCounted(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0])}}, markErr: jobs.ErrFenced}
	r := newRelay(t, s, &fakePub{})
	if _, err := r.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := r.Stats(); st.MarkFailed != 1 || st.Published != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// Cancellation during a publish: the in-flight row is still finished and
// marked; the rest of the batch is released.
func TestRunOnceShutdownFinishesInFlight(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1])}}}
	p := &fakePub{onPublish: cancel}
	r := newRelay(t, s, p)
	res, err := r.RunOnce(ctx)
	if err != nil || !res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	if len(s.calls) != 2 || s.calls[0] != (call{op: "published", id: 1}) || s.calls[1] != (call{op: "release", id: 2}) {
		t.Fatalf("calls = %+v", s.calls)
	}
}

func TestRunStopsOnCancel(t *testing.T) {
	s := &fakeStore{claimErr: errors.New("db down")}
	r := newRelay(t, s, &fakePub{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestNewValidates(t *testing.T) {
	if _, err := New(nil, &fakePub{}, Options{}); err == nil {
		t.Fatal("nil store accepted")
	}
	if _, err := New(&fakeStore{}, &fakePub{}, Options{Owner: "x"}); err == nil {
		t.Fatal("incomplete options accepted")
	}
}

func TestRunOnceRejectedMessageDeadOthersContinue(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1])}}}
	p := &fakePub{errFor: map[string]error{uuids[0]: fmt.Errorf("too large: %w", messaging.ErrMessageRejected)}}
	r := newRelay(t, s, p)
	res, err := r.RunOnce(context.Background())
	if err != nil || res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	if len(s.calls) != 2 || s.calls[0] != (call{op: "dead", id: 1}) || s.calls[1] != (call{op: "published", id: 2}) {
		t.Fatalf("calls = %+v", s.calls)
	}
	if st := r.Stats(); st.Dead != 1 || st.Failed != 0 || st.Published != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

// A broker configuration/topology error counts no attempt, releases the row
// and the rest of the batch, and stops Run with an error.
func TestBrokerUnusableStopsRelay(t *testing.T) {
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1])}}}
	p := &fakePub{errFor: map[string]error{uuids[0]: fmt.Errorf("no stream: %w", messaging.ErrBrokerUnusable)}}
	r := newRelay(t, s, p)
	err := r.Run(context.Background())
	if !errors.Is(err, messaging.ErrBrokerUnusable) {
		t.Fatalf("Run = %v, want ErrBrokerUnusable", err)
	}
	if len(s.calls) != 2 || s.calls[0] != (call{op: "release", id: 1}) || s.calls[1] != (call{op: "release", id: 2}) {
		t.Fatalf("calls = %+v (no attempt may be recorded)", s.calls)
	}
	if st := r.Stats(); st.Failed != 0 || st.Dead != 0 || st.Released != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestNextWait(t *testing.T) {
	r := newRelay(t, &fakeStore{}, &fakePub{})
	poll := r.opts.PollInterval
	for name, tc := range map[string]struct {
		res  Result
		err  error
		want time.Duration
	}{
		"full batch":      {Result{Claimed: 4}, nil, 0},
		"partial batch":   {Result{Claimed: 3}, nil, poll},
		"interrupted":     {Result{Claimed: 4, Interrupted: true}, nil, poll},
		"store failed":    {Result{Claimed: 4, StoreFailed: true}, nil, poll},
		"claim error":     {Result{StoreFailed: true}, errors.New("db down"), poll},
		"error with full": {Result{Claimed: 4}, errors.New("x"), poll},
	} {
		if got := r.nextWait(tc.res, tc.err); got != tc.want {
			t.Errorf("%s: nextWait = %s, want %s", name, got, tc.want)
		}
	}
}

// A full batch whose database marks fail must not be followed by an
// immediate re-claim: with a one-hour poll interval exactly one claim
// happens before shutdown, however the goroutines are scheduled.
func TestNoHotLoopAfterStoreFailure(t *testing.T) {
	full := []messaging.OutboxRecord{record(t, 1, uuids[0]), record(t, 2, uuids[1]), record(t, 3, uuids[2]), record(t, 4, uuids[3])}
	marked := make(chan struct{})
	var once sync.Once
	s := &fakeStore{batches: [][]messaging.OutboxRecord{full, full, full}, markErr: errors.New("db down"),
		onMark: func() { once.Do(func() { close(marked) }) }}
	r := newRelay(t, s, &fakePub{})
	r.opts.PollInterval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	<-marked
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.claimCount(); n != 1 {
		t.Fatalf("claims = %d, want 1 (no immediate re-loop after a store failure)", n)
	}
	// The failed mark interrupts the batch: remaining rows are released.
	if st := r.Stats(); st.MarkFailed != 1 || st.Released != 3 {
		t.Fatalf("stats = %+v", st)
	}
}

// Shutdown during Claim: the claim still completes (detached context) and
// every claimed row is released, none published.
func TestClaimDuringShutdownReleased(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0]), record(t, 2, uuids[1])}}}
	s.onClaim = func(cctx context.Context) {
		cancel()
		if cctx.Err() != nil {
			t.Error("claim context must not be canceled by shutdown")
		}
	}
	p := &fakePub{}
	r := newRelay(t, s, p)
	res, err := r.RunOnce(ctx)
	if err != nil || !res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	if len(p.published) != 0 || len(s.calls) != 2 || s.calls[0].op != "release" || s.calls[1].op != "release" {
		t.Fatalf("published=%v calls=%+v", p.published, s.calls)
	}
}

// The loop records progress after every iteration, failed ones included.
func TestLastProgressAdvancesWhileStoreFails(t *testing.T) {
	r := newRelay(t, &fakeStore{claimErr: errors.New("db down")}, &fakePub{})
	start := r.LastProgress()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for !r.LastProgress().After(start) {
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
