package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

type fakeSession struct {
	*fakePub
	mu        sync.Mutex
	connected atomic.Bool
	done      chan struct{}
	once      sync.Once
}

func newSession() *fakeSession {
	s := &fakeSession{fakePub: &fakePub{}, done: make(chan struct{})}
	s.connected.Store(true)
	return s
}

func (s *fakeSession) Publish(ctx context.Context, subject, msgID string, payload []byte) (messaging.PublishAck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fakePub.Publish(ctx, subject, msgID, payload)
}
func (s *fakeSession) Connected() bool       { return s.connected.Load() }
func (s *fakeSession) Done() <-chan struct{} { return s.done }
func (s *fakeSession) Close()                { s.once.Do(func() { close(s.done) }) }
func (s *fakeSession) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.published)
}

func supOpts() SupervisorOptions {
	return SupervisorOptions{
		Relay: Options{Owner: "test", BatchSize: 4, PollInterval: time.Millisecond, ClaimTTL: time.Minute,
			PublishTimeout: time.Second, MaxAttempts: 5, Backoff: Backoff{Base: time.Second, Max: time.Minute},
			Rand: func() float64 { return 0 }},
		RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// One backend down must not block another; its rows are never claimed
// while down (no attempts burnt) and publishing resumes on recovery.
func TestSupervisorIsolatesBackends(t *testing.T) {
	storeA := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0])}, {record(t, 2, uuids[1])}}}
	storeB := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 3, uuids[2])}}}
	sessA := newSession()
	var changesMu sync.Mutex
	var changes []string
	opts := supOpts()
	opts.OnChange = func(name string, up bool) {
		changesMu.Lock()
		defer changesMu.Unlock()
		changes = append(changes, name+":"+map[bool]string{true: "up", false: "down"}[up])
	}
	var bUp atomic.Bool
	var sessB atomic.Pointer[fakeSession]
	var bOpens atomic.Int32
	sup, err := NewSupervisor([]Backend{
		{Name: "default", Store: storeA, Open: func(context.Context) (Session, error) { return sessA, nil }},
		{Name: "ai", Store: storeB, Open: func(context.Context) (Session, error) {
			bOpens.Add(1)
			if !bUp.Load() {
				return nil, errors.New("connection refused")
			}
			s := newSession()
			sessB.Store(s)
			return s, nil
		}},
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	eventually(t, "default publishes while ai is down", func() bool { return sessA.count() == 2 })
	eventually(t, "ai reopen attempts", func() bool { return bOpens.Load() >= 3 })
	if storeB.claimCount() != 0 {
		t.Fatal("rows of the down backend were claimed")
	}
	st := sup.Status()
	if st[0].Name != "default" || !st[0].Up || st[1].Up || st[1].LastError == "" {
		t.Fatalf("status = %+v", st)
	}
	// Recovery.
	bUp.Store(true)
	eventually(t, "ai publishes after recovery", func() bool { s := sessB.Load(); return s != nil && s.count() == 1 })
	if sessA.count() != 2 {
		t.Fatal("row re-targeted to another backend")
	}
	// A disconnected session claims nothing; a lost one is reopened.
	s := sessB.Load()
	s.connected.Store(false)
	before := storeB.claimCount()
	time.Sleep(20 * time.Millisecond)
	if storeB.claimCount() != before {
		t.Fatal("claimed while disconnected")
	}
	s.Close()
	eventually(t, "reopen after loss", func() bool { return sessB.Load() != s })
	if prog := sup.LastProgress(); time.Since(prog) > 5*time.Second {
		t.Fatalf("progress stale: %v", prog)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	changesMu.Lock()
	defer changesMu.Unlock()
	var ai []string
	for _, c := range changes {
		if strings.HasPrefix(c, "ai:") {
			ai = append(ai, c)
		}
	}
	// One report per transition: down, up, down (lost), then up again.
	if len(ai) < 3 || ai[0] != "ai:down" || ai[1] != "ai:up" || ai[2] != "ai:down" {
		t.Fatalf("ai changes = %v", ai)
	}
}

// A broken topology (broker unusable) stops only that backend's relay.
func TestSupervisorBrokerUnusableIsPerBackend(t *testing.T) {
	storeA := &fakeStore{batches: [][]messaging.OutboxRecord{{record(t, 1, uuids[0])}}}
	storeB := &fakeStore{}
	for range 50 {
		storeB.batches = append(storeB.batches, []messaging.OutboxRecord{record(t, 2, uuids[1])})
	}
	sessA := newSession()
	var opensB atomic.Int32
	sup, err := NewSupervisor([]Backend{
		{Name: "default", Store: storeA, Open: func(context.Context) (Session, error) { return sessA, nil }},
		{Name: "ai", Store: storeB, Open: func(context.Context) (Session, error) {
			opensB.Add(1)
			s := newSession()
			s.errFor = map[string]error{uuids[1]: messaging.ErrBrokerUnusable}
			return s, nil
		}},
	}, supOpts())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = sup.Run(ctx) }()
	eventually(t, "default publishes", func() bool { return sessA.count() == 1 })
	eventually(t, "ai reopened after unusable", func() bool { return opensB.Load() >= 2 })
}

func TestNewSupervisorValidates(t *testing.T) {
	open := func(context.Context) (Session, error) { return nil, errors.New("x") }
	for _, bs := range [][]Backend{
		nil,
		{{Name: "Bad", Store: &fakeStore{}, Open: open}},
		{{Name: "a", Store: &fakeStore{}, Open: open}, {Name: "a", Store: &fakeStore{}, Open: open}},
		{{Name: "a", Open: open}},
	} {
		if _, err := NewSupervisor(bs, supOpts()); err == nil {
			t.Errorf("accepted %+v", bs)
		}
	}
}
