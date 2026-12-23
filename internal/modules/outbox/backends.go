package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Multi-backend publishing (S2 runtime).
//
// The Supervisor runs one bounded publisher per messaging backend, each
// with its own connection (Session), its own route-scoped Store (rows
// bound to that backend and route revision only) and its own Relay. A
// backend that is down, refuses authentication or has a broken topology
// keeps its rows pending in PostgreSQL; the other backends keep publishing
// (no head-of-line blocking, no shared loop waiting on a dead connection)
// and nothing is ever re-targeted to another backend. A failed backend is
// re-opened with capped exponential backoff with jitter; while its session
// is disconnected, its relay claims nothing, so an outage does not burn the
// rows' publish attempts.

// Session is one open connection to a backend.
type Session interface {
	Publisher
	// Connected reports whether the connection is currently usable.
	Connected() bool
	// Done is closed when the connection is permanently lost.
	Done() <-chan struct{}
	Close()
}

// Backend describes one backend the supervisor publishes to.
type Backend struct {
	// Name is the backend name (messaging.Route.Backend).
	Name string
	// Store is the route-scoped store (postgres.OutboxStore.ForRoute).
	Store Store
	// Open connects and verifies the backend's topology, bounded by ctx.
	Open func(ctx context.Context) (Session, error)
}

// SupervisorOptions configures a Supervisor.
type SupervisorOptions struct {
	// Relay is the per-backend relay configuration; Relay.Owner is
	// suffixed with "/<backend>".
	Relay Options
	// OpenTimeout bounds one Open call. Default 30s.
	OpenTimeout time.Duration
	// RetryMin and RetryMax bound the reopen backoff. Defaults 1s, 30s.
	RetryMin, RetryMax time.Duration
	Logger             *slog.Logger
	// OnChange, when set, is called (synchronously, from the backend's
	// loop) whenever a backend becomes available or unavailable, e.g. to
	// append a committed backend status event.
	OnChange func(name string, up bool)
}

// BackendStatus is the observable state of one backend.
type BackendStatus struct {
	Name string
	Up   bool
	// LastError is the safe text of the last open/publish loop failure.
	LastError string
	// Since is when Up last changed.
	Since time.Time
	Stats Stats
}

type backendRun struct {
	spec     Backend
	mu       sync.Mutex
	up       bool
	reported bool // a first state was reported (OnChange)
	lastErr  string
	since    time.Time
	relay    *Relay
	stats    Stats // accumulated stats of finished relays
	progress atomic.Int64
}

// Supervisor publishes to several backends independently.
type Supervisor struct {
	runs []*backendRun
	opts SupervisorOptions
	log  *slog.Logger
}

// NewSupervisor validates the backends (unique names, store and opener
// required) and returns a Supervisor.
func NewSupervisor(backends []Backend, opts SupervisorOptions) (*Supervisor, error) {
	if len(backends) == 0 {
		return nil, errors.New("outbox: at least one backend is required")
	}
	if opts.OpenTimeout <= 0 {
		opts.OpenTimeout = 30 * time.Second
	}
	if opts.RetryMin <= 0 {
		opts.RetryMin = time.Second
	}
	if opts.RetryMax < opts.RetryMin {
		opts.RetryMax = max(30*time.Second, opts.RetryMin)
	}
	if opts.Relay.Rand == nil {
		opts.Relay.Rand = rand.Float64
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	s := &Supervisor{opts: opts, log: log}
	seen := map[string]bool{}
	for _, b := range backends {
		if !messaging.ValidBackendName(b.Name) || seen[b.Name] || b.Store == nil || b.Open == nil {
			return nil, fmt.Errorf("outbox: backend %q needs a unique valid name, a store and an opener", b.Name)
		}
		seen[b.Name] = true
		// Validate the relay options once per backend (fail at startup).
		o := opts.Relay
		o.Owner += "/" + b.Name
		if _, err := New(b.Store, nopPublisher{}, o); err != nil {
			return nil, err
		}
		r := &backendRun{spec: b, since: time.Now()}
		r.progress.Store(time.Now().UnixNano())
		s.runs = append(s.runs, r)
	}
	return s, nil
}

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, string, string, []byte) (messaging.PublishAck, error) {
	return messaging.PublishAck{}, errors.New("not connected")
}

// Run publishes to every backend until ctx is canceled and returns nil.
func (s *Supervisor) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, r := range s.runs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runBackend(ctx, r)
		}()
	}
	wg.Wait()
	return nil
}

func (s *Supervisor) runBackend(ctx context.Context, r *backendRun) {
	log := s.log.With("backend", r.spec.Name)
	failures := 0
	for ctx.Err() == nil {
		r.progress.Store(time.Now().UnixNano())
		octx, cancel := context.WithTimeout(ctx, s.opts.OpenTimeout)
		sess, err := r.spec.Open(octx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			s.setDown(r, "open: "+err.Error())
			log.Warn("messaging backend unavailable; its rows stay pending", "error", err, "failures", failures)
			s.wait(ctx, r, failures)
			continue
		}
		o := s.opts.Relay
		o.Owner += "/" + r.spec.Name
		o.Logger = log
		relay, err := New(gatedStore{Store: r.spec.Store, sess: sess}, sess, o)
		if err != nil { // validated in NewSupervisor
			sess.Close()
			s.setDown(r, err.Error())
			return
		}
		r.mu.Lock()
		r.relay = relay
		r.mu.Unlock()
		s.setUp(r)
		failures = 0
		log.Info("messaging backend connected; publishing its outbox rows")
		rctx, rcancel := context.WithCancel(ctx)
		lost := make(chan struct{})
		go func() {
			select {
			case <-sess.Done():
				close(lost)
				rcancel()
			case <-rctx.Done():
			}
		}()
		go func() { // progress while the relay runs
			t := time.NewTicker(time.Second)
			defer t.Stop()
			for {
				select {
				case <-rctx.Done():
					return
				case <-t.C:
					if p := relay.LastProgress(); p.UnixNano() > r.progress.Load() {
						r.progress.Store(p.UnixNano())
					}
				}
			}
		}()
		rerr := relay.Run(rctx)
		rcancel()
		sess.Close()
		r.mu.Lock()
		r.stats = addStats(r.stats, relay.Stats())
		r.relay = nil
		r.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		failures++
		reason := "connection lost"
		select {
		case <-lost:
		default:
			if rerr != nil {
				reason = rerr.Error()
			}
		}
		s.setDown(r, reason)
		log.Warn("messaging backend stopped; reopening", "reason", reason)
		s.wait(ctx, r, failures)
	}
}

// wait sleeps the reopen backoff (capped exponential, equal jitter),
// keeping the progress clock moving.
func (s *Supervisor) wait(ctx context.Context, r *backendRun, failures int) {
	d := Backoff{Base: s.opts.RetryMin, Max: s.opts.RetryMax}.Delay(failures, s.opts.Relay.Rand)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
	r.progress.Store(time.Now().UnixNano())
}

func (s *Supervisor) setUp(r *backendRun) {
	r.mu.Lock()
	changed := !r.up
	if changed {
		r.since = time.Now()
	}
	r.up, r.lastErr, r.reported = true, "", true
	r.mu.Unlock()
	if changed && s.opts.OnChange != nil {
		s.opts.OnChange(r.spec.Name, true)
	}
}

func (s *Supervisor) setDown(r *backendRun, reason string) {
	r.mu.Lock()
	changed := r.up || !r.reported
	if r.up {
		r.since = time.Now()
	}
	r.up, r.lastErr, r.reported = false, reason, true
	r.mu.Unlock()
	if changed && s.opts.OnChange != nil {
		s.opts.OnChange(r.spec.Name, false)
	}
}

// Status returns the state of every backend in configuration order.
func (s *Supervisor) Status() []BackendStatus {
	out := make([]BackendStatus, 0, len(s.runs))
	for _, r := range s.runs {
		r.mu.Lock()
		st := BackendStatus{Name: r.spec.Name, Up: r.up, LastError: r.lastErr, Since: r.since, Stats: r.stats}
		if r.relay != nil {
			st.Stats = addStats(st.Stats, r.relay.Stats())
		}
		r.mu.Unlock()
		out = append(out, st)
	}
	return out
}

// Backends returns the backend names.
func (s *Supervisor) Backends() []string {
	out := make([]string, 0, len(s.runs))
	for _, r := range s.runs {
		out = append(out, r.spec.Name)
	}
	return out
}

// LastProgress is the oldest progress time over all backends: every
// backend loop (publishing or waiting to reopen) advances its clock, so a
// stale value means a wedged loop, not an unavailable backend.
func (s *Supervisor) LastProgress() time.Time {
	var oldest int64
	for _, r := range s.runs {
		if p := r.progress.Load(); oldest == 0 || p < oldest {
			oldest = p
		}
	}
	return time.Unix(0, oldest)
}

func addStats(a, b Stats) Stats {
	return Stats{Published: a.Published + b.Published, Duplicates: a.Duplicates + b.Duplicates, Failed: a.Failed + b.Failed,
		Dead: a.Dead + b.Dead, MarkFailed: a.MarkFailed + b.MarkFailed, Released: a.Released + b.Released}
}

// gatedStore claims nothing while the session is disconnected, so rows of
// a backend that is reconnecting are not attempted (and their publish
// attempts not consumed) until it is back.
type gatedStore struct {
	Store
	sess Session
}

func (g gatedStore) Claim(ctx context.Context, owner string, limit int, ttl time.Duration) ([]messaging.OutboxRecord, error) {
	if !g.sess.Connected() {
		return nil, nil
	}
	return g.Store.Claim(ctx, owner, limit, ttl)
}
