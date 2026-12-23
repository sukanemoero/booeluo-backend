package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const (
	adminToken   = "admin-token-0123456789abcdefghijklmnopqrstuv"
	clientToken  = "client-token-0123456789abcdefghijklmnopqrstu"
	client2Token = "client2-token-0123456789abcdefghijklmnopqrst"
	fixtureKey   = "images/gradient-4x4.ppm"
	assetID      = "11111111-1111-4111-8111-111111111111"
)

// fakeStore is an in-memory JobStore/AssetStore/ResultStore/StatusStore
// with PostgreSQL-like idempotency semantics and injectable failures.
type fakeStore struct {
	mu      sync.Mutex
	n       int
	base    time.Time
	jobs    map[string]jobs.Job
	steps   map[string][]jobs.Step
	events  map[string][]jobs.Event
	keys    map[string]string
	assets  map[string]jobs.Asset // by id
	owners  map[string]string     // staged asset id -> uploading principal
	results map[string]jobs.EmbeddingRecord

	createErr error
	stagedErr error
	usageErr  error
	findErr   error
	getHook   func(ctx context.Context, id string) error
	eventsErr error
	retryFn   func(id string) (jobs.Job, error)
	statsErr  error
	readyErr  error
	// readyFailing names the failing check when readyErr is set.
	readyFailing string
	workers      []jobs.WorkerLease
	overview     heartbeat.Overview
	hbWorkers    []heartbeat.Worker
	hbErr        error
	overviewLim  int
	listCalls    []jobs.JobListQuery
	eventCalls   int
}

func newFakeStore() *fakeStore {
	f := &fakeStore{
		base: time.Date(2026, 12, 6, 10, 0, 0, 0, time.FixedZone("x", 3600)),
		jobs: map[string]jobs.Job{}, steps: map[string][]jobs.Step{}, events: map[string][]jobs.Event{},
		keys: map[string]string{}, assets: map[string]jobs.Asset{}, results: map[string]jobs.EmbeddingRecord{},
		owners: map[string]string{},
	}
	f.assets[assetID] = jobs.Asset{ID: assetID, Lifecycle: jobs.AssetActive, Generation: 1, Revision: 1,
		RevisionLifecycle: jobs.RevisionActive, Content: jobs.AssetContent{SourceType: jobs.SourceFixture, StorageRef: fixtureKey}}
	return f
}

func (f *fakeStore) newID() string {
	f.n++
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", f.n)
}

func (f *fakeStore) Create(_ context.Context, nj jobs.NewJob) (jobs.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := nj.Validate(); err != nil {
		return jobs.Job{}, false, err
	}
	if f.createErr != nil {
		return jobs.Job{}, false, f.createErr
	}
	k := nj.Principal + "|" + nj.Scope + "|" + nj.IdempotencyKey
	if id, ok := f.keys[k]; ok {
		j := f.jobs[id]
		if j.RequestHash != nj.RequestHash {
			return jobs.Job{}, false, fmt.Errorf("%w: different request", jobs.ErrConflict)
		}
		return j, false, nil
	}
	a, ok := f.assets[nj.AssetID]
	// Asset access as in PostgreSQL: fixtures for everyone, staged inputs
	// for their uploader or AnyStagedOwner; checked before the lifecycle.
	if ok && a.Content.SourceType != jobs.SourceFixture && !nj.AnyStagedOwner && f.owners[nj.AssetID] != nj.Principal {
		ok = false
	}
	if !ok || a.Revision != nj.AssetRevision {
		return jobs.Job{}, false, fmt.Errorf("%w: asset revision", jobs.ErrNotFound)
	}
	if !jobs.PlanAcceptsSource(nj.PlanVersion, a.Content.SourceType) {
		return jobs.Job{}, false, fmt.Errorf("%w: %w: plan/source", jobs.ErrInvalidArgument, jobs.ErrPlanSourceMismatch)
	}
	if a.Lifecycle != jobs.AssetActive || a.RevisionLifecycle != jobs.RevisionActive {
		return jobs.Job{}, false, fmt.Errorf("%w: inactive", jobs.ErrInputInvalidated)
	}
	id := f.newID()
	created := f.base.Add(time.Duration(f.n) * time.Second)
	j := jobs.Job{ID: id, Principal: nj.Principal, Scope: nj.Scope, IdempotencyKey: nj.IdempotencyKey,
		RequestHash: nj.RequestHash, AssetID: nj.AssetID, AssetRevision: nj.AssetRevision, AssetGeneration: 1,
		PlanVersion: nj.PlanVersion, Plan: nj.Plan, State: jobs.StatePending, TraceID: nj.TraceID,
		LastEventSeq: 1, CreatedAt: created, UpdatedAt: created}
	f.jobs[id] = j
	f.keys[k] = id
	for _, s := range nj.Steps {
		f.steps[id] = append(f.steps[id], jobs.Step{ID: f.newID(), JobID: id, Name: s.Name, ProfileID: s.ProfileID,
			State: jobs.StatePending, MaxAttempts: s.MaxAttempts, CreatedAt: created, UpdatedAt: created})
	}
	f.events[id] = []jobs.Event{{JobID: id, Seq: 1, Type: "job.accepted", Payload: json.RawMessage(`{"plan_version":"p0-embedding-v1"}`), CreatedAt: created}}
	return j, true, nil
}

func (f *fakeStore) FindByKey(_ context.Context, principal, scope, key string) (jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.findErr != nil {
		return jobs.Job{}, f.findErr
	}
	id, ok := f.keys[principal+"|"+scope+"|"+key]
	if !ok {
		return jobs.Job{}, jobs.ErrNotFound
	}
	return f.jobs[id], nil
}

func (f *fakeStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	if f.getHook != nil {
		if err := f.getHook(ctx, id); err != nil {
			return jobs.Job{}, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return jobs.Job{}, fmt.Errorf("%w: job", jobs.ErrNotFound)
	}
	return j, nil
}

func (f *fakeStore) Steps(_ context.Context, id string) ([]jobs.Step, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]jobs.Step(nil), f.steps[id]...), nil
}

func (f *fakeStore) List(_ context.Context, q jobs.JobListQuery) ([]jobs.Job, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls = append(f.listCalls, q)
	var all []jobs.Job
	for _, j := range f.jobs {
		if q.Principal != "" && j.Principal != q.Principal || q.State != "" && j.State != q.State {
			continue
		}
		if q.AssetID != "" && j.AssetID != q.AssetID || q.Revision != 0 && j.AssetRevision != q.Revision {
			continue
		}
		if q.After != nil && !(j.CreatedAt.Before(q.After.CreatedAt) || j.CreatedAt.Equal(q.After.CreatedAt) && j.ID < q.After.ID) {
			continue
		}
		all = append(all, j)
	}
	sort.Slice(all, func(a, b int) bool {
		if !all[a].CreatedAt.Equal(all[b].CreatedAt) {
			return all[a].CreatedAt.After(all[b].CreatedAt)
		}
		return all[a].ID > all[b].ID
	})
	if len(all) > q.Limit {
		all = all[:q.Limit]
	}
	return all, nil
}

func (f *fakeStore) Retry(_ context.Context, id string) (jobs.Job, error) {
	if f.retryFn != nil {
		return f.retryFn(id)
	}
	return jobs.Job{}, fmt.Errorf("%w: not failed", jobs.ErrInvalidTransition)
}

func (f *fakeStore) RequestCancel(_ context.Context, id string) (jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return jobs.Job{}, jobs.ErrNotFound
	}
	if j.State.Terminal() {
		return j, nil
	}
	now := f.base
	j.CancelRequestedAt = &now
	j.State = jobs.StateCanceled
	f.jobs[id] = j
	return j, nil
}

func (f *fakeStore) ListEvents(_ context.Context, id string, after int64, limit int) ([]jobs.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.eventCalls++
	if f.eventsErr != nil {
		return nil, f.eventsErr
	}
	var out []jobs.Event
	for _, e := range f.events[id] {
		if e.Seq > after && len(out) < limit {
			out = append(out, e)
		}
	}
	return out, nil
}

// appendEvent commits an event (and the job's cursor) like appendEvent in
// the PostgreSQL adapter.
func (f *fakeStore) appendEvent(id, typ string, state jobs.State) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j := f.jobs[id]
	j.LastEventSeq++
	if state != "" {
		j.State = state
	}
	f.jobs[id] = j
	f.events[id] = append(f.events[id], jobs.Event{JobID: id, Seq: j.LastEventSeq, Type: typ,
		Payload: json.RawMessage(`{}`), CreatedAt: f.base})
}

func (f *fakeStore) setEventsErr(err error) {
	f.mu.Lock()
	f.eventsErr = err
	f.mu.Unlock()
}

func (f *fakeStore) setJob(id string, mut func(*jobs.Job)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j := f.jobs[id]
	mut(&j)
	f.jobs[id] = j
}

func (f *fakeStore) GetBySourceKey(_ context.Context, st jobs.SourceType, key string) (jobs.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, a := range f.assets {
		if a.Content.SourceType == st && a.Content.StorageRef == key {
			return a, nil
		}
	}
	return jobs.Asset{}, jobs.ErrNotFound
}

func (f *fakeStore) EffectiveEmbedding(_ context.Context, assetID string, rev int, profile string) (jobs.EmbeddingRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.results[fmt.Sprintf("%s/%d/%s", assetID, rev, profile)]
	if !ok {
		return jobs.EmbeddingRecord{}, jobs.ErrNotFound
	}
	return e, nil
}

func (f *fakeStore) ActiveWorkers(context.Context, int) ([]jobs.WorkerLease, error) {
	return f.workers, nil
}

func (f *fakeStore) Overview(_ context.Context, limit int) (heartbeat.Overview, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.overviewLim = limit
	if f.hbErr != nil {
		return heartbeat.Overview{}, f.hbErr
	}
	ov := f.overview
	ov.Roles = append([]heartbeat.RoleSummary(nil), ov.Roles...)
	listed := map[string]int{}
	ov.Instances = nil
	for _, in := range f.overview.Instances {
		if listed[in.Role] == limit {
			for i := range ov.Roles {
				if ov.Roles[i].Role == in.Role {
					ov.Roles[i].Truncated, ov.Truncated = true, true
				}
			}
			continue
		}
		listed[in.Role]++
		ov.Instances = append(ov.Instances, in)
	}
	return ov, nil
}

func (f *fakeStore) Workers(_ context.Context, limit int) ([]heartbeat.Worker, []jobs.WorkerLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hbErr != nil {
		return nil, nil, f.hbErr
	}
	return f.hbWorkers, f.workers, nil
}

func (f *fakeStore) Stats(context.Context) (jobs.Stats, error) {
	if f.statsErr != nil {
		return jobs.Stats{}, f.statsErr
	}
	return jobs.Stats{Jobs: map[jobs.State]int64{jobs.StatePending: 2, jobs.StateSucceeded: 1},
		Steps: map[jobs.State]int64{jobs.StateQueued: 1}, OutboxPending: 3, OldestOutboxPendingAge: 1500 * time.Millisecond,
		ActiveLeaseOwners: 1}, nil
}

// Report fails the check named readyFailing (default postgres) when
// readyErr is set.
func (f *fakeStore) Report(context.Context) health.Report {
	if f.readyErr == nil {
		return health.Report{Status: health.StatusOK, Checks: []health.CheckReport{{Name: "postgres", Required: true, Result: health.OK()}}}
	}
	name := f.readyFailing
	if name == "" {
		name = "postgres"
	}
	return health.Report{Status: health.StatusFailing, Checks: []health.CheckReport{{Name: name, Required: true,
		Result: health.Failing(health.CodeDatabaseUnavailable, f.readyErr)}}}
}

// fakeClock is a manually advanced clock.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// fakeTicker is stepped by the test.
type fakeTicker struct{ c chan time.Time }

func (t *fakeTicker) C() <-chan time.Time { return t.c }
func (t *fakeTicker) Stop()               {}

// tick delivers one tick (blocks until the stream loop takes it).
func (t *fakeTicker) tick(tb testing.TB) {
	tb.Helper()
	select {
	case t.c <- time.Time{}:
	case <-time.After(10 * time.Second):
		tb.Fatal("stream loop did not take the tick")
	}
}

type harness struct {
	t       *testing.T
	store   *fakeStore
	srv     *Server
	clock   *fakeClock
	tickers chan *fakeTicker
}

func testOptions() Options {
	return Options{
		Principals: []PrincipalConfig{
			{Name: "admin", Admin: true, Token: adminToken},
			{Name: "client", Token: clientToken},
			{Name: "client2", Token: client2Token},
		},
		MaxBodyBytes: 1024, RequestTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
		DefaultPageSize: 2, MaxPageSize: 3,
		SSE: SSEOptions{PollInterval: time.Second, KeepaliveInterval: 15 * time.Second, MaxDuration: time.Hour,
			MaxConnections: 4, BatchSize: 2},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func newHarness(t *testing.T, mut func(*Options)) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		tickers: make(chan *fakeTicker, 256)}
	opts := testOptions()
	opts.Now = h.clock.Now
	opts.NewTicker = func(time.Duration) Ticker {
		ft := &fakeTicker{c: make(chan time.Time)}
		h.tickers <- ft
		return ft
	}
	if mut != nil {
		mut(&opts)
	}
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store, Heartbeats: h.store}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h
}

// do runs one request through the handler.
func (h *harness) do(method, target, token string, body string, hdr map[string]string) *httptest.ResponseRecorder {
	h.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(rec, req)
	return rec
}

// create submits a job by asset ID and returns its ID.
func (h *harness) create(token, key string) string {
	h.t.Helper()
	rec := h.do("POST", "/v1/jobs", token, `{"asset_id":"`+assetID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": key})
	if rec.Code != http.StatusAccepted {
		h.t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	var s jobSummary
	decode(h.t, rec, &s)
	return s.ID
}

func decode(t *testing.T, rec *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body, err)
	}
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var b errorBody
	decode(t, rec, &b)
	if b.Error.RequestID == "" || b.Error.RequestID != rec.Header().Get("X-Request-Id") {
		t.Errorf("error request_id %q, header %q", b.Error.RequestID, rec.Header().Get("X-Request-Id"))
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("error Content-Type = %q", ct)
	}
	return b.Error.Code
}
