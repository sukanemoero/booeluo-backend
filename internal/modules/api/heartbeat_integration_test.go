package api_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	rtheartbeat "github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
)

// roleSim runs a real heartbeat writer for one simulated role process
// against the real store, with a switchable readiness check.
type roleSim struct {
	id     string
	mu     sync.Mutex
	result health.Result
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *roleSim) set(res health.Result) { r.mu.Lock(); r.result = res; r.mu.Unlock() }

func startRole(t *testing.T, store *postgres.HeartbeatStore, role, label string) *roleSim {
	t.Helper()
	id, err := heartbeat.NewInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	r := &roleSim{id: id, result: health.OK(), done: make(chan struct{})}
	agg := health.MustAggregator(health.AggregatorOptions{Logger: quietLog(), CacheTTL: -1},
		health.Registration{Required: true, Checker: health.CheckFunc("postgres", func(context.Context) health.Result {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.result
		})},
		health.Registration{Required: true, Checker: health.CheckFunc("nats", func(context.Context) health.Result {
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.result.Status != health.StatusOK {
				return health.Failing("nats_disconnected", r.result.Err)
			}
			return health.OK()
		})})
	w, err := rtheartbeat.New(rtheartbeat.Options{InstanceID: id, Role: role, Label: label, Interval: time.Second,
		StaleAfter: 2 * time.Second, Ready: agg, Store: store, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	go func() { _ = w.Run(ctx); close(r.done) }()
	t.Cleanup(r.stop)
	return r
}

// stop shuts the simulated role down gracefully (marks it stopped).
func (r *roleSim) stop() {
	r.cancel()
	<-r.done
}

type systemHealth struct {
	Status string `json:"status"`
	Roles  []struct {
		Role      string `json:"role"`
		Status    string `json:"status"`
		Ready     int    `json:"ready_instances"`
		NotReady  int    `json:"not_ready_instances"`
		Stale     int    `json:"stale_instances"`
		Stopped   int    `json:"stopped_instances"`
		Instances []struct {
			InstanceID string `json:"instance_id"`
			Label      string `json:"label"`
			Status     string `json:"status"`
			Stale      bool   `json:"stale"`
			Checks     []struct {
				Name   string `json:"name"`
				Status string `json:"status"`
				Code   string `json:"code"`
			} `json:"checks"`
		} `json:"instances"`
	} `json:"roles"`
	API struct {
		Status string `json:"status"`
	} `json:"api"`
}

func (e *env) systemHealth() systemHealth {
	e.t.Helper()
	r := e.do("GET", "/v1/system/health", itAdmin, "", nil)
	var b systemHealth
	if r.code != 200 || json.Unmarshal(r.body, &b) != nil {
		e.t.Fatalf("system health = %d %s", r.code, r.body)
	}
	return b
}

func (e *env) waitSystem(what string, cond func(systemHealth) bool) systemHealth {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		b := e.systemHealth()
		if cond(b) {
			return b
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%s: %+v", what, b)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// GET /v1/system/health with every heartbeat role (real writers, real store):
// all ready; a dependency failure shows the failing check of that
// instance; a process that stops writing turns stale; a graceful shutdown
// is stopped. Admin only.
func TestIntegrationSystemHealth(t *testing.T) {
	e := newEnv(t)
	if r := e.do("GET", "/v1/system/health", itClient, "", nil); r.code != 403 {
		t.Fatalf("client = %d", r.code)
	}
	if r := e.do("GET", "/v1/system/health", "", "", nil); r.code != 401 {
		t.Fatalf("anonymous = %d", r.code)
	}
	if b := e.systemHealth(); b.Status != "failing" || len(b.Roles) != len(heartbeat.Roles) || b.API.Status != "ready" {
		t.Fatalf("empty = %+v", b)
	}
	store := postgres.NewHeartbeatStore(e.pool)
	sims := map[string]*roleSim{}
	for _, role := range heartbeat.Roles {
		sims[role] = startRole(t, store, role, "it-"+role)
	}
	e.waitSystem("all roles ready", func(b systemHealth) bool {
		if b.Status != "ok" {
			return false
		}
		for _, r := range b.Roles {
			if r.Ready != 1 || len(r.Instances) != 1 || r.Instances[0].Label != "it-"+r.Role || len(r.Instances[0].Checks) != 2 {
				return false
			}
		}
		return true
	})
	// The outbox loses NATS: its instance is not ready with the failing
	// checks named; nothing else changes.
	sims["outbox"].set(health.Failing("database_unavailable", nil))
	b := e.waitSystem("outbox not ready", func(b systemHealth) bool { return b.Status == "failing" && b.Roles[2].NotReady == 1 })
	checks := b.Roles[2].Instances[0].Checks
	if checks[0].Code != "database_unavailable" || checks[1].Name != "nats" || checks[1].Status != "failing" || checks[1].Code != "nats_disconnected" {
		t.Fatalf("outbox checks = %+v", checks)
	}
	sims["outbox"].set(health.OK())
	e.waitSystem("outbox recovered", func(b systemHealth) bool { return b.Status == "ok" })

	// The worker "crashes": its row is no longer refreshed. Simulate the
	// crash by stopping the writer and undoing the stopped mark.
	w := sims["worker-embedding"]
	w.stop()
	if _, err := e.pool.Exec(testCtx(t), `UPDATE service_heartbeats SET status = 'ready', stopped_at = NULL WHERE instance_id = $1`, w.id); err != nil {
		t.Fatal(err)
	}
	b = e.waitSystem("worker stale", func(b systemHealth) bool {
		return b.Roles[3].Stale == 1 && len(b.Roles[3].Instances) == 1 && b.Roles[3].Instances[0].Stale
	})
	if b.Status != "failing" || b.Roles[3].Status != "failing" {
		t.Fatalf("stale worker = %+v", b)
	}
	// A graceful shutdown is stopped, not stale.
	sims["coordinator"].stop()
	b = e.waitSystem("coordinator stopped", func(b systemHealth) bool { return b.Roles[1].Stopped == 1 })
	if in := b.Roles[1].Instances[0]; in.Status != "stopped" || in.Stale {
		t.Fatalf("stopped coordinator = %+v", in)
	}
}

// GET /v1/workers lists worker instances from heartbeats, idle ones too,
// with the leases each holds.
func TestIntegrationWorkersFromHeartbeats(t *testing.T) {
	e := newEnv(t)
	store := postgres.NewHeartbeatStore(e.pool)
	busy := startRole(t, store, "worker-embedding", "")
	idle := startRole(t, store, "worker-embedding", "")
	startRole(t, store, "api", "")
	ctx := testCtx(t)
	var n int
	deadline := time.Now().Add(30 * time.Second)
	for n < 3 {
		if err := e.pool.QueryRow(ctx, "SELECT count(*) FROM service_heartbeats").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d heartbeat rows", n)
		}
		time.Sleep(50 * time.Millisecond)
	}
	id := parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "w"})).ID
	var stepID string
	if err := e.pool.QueryRow(ctx, "SELECT id::text FROM job_steps WHERE job_id = $1", id).Scan(&stepID); err != nil {
		t.Fatal(err)
	}
	steps := postgres.NewStepStore(e.pool)
	d, err := steps.Queue(ctx, stepID, postgres.DispatchMessage(""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := steps.Claim(ctx, jobs.ClaimRequest{StepID: d.StepID, DispatchGeneration: d.DispatchGeneration,
		Owner: heartbeat.LeaseOwner("worker-embedding", busy.id), Lease: time.Minute}); err != nil {
		t.Fatal(err)
	}
	r := e.do("GET", "/v1/workers", itAdmin, "", nil)
	var b struct {
		Source  string `json:"source"`
		Workers []struct {
			InstanceID     string  `json:"instance_id"`
			Role           string  `json:"role"`
			Status         string  `json:"status"`
			LeaseOwner     string  `json:"lease_owner"`
			ActiveSteps    int     `json:"active_steps"`
			LeaseExpiresAt *string `json:"lease_expires_at"`
		} `json:"workers"`
		Unattributed []json.RawMessage `json:"unattributed_leases"`
	}
	if r.code != 200 || json.Unmarshal(r.body, &b) != nil || b.Source != "heartbeats" || len(b.Workers) != 2 || len(b.Unattributed) != 0 {
		t.Fatalf("workers = %d %s", r.code, r.body)
	}
	got := map[string]int{}
	for _, w := range b.Workers {
		if w.Role != "worker-embedding" || w.Status != "ready" || (w.ActiveSteps > 0) != (w.LeaseExpiresAt != nil) {
			t.Fatalf("worker = %+v", w)
		}
		got[w.InstanceID] = w.ActiveSteps
	}
	if got[busy.id] != 1 || got[idle.id] != 0 {
		t.Fatalf("active steps = %v", got)
	}
	if r := e.do("GET", "/v1/workers", itClient, "", nil); r.code != 403 {
		t.Fatalf("client = %d", r.code)
	}
}
