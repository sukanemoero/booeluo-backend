package api

import (
	"bytes"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

type healthBody struct {
	Status string `json:"status"`
	// Failing lists the names of failing checks (fixed identifiers such
	// as postgres, schema, staging); details are logged on transitions,
	// never returned.
	Failing []string `json:"failing,omitempty"`
}

// live reports process liveness; it never touches a dependency.
func (s *Server) live(w http.ResponseWriter, r *http.Request, _ *principal) {
	s.writeJSON(w, r, http.StatusOK, healthBody{Status: "ok"})
}

// ready reports whether every required check passes (PostgreSQL reachable
// and schema verified; see cmd/api). The broker is not a dependency of the
// API role. Failing checks, including optional ones, are named.
func (s *Server) ready(w http.ResponseWriter, r *http.Request, _ *principal) {
	rep := s.st.Readiness.Report(r.Context())
	if !rep.Ready() {
		s.writeJSON(w, r, http.StatusServiceUnavailable, healthBody{Status: "not_ready", Failing: rep.Failing()})
		return
	}
	s.writeJSON(w, r, http.StatusOK, healthBody{Status: "ready", Failing: rep.Failing()})
}

// metricsHandler serves the Prometheus text exposition. Durable state
// gauges are read from the database at scrape time; when that fails the
// process metrics are still served with booeluo_api_database_stats_up 0.
func (s *Server) metricsHandler(w http.ResponseWriter, r *http.Request, _ *principal) {
	var stats *jobs.Stats
	st, err := s.st.Status.Stats(r.Context())
	if err != nil {
		s.log.Warn("metrics: reading statistics failed", "request_id", requestID(r.Context()), "error", err)
	} else {
		stats = &st
	}
	var buf bytes.Buffer
	err = s.metrics.write(&buf, stats)
	for _, extra := range s.opts.ExtraMetrics {
		if err == nil {
			err = extra(&buf)
		}
	}
	if err != nil {
		s.writeError(w, r, errInternal)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

// Bounds of the heartbeat views.
const (
	// maxWorkersListed bounds GET /v1/workers (instances, and lease owners
	// without a heartbeat).
	maxWorkersListed = 100
	// maxInstancesPerRole bounds the instances of each role in GET
	// /v1/system/health (the per-role counts always cover every recorded
	// instance), so one role with many rows cannot hide another.
	maxInstancesPerRole = 50
)

type checkView struct {
	Name       string `json:"name"`
	Required   bool   `json:"required"`
	Status     string `json:"status"`
	Code       string `json:"code"`
	DurationMS int64  `json:"duration_ms"`
}

func checkViews(cs []heartbeat.Check) []checkView {
	out := make([]checkView, 0, len(cs))
	for _, c := range cs {
		out = append(out, checkView{Name: c.Name, Required: c.Required, Status: c.Status, Code: c.Code, DurationMS: c.DurationMS})
	}
	return out
}

// instanceView is one role process as recorded by its heartbeat.
type instanceView struct {
	InstanceID   string      `json:"instance_id"`
	Role         string      `json:"role"`
	Label        string      `json:"label,omitempty"`
	Version      string      `json:"version,omitempty"`
	Status       string      `json:"status"`
	Stale        bool        `json:"stale"`
	StaleAfterMS int64       `json:"stale_after_ms"`
	StartedAt    string      `json:"started_at"`
	LastSeenAt   string      `json:"last_seen_at"`
	StoppedAt    *string     `json:"stopped_at,omitempty"`
	Checks       []checkView `json:"checks"`
}

func newInstanceView(in heartbeat.Instance) instanceView {
	return instanceView{InstanceID: in.InstanceID, Role: in.Role, Label: in.Label, Version: in.Version,
		Status: string(in.Status), Stale: in.Stale, StaleAfterMS: in.StaleAfter.Milliseconds(),
		StartedAt: timestamp(in.StartedAt), LastSeenAt: timestamp(in.LastSeenAt), StoppedAt: optTimestamp(in.StoppedAt),
		Checks: checkViews(in.Checks)}
}

type roleHealthView struct {
	Role   string `json:"role"`
	Status string `json:"status"`
	// Counts over every recorded instance of the role; ready and
	// not_ready count fresh (not stale) instances only.
	ReadyInstances    int `json:"ready_instances"`
	NotReadyInstances int `json:"not_ready_instances"`
	StaleInstances    int `json:"stale_instances"`
	StoppedInstances  int `json:"stopped_instances"`
	// Truncated: the role has more instances than listed.
	Truncated bool           `json:"truncated"`
	Instances []instanceView `json:"instances"`
}

// localView is this API process's own readiness, evaluated now.
type localView struct {
	Role   string      `json:"role"`
	Status string      `json:"status"`
	Checks []checkView `json:"checks"`
}

type systemHealthBody struct {
	// Status: ok, degraded (a fresh instance is not ready) or failing (a
	// role has no fresh ready instance).
	Status      string           `json:"status"`
	GeneratedAt string           `json:"generated_at"`
	Roles       []roleHealthView `json:"roles"`
	// Truncated: some role has more instances than were listed.
	Truncated bool      `json:"truncated"`
	API       localView `json:"api"`
}

func (s *Server) local(r *http.Request) localView {
	st, checks := heartbeat.FromReport(s.st.Readiness.Report(r.Context()))
	return localView{Role: "api", Status: string(st), Checks: checkViews(checks)}
}

// systemHealth serves the admin system health view from the role
// heartbeats (admin only).
func (s *Server) systemHealth(w http.ResponseWriter, r *http.Request, _ *principal) {
	ov, err := s.st.Heartbeats.Overview(r.Context(), maxInstancesPerRole)
	if err != nil {
		s.storeError(w, r, "system health", err)
		return
	}
	out := systemHealthBody{Status: string(ov.Status()), GeneratedAt: timestamp(ov.At), Truncated: ov.Truncated,
		Roles: make([]roleHealthView, 0, len(ov.Roles)), API: s.local(r)}
	byRole := map[string]int{}
	for _, rs := range ov.Roles {
		byRole[rs.Role] = len(out.Roles)
		out.Roles = append(out.Roles, roleHealthView{Role: rs.Role, Status: string(rs.Status()), ReadyInstances: rs.Ready,
			NotReadyInstances: rs.NotReady, StaleInstances: rs.Stale, StoppedInstances: rs.Stopped, Truncated: rs.Truncated,
			Instances: []instanceView{}})
	}
	for _, in := range ov.Instances {
		if i, ok := byRole[in.Role]; ok {
			out.Roles[i].Instances = append(out.Roles[i].Instances, newInstanceView(in))
		}
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

type workerView struct {
	instanceView
	// LeaseOwner is the step lease owner of the instance.
	LeaseOwner      string  `json:"lease_owner"`
	ActiveSteps     int     `json:"active_steps"`
	OldestStartedAt *string `json:"oldest_started_at,omitempty"`
	LeaseExpiresAt  *string `json:"lease_expires_at,omitempty"`
}

type leaseView struct {
	Owner           string `json:"owner"`
	ActiveSteps     int    `json:"active_steps"`
	OldestStartedAt string `json:"oldest_started_at"`
	LeaseExpiresAt  string `json:"lease_expires_at"`
}

type workersBody struct {
	// Source is "heartbeats": workers are the recorded worker-embedding
	// instances, with the step leases each holds.
	Source  string       `json:"source"`
	Note    string       `json:"note"`
	Workers []workerView `json:"workers"`
	// UnattributedLeases are lease owners holding active steps without a
	// recorded instance (e.g. its row was already removed by retention).
	UnattributedLeases []leaseView `json:"unattributed_leases"`
	// API is this API process's own status.
	API apiStatus `json:"api"`
}

type apiStatus struct {
	Role  string `json:"role"`
	Ready bool   `json:"ready"`
}

// workers lists the worker instances (embedding, ingestion, metadata) from
// their heartbeats,
// with the step leases each holds (admin only).
func (s *Server) workers(w http.ResponseWriter, r *http.Request, _ *principal) {
	ws, orphans, err := s.st.Heartbeats.Workers(r.Context(), maxWorkersListed)
	if err != nil {
		s.storeError(w, r, "list workers", err)
		return
	}
	out := workersBody{
		Source: "heartbeats",
		Note: "worker instances (worker-embedding, worker-ingestion, worker-metadata) from their heartbeats (stale when not refreshed within stale_after_ms; " +
			"stopped after a graceful shutdown), with the step leases each holds",
		Workers:            make([]workerView, 0, len(ws)),
		UnattributedLeases: make([]leaseView, 0, len(orphans)),
		API:                apiStatus{Role: "api", Ready: s.st.Readiness.Report(r.Context()).Ready()},
	}
	for _, x := range ws {
		out.Workers = append(out.Workers, workerView{instanceView: newInstanceView(x.Instance), LeaseOwner: x.LeaseOwner,
			ActiveSteps: x.ActiveSteps, OldestStartedAt: optTimestamp(x.OldestStartedAt), LeaseExpiresAt: optTimestamp(x.LeaseExpiresAt)})
	}
	for _, x := range orphans {
		out.UnattributedLeases = append(out.UnattributedLeases, leaseView{Owner: x.Owner, ActiveSteps: x.ActiveSteps,
			OldestStartedAt: timestamp(x.OldestStartedAt), LeaseExpiresAt: timestamp(x.LeaseExpiresAt)})
	}
	s.writeJSON(w, r, http.StatusOK, out)
}
