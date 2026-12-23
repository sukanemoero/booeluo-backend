package api

// S7a administrator system views: providers/profiles with usage,
// messaging backends (outbox per backend, route revisions, optional
// JetStream streams/consumers from the NATS monitoring endpoint), storage
// capacity (integrity, staging, artifacts) and recent safe events. All are
// admin only, bounded and free of secrets and host paths.

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// SystemViewStore reads the PostgreSQL side of the system views
// (postgres.ViewStore).
type SystemViewStore interface {
	Providers(ctx context.Context, since time.Time) (views.Providers, error)
	Messaging(ctx context.Context) ([]views.BackendDB, error)
	Storage(ctx context.Context) (views.StorageView, error)
	Events(ctx context.Context, limit int) (views.Events, error)
}

// BrokerStream is one JetStream stream with its consumers.
type BrokerStream struct {
	Name      string           `json:"name"`
	Messages  uint64           `json:"messages"`
	Bytes     uint64           `json:"bytes"`
	Consumers []BrokerConsumer `json:"consumers"`
}

// BrokerConsumer is one durable consumer's backlog.
type BrokerConsumer struct {
	Name           string `json:"name"`
	NumPending     uint64 `json:"num_pending"`
	NumAckPending  int    `json:"num_ack_pending"`
	NumRedelivered int    `json:"num_redelivered"`
	NumWaiting     int    `json:"num_waiting"`
}

// BrokerMonitor reads streams and consumers of one backend (natsmon).
type BrokerMonitor interface {
	Streams(ctx context.Context) ([]BrokerStream, bool, error)
}

// StagingUsage reports the staging quota (staging.Store).
type StagingUsage interface {
	Usage() staged.Usage
}

// Capacity reports the artifact volume's total and free bytes.
type Capacity func() (total, free uint64, err error)

type brokerView struct {
	Status    string         `json:"status"`
	ErrorCode string         `json:"error_code,omitempty"`
	Streams   []BrokerStream `json:"streams,omitempty"`
	Truncated bool           `json:"truncated,omitempty"`
}

type backendView struct {
	views.BackendDB
	Broker brokerView `json:"broker"`
}

var providerWindows = map[string]time.Duration{"1h": time.Hour, "24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour, "30d": 30 * 24 * time.Hour}

func (s *Server) systemProviders(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.System == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "window")
	}
	window := "24h"
	if e == nil && q.Has("window") {
		window = q.Get("window")
		if _, ok := providerWindows[window]; !ok {
			e = badRequest("invalid_parameter", "window must be 1h, 24h, 7d or 30d")
		}
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	now := s.opts.Now().UTC()
	pv, err := s.st.System.Providers(r.Context(), now.Add(-providerWindows[window]))
	if err != nil {
		s.storeError(w, r, "system providers", err)
		return
	}
	pv.GeneratedAt, pv.Window, pv.ProvidersEnabled = now, window, s.opts.ProvidersEnabled
	if pv.Profiles == nil {
		pv.Profiles = []views.ProviderProfile{}
	}
	s.writeJSON(w, r, http.StatusOK, pv)
}

func (s *Server) systemMessaging(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.System == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	dbs, err := s.st.System.Messaging(r.Context())
	if err != nil {
		s.storeError(w, r, "system messaging", err)
		return
	}
	names := map[string]bool{}
	for _, b := range dbs {
		names[b.Name] = true
	}
	for name := range s.opts.BrokerMonitors {
		if !names[name] {
			dbs = append(dbs, views.BackendDB{Name: name, Routes: []views.RouteRevision{}})
		}
	}
	slices.SortFunc(dbs, func(a, b views.BackendDB) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})
	out := make([]backendView, 0, len(dbs))
	for _, b := range dbs {
		bv := backendView{BackendDB: b, Broker: brokerView{Status: "not_configured"}}
		if bv.Routes == nil {
			bv.Routes = []views.RouteRevision{}
		}
		if m, ok := s.opts.BrokerMonitors[b.Name]; ok {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			streams, truncated, err := m.Streams(ctx)
			cancel()
			if err != nil {
				s.log.Warn("broker monitor failed", "request_id", requestID(r.Context()), "backend", b.Name, "error", err)
				bv.Broker = brokerView{Status: "unavailable", ErrorCode: "monitor_unreachable"}
			} else {
				if streams == nil {
					streams = []BrokerStream{}
				}
				bv.Broker = brokerView{Status: "ok", Streams: streams, Truncated: truncated}
			}
		}
		out = append(out, bv)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"generated_at": timestamp(s.opts.Now()), "backends": out})
}

type stagingView struct {
	Enabled        bool  `json:"enabled"`
	QuotaBytes     int64 `json:"quota_bytes,omitempty"`
	UsedBytes      int64 `json:"used_bytes,omitempty"`
	ReservedBytes  int64 `json:"reserved_bytes,omitempty"`
	RetainedInputs int   `json:"retained_inputs"`
	RetainedBytes  int64 `json:"retained_bytes"`
}

type fsView struct {
	TotalBytes uint64 `json:"total_bytes"`
	FreeBytes  uint64 `json:"free_bytes"`
}

func (s *Server) systemStorage(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.System == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	sv, err := s.st.System.Storage(r.Context())
	if err != nil {
		s.storeError(w, r, "system storage", err)
		return
	}
	st := stagingView{Enabled: s.opts.Uploads.Enabled, RetainedInputs: sv.Staging.RetainedInputs, RetainedBytes: sv.Staging.RetainedBytes}
	if u, ok := s.st.Staging.(StagingUsage); ok && s.st.Staging != nil {
		us := u.Usage()
		st.QuotaBytes, st.UsedBytes, st.ReservedBytes = us.Quota, us.Used, us.Reserved
	}
	var fs *fsView
	if s.opts.ArtifactCapacity != nil {
		if total, free, err := s.opts.ArtifactCapacity(); err == nil {
			fs = &fsView{TotalBytes: total, FreeBytes: free}
		}
	}
	if sv.Artifacts.ByProfile == nil {
		sv.Artifacts.ByProfile = []views.ArtifactProfile{}
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"generated_at": timestamp(s.opts.Now()),
		"integrity":    sv.Integrity,
		"staging":      st,
		"artifacts": map[string]any{"by_profile": sv.Artifacts.ByProfile, "total_bytes": sv.Artifacts.TotalBytes,
			"filesystem": fs},
		"storage_states": sv.StorageStates,
	})
}

func (s *Server) systemEvents(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.System == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "limit")
	}
	var limit int
	if e == nil {
		limit, e = intParam(q, "limit", 20, 1, 100)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	ev, err := s.st.System.Events(r.Context(), limit)
	if err != nil {
		s.storeError(w, r, "system events", err)
		return
	}
	if ev.Failures == nil {
		ev.Failures = []views.FailureEvent{}
	}
	if ev.Lifecycle == nil {
		ev.Lifecycle = []views.LifecycleEvent{}
	}
	if ev.Incidents == nil {
		ev.Incidents = []views.IncidentEvent{}
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		GeneratedAt string `json:"generated_at"`
		views.Events
	}{timestamp(s.opts.Now()), ev})
}

var systemRouteTable = []routeSpec{
	{http.MethodGet, "/v1/system/ai", authClient, false, (*Server).systemAI},
	{http.MethodGet, "/v1/system/providers", authAdmin, false, (*Server).systemProviders},
	{http.MethodGet, "/v1/system/messaging", authAdmin, false, (*Server).systemMessaging},
	{http.MethodGet, "/v1/system/storage", authAdmin, false, (*Server).systemStorage},
	{http.MethodGet, "/v1/system/events", authAdmin, false, (*Server).systemEvents},
}
