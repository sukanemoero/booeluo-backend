package api

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Prometheus text exposition (format 0.0.4), written by hand to avoid a
// dependency. Labels are low-cardinality only: route patterns (never raw
// paths), methods, status codes and states. Job, step, worker and request
// IDs never appear in labels.

// latencyBuckets are the request duration histogram bounds in seconds.
var latencyBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type requestKey struct {
	route, method string
	code          int
}

type histogram struct {
	counts []uint64 // per bucket, non-cumulative; last is +Inf
	sum    float64
	count  uint64
}

type metrics struct {
	mu        sync.Mutex
	requests  map[requestKey]uint64
	durations map[string]*histogram

	jobsAccepted         atomic.Uint64
	jobsReplayed         atomic.Uint64
	idempotencyConflicts atomic.Uint64
	sseActive            atomic.Int64
	sseRejected          atomic.Uint64
	sseEvents            atomic.Uint64
	sseResets            atomic.Uint64

	uploadsAccepted      atomic.Uint64
	uploadBytes          atomic.Uint64
	uploadFilesDiscarded atomic.Uint64
	uploadFilesKept      atomic.Uint64
	storageUploads       atomic.Uint64
	storageReconciles    atomic.Uint64
	metadataRefreshes    atomic.Uint64
	uploadRejections     map[string]uint64 // by error code (a fixed set); guarded by mu
}

func newMetrics() *metrics {
	return &metrics{requests: map[requestKey]uint64{}, durations: map[string]*histogram{}, uploadRejections: map[string]uint64{}}
}

// uploadRejected counts a rejected upload by its (fixed) error code.
func (m *metrics) uploadRejected(code string) {
	m.mu.Lock()
	m.uploadRejections[code]++
	m.mu.Unlock()
}

// knownMethods bounds the method label; anything else is "other".
var knownMethods = map[string]bool{"GET": true, "HEAD": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true, "OPTIONS": true}

func (m *metrics) observeRequest(route, method string, code int, d time.Duration) {
	if !knownMethods[method] {
		method = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[requestKey{route, method, code}]++
	h := m.durations[route]
	if h == nil {
		h = &histogram{counts: make([]uint64, len(latencyBuckets)+1)}
		m.durations[route] = h
	}
	sec := d.Seconds()
	i := sort.SearchFloat64s(latencyBuckets, sec) // first bucket >= sec
	h.counts[i]++
	h.sum += sec
	h.count++
}

// labelValue escapes a label value (backslash, double quote, newline).
func labelValue(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func formatFloat(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

type expo struct {
	w   io.Writer
	err error
}

func (e *expo) printf(format string, args ...any) {
	if e.err == nil {
		_, e.err = fmt.Fprintf(e.w, format, args...)
	}
}

func (e *expo) header(name, typ, help string) {
	e.printf("# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

func (e *expo) sample(name string, labels [][2]string, v float64) {
	if len(labels) == 0 {
		e.printf("%s %s\n", name, formatFloat(v))
		return
	}
	parts := make([]string, len(labels))
	for i, l := range labels {
		parts[i] = l[0] + `="` + labelValue(l[1]) + `"`
	}
	e.printf("%s{%s} %s\n", name, strings.Join(parts, ","), formatFloat(v))
}

// write emits the process metrics and, when stats is non-nil, the durable
// state gauges. statsUp reports whether reading the statistics succeeded.
func (m *metrics) write(w io.Writer, stats *jobs.Stats) error {
	e := &expo{w: w}

	m.mu.Lock()
	keys := make([]requestKey, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.route != b.route {
			return a.route < b.route
		}
		if a.method != b.method {
			return a.method < b.method
		}
		return a.code < b.code
	})
	e.header("booeluo_api_http_requests_total", "counter", "HTTP requests handled, by route pattern, method and status code.")
	for _, k := range keys {
		e.sample("booeluo_api_http_requests_total", [][2]string{{"code", strconv.Itoa(k.code)}, {"method", k.method}, {"route", k.route}},
			float64(m.requests[k]))
	}
	routes := make([]string, 0, len(m.durations))
	for r := range m.durations {
		routes = append(routes, r)
	}
	sort.Strings(routes)
	e.header("booeluo_api_http_request_duration_seconds", "histogram", "HTTP request duration (streams: until the stream ends), by route pattern.")
	for _, r := range routes {
		h := m.durations[r]
		var cum uint64
		for i, b := range latencyBuckets {
			cum += h.counts[i]
			e.sample("booeluo_api_http_request_duration_seconds_bucket", [][2]string{{"route", r}, {"le", formatFloat(b)}}, float64(cum))
		}
		cum += h.counts[len(latencyBuckets)]
		e.sample("booeluo_api_http_request_duration_seconds_bucket", [][2]string{{"route", r}, {"le", "+Inf"}}, float64(cum))
		e.sample("booeluo_api_http_request_duration_seconds_sum", [][2]string{{"route", r}}, h.sum)
		e.sample("booeluo_api_http_request_duration_seconds_count", [][2]string{{"route", r}}, float64(h.count))
	}
	reasons := make([]string, 0, len(m.uploadRejections))
	for k := range m.uploadRejections {
		reasons = append(reasons, k)
	}
	sort.Strings(reasons)
	e.header("booeluo_api_uploads_rejected_total", "counter", "Staged uploads rejected, by error code.")
	for _, k := range reasons {
		e.sample("booeluo_api_uploads_rejected_total", [][2]string{{"reason", k}}, float64(m.uploadRejections[k]))
	}
	m.mu.Unlock()

	counters := []struct {
		name, help string
		v          uint64
	}{
		{"booeluo_api_jobs_accepted_total", "Jobs accepted (HTTP 202) by this process.", m.jobsAccepted.Load()},
		{"booeluo_api_jobs_replayed_total", "Idempotent replays answered with an existing job.", m.jobsReplayed.Load()},
		{"booeluo_api_idempotency_conflicts_total", "Idempotency keys reused for a different request (HTTP 409).", m.idempotencyConflicts.Load()},
		{"booeluo_api_sse_rejected_total", "Event streams refused because the connection limit was reached.", m.sseRejected.Load()},
		{"booeluo_api_sse_events_sent_total", "Job events sent on event streams.", m.sseEvents.Load()},
		{"booeluo_api_sse_resets_total", "Reset events sent on event streams.", m.sseResets.Load()},
		{"booeluo_api_uploads_accepted_total", "Staged uploads accepted (HTTP 202).", m.uploadsAccepted.Load()},
		{"booeluo_api_upload_bytes_total", "Bytes of accepted staged uploads.", m.uploadBytes.Load()},
		{"booeluo_api_upload_files_discarded_total", "Staged files removed at once because their upload was not accepted.", m.uploadFilesDiscarded.Load()},
		{"booeluo_api_upload_files_kept_total", "Staged files of failed uploads left for reconciliation (commit outcome unknown or removal failed).", m.uploadFilesKept.Load()},
		{"booeluo_api_storage_uploads_accepted_total", "Staged uploads accepted for permanent Booru storage (plans p1-storage-v1 and p1-storage-v2; included in booeluo_api_uploads_accepted_total).", m.storageUploads.Load()},
		{"booeluo_api_storage_reconciles_total", "Operator storage reconciles accepted (HTTP 202).", m.storageReconciles.Load()},
		{"booeluo_api_metadata_refreshes_total", "Metadata refresh jobs created (HTTP 202; replays and existing refreshes excluded).", m.metadataRefreshes.Load()},
	}
	for _, c := range counters {
		e.header(c.name, "counter", c.help)
		e.sample(c.name, nil, float64(c.v))
	}
	e.header("booeluo_api_sse_connections", "gauge", "Open event streams.")
	e.sample("booeluo_api_sse_connections", nil, float64(m.sseActive.Load()))

	up := 0.0
	if stats != nil {
		up = 1
	}
	e.header("booeluo_api_database_stats_up", "gauge", "1 if the durable state statistics below were read successfully.")
	e.sample("booeluo_api_database_stats_up", nil, up)
	if stats == nil {
		return e.err
	}
	for _, g := range []struct {
		name, help string
		by         map[jobs.State]int64
	}{
		{"booeluo_jobs", "Jobs by aggregate state.", stats.Jobs},
		{"booeluo_job_steps", "Job steps by state.", stats.Steps},
	} {
		e.header(g.name, "gauge", g.help)
		for _, st := range jobs.States {
			e.sample(g.name, [][2]string{{"state", string(st)}}, float64(g.by[st]))
		}
	}
	gauges := []struct {
		name, help string
		v          float64
	}{
		{"booeluo_outbox_pending", "Outbox rows waiting to be published.", float64(stats.OutboxPending)},
		{"booeluo_outbox_dead", "Outbox rows that exhausted their publish attempts.", float64(stats.OutboxDead)},
		{"booeluo_outbox_oldest_pending_age_seconds", "Age of the oldest pending outbox row (publish lag).", stats.OldestOutboxPendingAge.Seconds()},
		{"booeluo_job_steps_oldest_queued_age_seconds", "Time the oldest queued step has waited since dispatch (queue age).", stats.OldestQueuedStepAge.Seconds()},
		{"booeluo_worker_lease_owners", "Distinct worker processes currently holding a step lease.", float64(stats.ActiveLeaseOwners)},
	}
	for _, g := range gauges {
		e.header(g.name, "gauge", g.help)
		e.sample(g.name, nil, g.v)
	}
	return e.err
}
