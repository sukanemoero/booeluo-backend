package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestNewValidatesOptions(t *testing.T) {
	st := newFakeStore()
	stores := Stores{Jobs: st, Assets: st, Results: st, Status: st, Readiness: st, Heartbeats: st}
	if _, err := New(Stores{}, testOptions()); err == nil {
		t.Error("missing stores accepted")
	}
	for name, mut := range map[string]func(*Options){
		"no principals":    func(o *Options) { o.Principals = nil },
		"short token":      func(o *Options) { o.Principals[0].Token = "short" },
		"duplicate name":   func(o *Options) { o.Principals[1].Name = "admin" },
		"bad name":         func(o *Options) { o.Principals[1].Name = "Bad Name" },
		"no body limit":    func(o *Options) { o.MaxBodyBytes = 0 },
		"no timeout":       func(o *Options) { o.RequestTimeout = 0 },
		"page sizes":       func(o *Options) { o.DefaultPageSize = 5 },
		"page above limit": func(o *Options) { o.MaxPageSize = jobs.MaxJobListLimit + 1 },
		"sse":              func(o *Options) { o.SSE.MaxConnections = 0 },
		"keepalive < poll": func(o *Options) { o.SSE.KeepaliveInterval = o.SSE.PollInterval / 2 },
	} {
		o := testOptions()
		o.Principals = append([]PrincipalConfig(nil), o.Principals...)
		mut(&o)
		if _, err := New(stores, o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestAuthentication(t *testing.T) {
	h := newHarness(t, nil)
	cases := []struct {
		name, method, target string
		hdr                  map[string]string
		token                string
		want                 int
		code                 string
	}{
		{"no header", "GET", "/v1/jobs", nil, "", 401, "unauthorized"},
		{"wrong token", "GET", "/v1/jobs", nil, strings.Repeat("x", 40), 401, "unauthorized"},
		{"basic scheme", "GET", "/v1/jobs", map[string]string{"Authorization": "Basic " + clientToken}, "", 401, "unauthorized"},
		{"empty bearer", "GET", "/v1/jobs", map[string]string{"Authorization": "Bearer "}, "", 401, "unauthorized"},
		{"oversized bearer", "GET", "/v1/jobs", map[string]string{"Authorization": "Bearer " + strings.Repeat("a", 2000)}, "", 401, "unauthorized"},
		{"token prefix", "GET", "/v1/jobs", nil, clientToken[:len(clientToken)-1], 401, "unauthorized"},
		{"client on workers", "GET", "/v1/workers", nil, clientToken, 403, "forbidden"},
		{"client on metrics", "GET", "/metrics", nil, clientToken, 403, "forbidden"},
		{"unauthenticated metrics", "GET", "/metrics", nil, "", 401, "unauthorized"},
		{"unauthenticated before validation", "POST", "/v1/jobs", nil, "", 401, "unauthorized"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.do(tc.method, tc.target, tc.token, "", tc.hdr)
			if rec.Code != tc.want || errCode(t, rec) != tc.code {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
			if tc.want == 401 && rec.Header().Get("WWW-Authenticate") != `Bearer realm="booeluo"` {
				t.Error("missing WWW-Authenticate")
			}
		})
	}
	// Lower-case scheme, admin and client access.
	if rec := h.do("GET", "/v1/jobs", "", "", map[string]string{"Authorization": "bearer " + clientToken}); rec.Code != 200 {
		t.Fatalf("lower-case scheme = %d", rec.Code)
	}
	for _, target := range []string{"/v1/workers", "/metrics", "/v1/jobs"} {
		if rec := h.do("GET", target, adminToken, "", nil); rec.Code != 200 {
			t.Errorf("admin %s = %d %s", target, rec.Code, rec.Body)
		}
	}
	// Health endpoints need no token.
	for _, target := range []string{"/health/live", "/health/ready"} {
		if rec := h.do("GET", target, "", "", nil); rec.Code != 200 {
			t.Errorf("%s = %d", target, rec.Code)
		}
	}
}

func TestRequestIDAndRouting(t *testing.T) {
	h := newHarness(t, nil)
	rec := h.do("GET", "/health/live", "", "", nil)
	if !uuidRe.MatchString(rec.Header().Get("X-Request-Id")) {
		t.Fatalf("request id = %q", rec.Header().Get("X-Request-Id"))
	}
	in := "0a1b2c3d-0000-4000-8000-000000000001"
	if rec := h.do("GET", "/health/live", "", "", map[string]string{"X-Request-Id": in}); rec.Header().Get("X-Request-Id") != in {
		t.Error("valid inbound request ID not honored")
	}
	if rec := h.do("GET", "/health/live", "", "", map[string]string{"X-Request-Id": "evil\nvalue"}); rec.Header().Get("X-Request-Id") == "evil\nvalue" {
		t.Error("invalid inbound request ID honored")
	}
	rec = h.do("GET", "/nope", clientToken, "", nil)
	if rec.Code != 404 || errCode(t, rec) != "not_found" {
		t.Fatalf("unknown route = %d %s", rec.Code, rec.Body)
	}
	rec = h.do("DELETE", "/v1/jobs", clientToken, "", nil)
	if rec.Code != 405 || errCode(t, rec) != "method_not_allowed" || rec.Header().Get("Allow") != "POST, GET" {
		t.Fatalf("405 = %d %s allow=%q", rec.Code, rec.Body, rec.Header().Get("Allow"))
	}
	rec = h.do("PUT", "/v1/jobs/"+assetID+"/cancel", clientToken, "", nil)
	if rec.Code != 405 || rec.Header().Get("Allow") != "POST" {
		t.Fatalf("405 = %d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
}

func TestCreateJob(t *testing.T) {
	h := newHarness(t, nil)
	body := `{"asset_id":"` + assetID + `","asset_revision":1}`
	key := map[string]string{"Idempotency-Key": "key-1"}

	invalid := []struct {
		name, body string
		hdr        map[string]string
		want       int
		code       string
	}{
		{"missing key", body, nil, 400, "idempotency_key_required"},
		{"key with space", body, map[string]string{"Idempotency-Key": "a b"}, 400, "invalid_idempotency_key"},
		{"key too long", body, map[string]string{"Idempotency-Key": strings.Repeat("k", 129)}, 400, "invalid_idempotency_key"},
		{"content type", body, map[string]string{"Idempotency-Key": "k", "Content-Type": "text/plain"}, 415, "unsupported_media_type"},
		{"unknown field", `{"asset_id":"` + assetID + `","asset_revision":1,"path":"/etc/passwd"}`, key, 400, "unknown_field"},
		{"trailing data", body + `{}`, key, 400, "invalid_json"},
		{"not json", `{`, key, 400, "invalid_json"},
		{"wrong type", `{"asset_id":1,"asset_revision":1}`, key, 400, "invalid_json"},
		{"both forms", `{"asset_id":"` + assetID + `","asset_revision":1,"source_key":"` + fixtureKey + `"}`, key, 400, "invalid_asset_reference"},
		{"neither", `{}`, key, 400, "invalid_asset_reference"},
		{"id without revision", `{"asset_id":"` + assetID + `"}`, key, 400, "invalid_asset_reference"},
		{"bad uuid", `{"asset_id":"not-a-uuid","asset_revision":1}`, key, 400, "invalid_asset_reference"},
		{"revision zero", `{"asset_id":"` + assetID + `","asset_revision":0}`, key, 400, "invalid_asset_reference"},
		{"absolute source key", `{"source_key":"/etc/passwd"}`, key, 400, "invalid_asset_reference"},
		{"parent source key", `{"source_key":"../x.png"}`, key, 400, "invalid_asset_reference"},
		{"oversized", `{"source_key":"` + strings.Repeat("a", 2000) + `"}`, key, 413, "body_too_large"},
		{"unknown asset", `{"asset_id":"22222222-2222-4222-8222-222222222222","asset_revision":1}`, key, 422, "asset_not_found"},
		{"unknown revision", `{"asset_id":"` + assetID + `","asset_revision":2}`, key, 422, "asset_not_found"},
		{"unknown source key", `{"source_key":"images/none.png"}`, key, 422, "asset_not_found"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.do("POST", "/v1/jobs", clientToken, tc.body, tc.hdr)
			if rec.Code != tc.want || errCode(t, rec) != tc.code {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
			if rec.Header().Get("Location") != "" {
				t.Error("Location on a rejected request")
			}
		})
	}
	if len(h.store.jobs) != 0 {
		t.Fatalf("rejected requests created %d jobs", len(h.store.jobs))
	}

	// Accepted: 202 + Location + trace ID from the request ID.
	reqID := "0a1b2c3d-0000-4000-8000-0000000000aa"
	rec := h.do("POST", "/v1/jobs", clientToken, body, map[string]string{"Idempotency-Key": "key-1", "X-Request-Id": reqID})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	var s jobSummary
	decode(t, rec, &s)
	if rec.Header().Get("Location") != "/v1/jobs/"+s.ID || s.State != "pending" || s.PlanVersion != jobs.P0PlanVersion ||
		s.Asset.ID != assetID || s.Asset.Revision != 1 || s.TraceID != reqID || s.Links.Events != "/v1/jobs/"+s.ID+"/events" {
		t.Fatalf("summary = %+v, location %q", s, rec.Header().Get("Location"))
	}
	if !strings.HasSuffix(s.CreatedAt, "Z") {
		t.Errorf("created_at %q is not UTC", s.CreatedAt)
	}
	stored := h.store.jobs[s.ID]
	if stored.Principal != "client" || stored.Scope != ScopeCreateJob || stored.IdempotencyKey != "key-1" {
		t.Fatalf("stored job identity = %+v", stored)
	}

	// Replay: same key and content -> same job, 200.
	rec = h.do("POST", "/v1/jobs", clientToken, body, key)
	var again jobSummary
	decode(t, rec, &again)
	if rec.Code != 200 || again.ID != s.ID || rec.Header().Get("Idempotent-Replayed") != "true" ||
		rec.Header().Get("Location") != "/v1/jobs/"+s.ID {
		t.Fatalf("replay = %d %+v", rec.Code, again)
	}
	// The source_key form resolves to the same asset revision, so the
	// request content is identical.
	rec = h.do("POST", "/v1/jobs", clientToken, `{"source_key":"`+fixtureKey+`"}`, key)
	if rec.Code != 200 {
		t.Fatalf("source_key replay = %d %s", rec.Code, rec.Body)
	}
	// Same key, different content -> 409.
	h.store.assets[assetID] = func() jobs.Asset { a := h.store.assets[assetID]; a.Revision = 2; return a }()
	rec = h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":2}`, key)
	if rec.Code != 409 || errCode(t, rec) != "idempotency_conflict" {
		t.Fatalf("conflict = %d %s", rec.Code, rec.Body)
	}
	// Keys are scoped per principal: another principal's identical key
	// creates its own job.
	rec = h.do("POST", "/v1/jobs", client2Token, `{"asset_id":"`+assetID+`","asset_revision":2}`, key)
	var other jobSummary
	decode(t, rec, &other)
	if rec.Code != 202 || other.ID == s.ID {
		t.Fatalf("other principal = %d %+v", rec.Code, other)
	}
	// Inactive asset revision.
	h.store.assets[assetID] = func() jobs.Asset {
		a := h.store.assets[assetID]
		a.RevisionLifecycle = jobs.RevisionInvalidated
		return a
	}()
	rec = h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":2}`, map[string]string{"Idempotency-Key": "key-2"})
	if rec.Code != 422 || errCode(t, rec) != "asset_inactive" {
		t.Fatalf("inactive = %d %s", rec.Code, rec.Body)
	}
	if h.srv.metrics.jobsAccepted.Load() != 2 || h.srv.metrics.jobsReplayed.Load() != 2 || h.srv.metrics.idempotencyConflicts.Load() != 1 {
		t.Errorf("metrics: accepted %d replayed %d conflicts %d", h.srv.metrics.jobsAccepted.Load(),
			h.srv.metrics.jobsReplayed.Load(), h.srv.metrics.idempotencyConflicts.Load())
	}
}

// A failed commit is never acknowledged: no 202, no Location, no internal
// error text.
func TestCreateJobStoreFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want int
		code string
	}{
		"transient":  {fmt.Errorf("%w: deadlock detected (SQLSTATE 40P01)", jobs.ErrRetryable), 503, "unavailable"},
		"timeout":    {fmt.Errorf("postgres: commit: %w", context.DeadlineExceeded), 503, "timeout"},
		"commit err": {errors.New("postgres: commit: connection reset by peer at /var/run/postgresql/.s.PGSQL.5432"), 500, "internal_error"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil)
			h.store.createErr = tc.err
			rec := h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": "k"})
			if rec.Code != tc.want || errCode(t, rec) != tc.code || rec.Header().Get("Location") != "" {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
			for _, leak := range []string{"SQLSTATE", "postgres", "/var/run", "connection reset"} {
				if strings.Contains(rec.Body.String(), leak) {
					t.Errorf("body leaks %q: %s", leak, rec.Body)
				}
			}
			if tc.want == 503 && rec.Header().Get("Retry-After") == "" {
				t.Error("503 without Retry-After")
			}
		})
	}
}

func TestChunkedOversizedBody(t *testing.T) {
	h := newHarness(t, nil)
	req := newChunkedRequest(`{"source_key":"` + strings.Repeat("a", 4000) + `"}`)
	req.Header.Set("Authorization", "Bearer "+clientToken)
	req.Header.Set("Idempotency-Key", "k")
	rec := recorder()
	h.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != 413 {
		t.Fatalf("chunked oversized = %d %s", rec.Code, rec.Body)
	}
}

func TestGetJob(t *testing.T) {
	h := newHarness(t, nil)
	id := h.create(clientToken, "k1")

	for name, tc := range map[string]struct {
		token, target string
		want          int
	}{
		"owner":           {clientToken, "/v1/jobs/" + id, 200},
		"admin":           {adminToken, "/v1/jobs/" + id, 200},
		"upper-case id":   {clientToken, "/v1/jobs/" + strings.ToUpper(id), 200},
		"other principal": {client2Token, "/v1/jobs/" + id, 404},
		"malformed id":    {clientToken, "/v1/jobs/abc;drop", 404},
		"not uuid":        {clientToken, "/v1/jobs/123", 404},
		"unknown":         {clientToken, "/v1/jobs/22222222-2222-4222-8222-222222222222", 404},
	} {
		t.Run(name, func(t *testing.T) {
			rec := h.do("GET", tc.target, tc.token, "", nil)
			if rec.Code != tc.want {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
			if tc.want == 404 && rec.Body.Len() > 0 && strings.Contains(rec.Body.String(), "job_not_found") == false && strings.Contains(rec.Body.String(), "not_found") == false {
				t.Fatalf("404 body = %s", rec.Body)
			}
		})
	}

	// Pending job: no result yet.
	var snap jobSnapshot
	decode(t, h.do("GET", "/v1/jobs/"+id, clientToken, "", nil), &snap)
	if len(snap.Steps) != 1 || snap.Steps[0].Name != "embedding" || *snap.Steps[0].ProfileID != jobs.P0EmbeddingProfileID ||
		snap.Steps[0].MaxAttempts != jobs.P0EmbeddingMaxAttempts || snap.Result.Available || len(snap.Result.Embeddings) != 0 {
		t.Fatalf("snapshot = %+v", snap)
	}

	// Succeeded step whose effective embedding exists: result available.
	h.store.mu.Lock()
	st := h.store.steps[id][0]
	st.State, st.Attempt = jobs.StateSucceeded, 1
	finished := h.store.base.Add(time.Minute)
	st.StartedAt, st.FinishedAt = &finished, &finished
	h.store.steps[id][0] = st
	h.store.results[fmt.Sprintf("%s/1/%s", assetID, jobs.P0EmbeddingProfileID)] = jobs.EmbeddingRecord{ID: "e1",
		AssetID: assetID, AssetRevision: 1, ProfileID: jobs.P0EmbeddingProfileID, Dimension: 64, JobID: id, CreatedAt: finished}
	h.store.mu.Unlock()
	h.store.setJob(id, func(j *jobs.Job) { j.State = jobs.StateSucceeded; j.FinishedAt = &finished })
	snap = jobSnapshot{}
	decode(t, h.do("GET", "/v1/jobs/"+id, clientToken, "", nil), &snap)
	if snap.State != "succeeded" || !snap.Result.Available || len(snap.Result.Embeddings) != 1 ||
		snap.Result.Embeddings[0].Dimension != 64 || !snap.Result.Embeddings[0].ProducedByThisJob ||
		snap.FinishedAt == nil || !strings.HasSuffix(*snap.FinishedAt, "Z") || *snap.Steps[0].StartedAt != "2026-12-06T09:01:00Z" {
		t.Fatalf("succeeded snapshot = %+v", snap)
	}

	// A failed step exposes its category and code only.
	h.store.mu.Lock()
	st.State, st.ErrorCategory, st.ErrorCode, st.ErrorMessage = jobs.StateFailed, jobs.CategoryPermanent, "input_hash_mismatch", "secret detail /srv/x"
	h.store.steps[id][0] = st
	h.store.mu.Unlock()
	rec := h.do("GET", "/v1/jobs/"+id, clientToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if snap.Result.Available || snap.Steps[0].Error == nil || snap.Steps[0].Error.Code != "input_hash_mismatch" ||
		strings.Contains(rec.Body.String(), "secret detail") {
		t.Fatalf("failed snapshot = %s", rec.Body)
	}
}

func TestListJobs(t *testing.T) {
	h := newHarness(t, nil)
	var mine []string
	for i := range 5 {
		mine = append(mine, h.create(clientToken, fmt.Sprintf("k%d", i)))
	}
	theirs := h.create(client2Token, "k0")

	// Pages of the default size (2), newest first, no duplicates.
	var seen []string
	cursor := ""
	for page := 0; ; page++ {
		target := "/v1/jobs"
		if cursor != "" {
			target += "?cursor=" + cursor
		}
		rec := h.do("GET", target, clientToken, "", nil)
		if rec.Code != 200 {
			t.Fatalf("page %d = %d %s", page, rec.Code, rec.Body)
		}
		var l jobList
		decode(t, rec, &l)
		for _, it := range l.Items {
			seen = append(seen, it.ID)
		}
		if l.NextCursor == nil {
			break
		}
		cursor = *l.NextCursor
		if page > 5 {
			t.Fatal("pagination does not terminate")
		}
	}
	if fmt.Sprint(seen) != fmt.Sprint([]string{mine[4], mine[3], mine[2], mine[1], mine[0]}) {
		t.Fatalf("client listing = %v, want %v", seen, mine)
	}
	// Clients are scoped to their principal; admins see everything.
	for _, q := range h.store.listCalls {
		if q.Principal != "client" {
			t.Fatalf("client listing query = %+v", q)
		}
	}
	var l jobList
	decode(t, h.do("GET", "/v1/jobs?limit=3", adminToken, "", nil), &l)
	if len(l.Items) != 3 || l.Items[0].ID != theirs || l.NextCursor == nil {
		t.Fatalf("admin listing = %+v", l)
	}
	// State filter.
	h.store.setJob(mine[2], func(j *jobs.Job) { j.State = jobs.StateFailed })
	l = jobList{}
	decode(t, h.do("GET", "/v1/jobs?state=failed", clientToken, "", nil), &l)
	if len(l.Items) != 1 || l.Items[0].ID != mine[2] || l.NextCursor != nil {
		t.Fatalf("filtered = %+v", l)
	}

	for _, target := range []string{"/v1/jobs?limit=0", "/v1/jobs?limit=4", "/v1/jobs?limit=x", "/v1/jobs?state=done",
		"/v1/jobs?cursor=zzz", "/v1/jobs?cursor=" + encodeCursor(jobs.JobCursor{CreatedAt: time.Now(), ID: "x"}),
		"/v1/jobs?sort=asc", "/v1/jobs?limit=1&limit=2"} {
		rec := h.do("GET", target, clientToken, "", nil)
		if rec.Code != 400 {
			t.Errorf("%s = %d %s", target, rec.Code, rec.Body)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	c := jobs.JobCursor{CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC), ID: assetID}
	got, ok := decodeCursor(encodeCursor(c))
	if !ok || !got.CreatedAt.Equal(c.CreatedAt) || got.ID != c.ID {
		t.Fatalf("round trip = %+v %v", got, ok)
	}
	if _, ok := decodeCursor(strings.Repeat("a", 300)); ok {
		t.Error("oversized cursor accepted")
	}
}

func TestRetryAndCancel(t *testing.T) {
	h := newHarness(t, nil)
	id := h.create(clientToken, "k")

	for name, tc := range map[string]struct {
		err  error
		want int
		code string
	}{
		"not retryable": {fmt.Errorf("%w: job is pending", jobs.ErrInvalidTransition), 409, "job_not_retryable"},
		"canceled":      {fmt.Errorf("%w: cancel requested", jobs.ErrCanceled), 409, "job_canceled"},
		"invalidated":   {fmt.Errorf("%w: revision", jobs.ErrInputInvalidated), 422, "input_invalidated"},
		"vanished":      {jobs.ErrNotFound, 404, "job_not_found"},
		"transient":     {jobs.ErrRetryable, 503, "unavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			h.store.retryFn = func(string) (jobs.Job, error) { return jobs.Job{}, tc.err }
			rec := h.do("POST", "/v1/jobs/"+id+"/retry", clientToken, "", nil)
			if rec.Code != tc.want || errCode(t, rec) != tc.code {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
		})
	}
	h.store.retryFn = func(id string) (jobs.Job, error) {
		j := h.store.jobs[id]
		j.RetryCount, j.State = 1, jobs.StatePending
		return j, nil
	}
	rec := h.do("POST", "/v1/jobs/"+id+"/retry", clientToken, "", nil)
	var s jobSummary
	decode(t, rec, &s)
	if rec.Code != 202 || s.RetryCount != 1 {
		t.Fatalf("retry = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/jobs/"+id+"/retry", client2Token, "", nil); rec.Code != 404 {
		t.Fatalf("other principal retry = %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/jobs/"+id+"/cancel", client2Token, "", nil); rec.Code != 404 {
		t.Fatalf("other principal cancel = %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/jobs/"+id+"/cancel", clientToken, `{"force":true}`, nil); rec.Code != 400 || errCode(t, rec) != "unexpected_body" {
		t.Fatalf("cancel with body = %d %s", rec.Code, rec.Body)
	}

	// Cancel: 202, idempotent; admins may cancel any job.
	rec = h.do("POST", "/v1/jobs/"+id+"/cancel", adminToken, "", nil)
	s = jobSummary{}
	decode(t, rec, &s)
	if rec.Code != 202 || s.State != "canceled" || s.CancelRequestedAt == nil {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/jobs/"+id+"/cancel", clientToken, "", nil); rec.Code != 202 {
		t.Fatalf("repeated cancel = %d", rec.Code)
	}
	// A job that finished without cancellation cannot be canceled.
	done := h.create(clientToken, "k2")
	h.store.setJob(done, func(j *jobs.Job) { j.State = jobs.StateSucceeded })
	rec = h.do("POST", "/v1/jobs/"+done+"/cancel", clientToken, "", nil)
	if rec.Code != 409 || errCode(t, rec) != "job_finished" {
		t.Fatalf("cancel finished = %d %s", rec.Code, rec.Body)
	}
}

func TestHealthAndWorkers(t *testing.T) {
	h := newHarness(t, nil)
	rec := h.do("GET", "/health/ready", "", "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"ready"`) {
		t.Fatalf("ready = %d %s", rec.Code, rec.Body)
	}
	h.store.readyErr, h.store.readyFailing = errors.New("postgres: schema is not migrated: 4 pending"), "schema"
	rec = h.do("GET", "/health/ready", "", "", nil)
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), `{"status":"not_ready","failing":["schema"]}`) || strings.Contains(rec.Body.String(), "pending") {
		t.Fatalf("not migrated = %d %s", rec.Code, rec.Body)
	}
	h.store.readyErr, h.store.readyFailing = errors.New("dial tcp 10.0.0.1:5432: connection refused"), ""
	rec = h.do("GET", "/health/ready", "", "", nil)
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), `"failing":["postgres"]`) || strings.Contains(rec.Body.String(), "10.0.0.1") ||
		strings.Contains(rec.Body.String(), "database_unavailable") {
		t.Fatalf("db down = %d %s", rec.Code, rec.Body)
	}
	// Liveness does not depend on the database.
	if rec := h.do("GET", "/health/live", "", "", nil); rec.Code != 200 {
		t.Fatalf("live = %d", rec.Code)
	}
	// Job reads still work (the fake store is up), whatever readiness says.
	id := h.create(clientToken, "k")
	if rec := h.do("GET", "/v1/jobs/"+id, clientToken, "", nil); rec.Code != 200 {
		t.Fatalf("status read = %d", rec.Code)
	}

	started := h.store.base
	h.store.hbWorkers = []heartbeat.Worker{{
		Instance: heartbeat.Instance{InstanceID: "00000000-0000-4000-8000-0000000000aa", Role: "worker-embedding",
			Status: heartbeat.StatusReady, StaleAfter: 30 * time.Second, StartedAt: started, LastSeenAt: started.Add(time.Minute),
			Checks: []heartbeat.Check{{Name: "nats", Required: true, Status: "ok", Code: "ok", DurationMS: 3}}},
		LeaseOwner: "worker-embedding-00000000-0000-4000-8000-0000000000aa", ActiveSteps: 2,
		OldestStartedAt: &started, LeaseExpiresAt: ptr(started.Add(time.Minute))}}
	h.store.workers = []jobs.WorkerLease{{Owner: "worker-embedding-old-abc", ActiveSteps: 1,
		OldestStartedAt: h.store.base, LeaseExpiresAt: h.store.base.Add(time.Minute)}}
	rec = h.do("GET", "/v1/workers", adminToken, "", nil)
	var wb workersBody
	decode(t, rec, &wb)
	if rec.Code != 200 || wb.Source != "heartbeats" || len(wb.Workers) != 1 || wb.Workers[0].ActiveSteps != 2 ||
		wb.Workers[0].InstanceID != "00000000-0000-4000-8000-0000000000aa" || wb.Workers[0].Status != "ready" ||
		*wb.Workers[0].LeaseExpiresAt != "2026-12-06T09:01:00Z" || wb.Workers[0].LastSeenAt != "2026-12-06T09:01:00Z" ||
		len(wb.Workers[0].Checks) != 1 || len(wb.UnattributedLeases) != 1 || wb.UnattributedLeases[0].ActiveSteps != 1 || wb.API.Ready {
		t.Fatalf("workers = %d %s", rec.Code, rec.Body)
	}
	// An idle worker has no lease fields.
	h.store.hbWorkers[0].ActiveSteps, h.store.hbWorkers[0].OldestStartedAt, h.store.hbWorkers[0].LeaseExpiresAt = 0, nil, nil
	rec = h.do("GET", "/v1/workers", adminToken, "", nil)
	if rec.Code != 200 || strings.Count(rec.Body.String(), "lease_expires_at") != 1 || !strings.Contains(rec.Body.String(), `"active_steps":0`) {
		t.Fatalf("idle worker = %s", rec.Body)
	}
	h.store.hbErr = errors.New("dial tcp 10.0.0.1:5432: refused")
	rec = h.do("GET", "/v1/workers", adminToken, "", nil)
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "10.0.0.1") {
		t.Fatalf("workers store error = %d %s", rec.Code, rec.Body)
	}
}

func ptr[T any](v T) *T { return &v }

// GET /v1/system/health: admin only, per-role grouping and counts, overall
// status, bounded instances, no check details beyond fixed identifiers.
func TestSystemHealth(t *testing.T) {
	h := newHarness(t, nil)
	for _, tc := range []struct {
		token string
		code  int
	}{{"", 401}, {"wrong-token-0123456789abcdefghijklmnopqrstu", 401}, {clientToken, 403}} {
		rec := h.do("GET", "/v1/system/health", tc.token, "", nil)
		if rec.Code != tc.code {
			t.Fatalf("token %q = %d %s", tc.token, rec.Code, rec.Body)
		}
	}
	at := h.store.base
	inst := func(id, role string, st heartbeat.Status, stale bool) heartbeat.Instance {
		return heartbeat.Instance{InstanceID: id, Role: role, Status: st, Stale: stale, StaleAfter: 30 * time.Second,
			StartedAt: at, LastSeenAt: at, Checks: []heartbeat.Check{{Name: "postgres", Required: true, Status: "ok", Code: "ok"}}}
	}
	stopped := at.Add(time.Second)
	stoppedInst := inst("00000000-0000-4000-8000-000000000005", "outbox", heartbeat.StatusStopped, false)
	stoppedInst.StoppedAt = &stopped
	h.store.overview = heartbeat.Overview{At: at,
		Roles: []heartbeat.RoleSummary{{Role: "api", Ready: 1}, {Role: "coordinator", Ready: 1, Stale: 1},
			{Role: "outbox", Ready: 1, Stopped: 1}, {Role: "worker-embedding", Ready: 1}},
		Instances: []heartbeat.Instance{
			inst("00000000-0000-4000-8000-000000000001", "api", heartbeat.StatusReady, false),
			inst("00000000-0000-4000-8000-000000000002", "coordinator", heartbeat.StatusReady, false),
			inst("00000000-0000-4000-8000-000000000003", "coordinator", heartbeat.StatusReady, true),
			inst("00000000-0000-4000-8000-000000000004", "outbox", heartbeat.StatusReady, false),
			inst("00000000-0000-4000-8000-000000000006", "worker-embedding", heartbeat.StatusReady, false),
			stoppedInst,
		}}
	var b systemHealthBody
	rec := h.do("GET", "/v1/system/health", adminToken, "", nil)
	decode(t, rec, &b)
	if rec.Code != 200 || b.Status != "ok" || len(b.Roles) != 4 || b.Truncated || b.GeneratedAt != "2026-12-06T09:00:00Z" ||
		b.Roles[1].Role != "coordinator" || len(b.Roles[1].Instances) != 2 || !b.Roles[1].Instances[1].Stale ||
		b.Roles[1].StaleInstances != 1 || b.Roles[2].StoppedInstances != 1 || b.Roles[2].Instances[1].StoppedAt == nil ||
		b.API.Role != "api" || b.API.Status != "ready" || h.store.overviewLim != maxInstancesPerRole {
		t.Fatalf("system health = %d %s", rec.Code, rec.Body)
	}
	// A not ready instance degrades; a role without a fresh ready instance fails.
	h.store.overview.Roles[3] = heartbeat.RoleSummary{Role: "worker-embedding", Ready: 1, NotReady: 1}
	decode(t, h.do("GET", "/v1/system/health", adminToken, "", nil), &b)
	if b.Status != "degraded" || b.Roles[3].Status != "degraded" {
		t.Fatalf("degraded = %+v", b)
	}
	h.store.overview.Roles[2] = heartbeat.RoleSummary{Role: "outbox", NotReady: 1}
	decode(t, h.do("GET", "/v1/system/health", adminToken, "", nil), &b)
	if b.Status != "failing" || b.Roles[2].Status != "failing" {
		t.Fatalf("failing = %+v", b)
	}
	// Bounded per role: a role with many rows does not hide the others.
	many := []heartbeat.Instance{inst("00000000-0000-4000-8000-000000000001", "api", heartbeat.StatusReady, false)}
	for i := range maxInstancesPerRole + 5 {
		many = append(many, inst(fmt.Sprintf("00000000-0000-4000-8000-%012d", i+100), "worker-embedding", heartbeat.StatusReady, false))
	}
	many = append(many, inst("00000000-0000-4000-8000-000000000002", "coordinator", heartbeat.StatusReady, false))
	h.store.overview.Instances = many
	decode(t, h.do("GET", "/v1/system/health", adminToken, "", nil), &b)
	if !b.Truncated || len(b.Roles[3].Instances) != maxInstancesPerRole || !b.Roles[3].Truncated ||
		len(b.Roles[0].Instances) != 1 || b.Roles[0].Truncated || len(b.Roles[1].Instances) != 1 || h.store.overviewLim != maxInstancesPerRole {
		t.Fatalf("bounds: %+v", b)
	}
	// The API's own view names checks with fixed codes only.
	h.store.readyErr = errors.New("dial tcp 10.0.0.1:5432: connection refused")
	rec = h.do("GET", "/v1/system/health", adminToken, "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"code":"database_unavailable"`) || strings.Contains(rec.Body.String(), "10.0.0.1") ||
		strings.Contains(rec.Body.String(), "refused") {
		t.Fatalf("local view = %s", rec.Body)
	}
	h.store.hbErr = errors.New("dial tcp 10.0.0.1:5432: refused")
	rec = h.do("GET", "/v1/system/health", adminToken, "", nil)
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "10.0.0.1") {
		t.Fatalf("store error = %d %s", rec.Code, rec.Body)
	}
}

func TestRequestTimeoutAndPanic(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.RequestTimeout = 20 * time.Millisecond })
	id := h.create(clientToken, "k")
	h.store.getHook = func(ctx context.Context, _ string) error {
		<-ctx.Done() // a stuck database call
		return ctx.Err()
	}
	rec := h.do("GET", "/v1/jobs/"+id, clientToken, "", nil)
	if rec.Code != 503 || errCode(t, rec) != "timeout" {
		t.Fatalf("timeout = %d %s", rec.Code, rec.Body)
	}
	h.store.getHook = func(context.Context, string) error { panic("boom /secret/path") }
	rec = h.do("GET", "/v1/jobs/"+id, clientToken, "", nil)
	if rec.Code != 500 || errCode(t, rec) != "internal_error" || strings.Contains(rec.Body.String(), "secret") {
		t.Fatalf("panic = %d %s", rec.Code, rec.Body)
	}
}

var (
	metricLineRe = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\.)*",?)*\})? (-?[0-9.eE+-]+|\+Inf|NaN)$`)
	metaLineRe   = regexp.MustCompile(`^# (HELP|TYPE) ([a-zA-Z_:][a-zA-Z0-9_:]*) .+$`)
)

func TestMetricsExposition(t *testing.T) {
	h := newHarness(t, nil)
	id := h.create(clientToken, "k")
	h.do("GET", "/v1/jobs/"+id, clientToken, "", nil)
	h.do("GET", "/v1/jobs/22222222-2222-4222-8222-222222222222", clientToken, "", nil)
	h.do("GET", "/v1/workers", clientToken, "", nil)

	rec := h.do("GET", "/metrics", adminToken, "", nil)
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("metrics = %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	text := rec.Body.String()
	types := map[string]string{}
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if m := metaLineRe.FindStringSubmatch(line); m != nil {
			if m[1] == "TYPE" {
				types[m[2]] = strings.Fields(line)[3]
			}
			continue
		}
		m := metricLineRe.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("malformed exposition line %q", line)
		}
		family := m[1]
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			if types[strings.TrimSuffix(family, suffix)] == "histogram" {
				family = strings.TrimSuffix(family, suffix)
			}
		}
		if types[family] == "" {
			t.Fatalf("sample %q precedes its TYPE line", line)
		}
	}
	if uuidAnywhere.MatchString(text) {
		t.Fatal("metrics contain an ID")
	}
	for _, want := range []string{
		`booeluo_api_http_requests_total{code="202",method="POST",route="/v1/jobs"} 1`,
		`booeluo_api_http_requests_total{code="200",method="GET",route="/v1/jobs/{id}"} 1`,
		`booeluo_api_http_requests_total{code="404",method="GET",route="/v1/jobs/{id}"} 1`,
		`booeluo_api_http_requests_total{code="403",method="GET",route="/v1/workers"} 1`,
		`booeluo_api_http_request_duration_seconds_bucket{route="/v1/jobs",le="+Inf"} 1`,
		`booeluo_api_http_request_duration_seconds_count{route="/v1/jobs"} 1`,
		`booeluo_api_jobs_accepted_total 1`,
		`booeluo_api_sse_connections 0`,
		`booeluo_api_database_stats_up 1`,
		`booeluo_jobs{state="pending"} 2`,
		`booeluo_jobs{state="running"} 0`,
		`booeluo_outbox_pending 3`,
		`booeluo_outbox_oldest_pending_age_seconds 1.5`,
		`booeluo_worker_lease_owners 1`,
		"# TYPE booeluo_api_http_request_duration_seconds histogram",
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %q", want)
		}
	}

	// Statistics unavailable: process metrics are still served.
	h.store.statsErr = errors.New("db down")
	text = h.do("GET", "/metrics", adminToken, "", nil).Body.String()
	if !strings.Contains(text, "booeluo_api_database_stats_up 0\n") || strings.Contains(text, "booeluo_jobs{") {
		t.Fatalf("metrics without stats:\n%s", text)
	}
}

var uuidAnywhere = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

func TestLabelEscaping(t *testing.T) {
	if got := labelValue("a\"b\\c\nd"); got != `a\"b\\c\nd` {
		t.Fatalf("labelValue = %q", got)
	}
	m := newMetrics()
	m.observeRequest("r", "BREW", 418, time.Millisecond)
	var b strings.Builder
	if err := m.write(&b, nil); err != nil || !strings.Contains(b.String(), `method="other"`) {
		t.Fatalf("unknown method label: %v\n%s", err, b.String())
	}
}

// The stored job decides a replay before the asset is resolved again.
func TestCreateJobIdempotencyBeforeResolution(t *testing.T) {
	h := newHarness(t, nil)
	byKey := `{"source_key":"` + fixtureKey + `"}`
	key := map[string]string{"Idempotency-Key": "k"}
	rec := h.do("POST", "/v1/jobs", clientToken, byKey, key)
	var s jobSummary
	decode(t, rec, &s)
	if rec.Code != 202 {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	// The fixture got a new revision and was then deactivated: the same
	// body (and the original asset_id form) still replays.
	h.store.mu.Lock()
	a := h.store.assets[assetID]
	a.Revision = 2
	h.store.assets[assetID] = a
	h.store.mu.Unlock()
	for _, body := range []string{byKey, `{"asset_id":"` + assetID + `","asset_revision":1}`} {
		rec = h.do("POST", "/v1/jobs", clientToken, body, key)
		var again jobSummary
		decode(t, rec, &again)
		if rec.Code != 200 || again.ID != s.ID || rec.Header().Get("Idempotent-Replayed") != "true" {
			t.Fatalf("replay after new revision = %d %s", rec.Code, rec.Body)
		}
	}
	h.store.mu.Lock()
	a.Lifecycle, a.RevisionLifecycle = jobs.AssetDeleted, jobs.RevisionInvalidated
	h.store.assets[assetID] = a
	h.store.mu.Unlock()
	if rec := h.do("POST", "/v1/jobs", clientToken, byKey, key); rec.Code != 200 {
		t.Fatalf("replay after deactivation = %d %s", rec.Code, rec.Body)
	}
	// A different body under the key is 409, never 422.
	for _, body := range []string{`{"source_key":"images/none.ppm"}`,
		`{"asset_id":"22222222-2222-4222-8222-222222222222","asset_revision":1}`,
		`{"asset_id":"` + assetID + `","asset_revision":2}`} {
		rec = h.do("POST", "/v1/jobs", clientToken, body, key)
		if rec.Code != 409 || errCode(t, rec) != "idempotency_conflict" {
			t.Fatalf("%s = %d %s", body, rec.Code, rec.Body)
		}
	}
	// Without a stored job, an unknown fixture is 422.
	rec = h.do("POST", "/v1/jobs", clientToken, `{"source_key":"images/none.ppm"}`, map[string]string{"Idempotency-Key": "fresh"})
	if rec.Code != 422 {
		t.Fatalf("unknown fixture = %d", rec.Code)
	}
	// A failing lookup is never answered with 202.
	h.store.mu.Lock()
	h.store.findErr = jobs.ErrRetryable
	h.store.mu.Unlock()
	rec = h.do("POST", "/v1/jobs", clientToken, byKey, map[string]string{"Idempotency-Key": "k2"})
	if rec.Code != 503 || rec.Header().Get("Location") != "" {
		t.Fatalf("lookup failure = %d", rec.Code)
	}
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Access log lines carry the peer address (not X-Forwarded-For) and the
// route pattern; 401 and 403 are logged at info; no token material, path
// values or query strings are ever logged.
func TestAccessLogRemoteAddrAndAuthFailures(t *testing.T) {
	var buf syncBuffer
	h := newHarness(t, func(o *Options) {
		o.Logger = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	})
	const wrongToken = "wrong-token-SECRET-0123456789abcdefghijklmnop"
	send := func(method, target, auth string) int {
		req := httptest.NewRequest(method, target, nil)
		req.RemoteAddr = "192.0.2.10:40404"
		req.Header.Set("X-Forwarded-For", "203.0.113.99")
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		h.srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	cases := []struct {
		auth  string
		route string
		code  int
	}{
		{"", "/v1/jobs", 401},
		{"Bearer " + wrongToken, "/v1/jobs", 401},
		{"Basic " + wrongToken, "/v1/jobs", 401},
		{"Bearer " + clientToken, "/v1/workers", 403},
		{"Bearer " + clientToken, "/v1/jobs", 400}, // unknown query parameter
	}
	for _, c := range cases {
		if got := send("GET", c.route+"?q="+wrongToken, c.auth); got != c.code {
			t.Fatalf("%s %q = %d, want %d", c.route, c.auth, got, c.code)
		}
	}
	out := buf.String()
	for _, secret := range []string{wrongToken, clientToken, adminToken, "SECRET", "Bearer", "Basic", "203.0.113.99"} {
		if strings.Contains(out, secret) {
			t.Fatalf("log contains %q:\n%s", secret, out)
		}
	}
	var lines []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		if m["msg"] == "http request" {
			lines = append(lines, m)
		}
	}
	if len(lines) != len(cases) {
		t.Fatalf("access lines = %d, want %d:\n%s", len(lines), len(cases), out)
	}
	for i, m := range lines {
		if m["level"] != "INFO" || m["remote_addr"] != "192.0.2.10" || m["route"] != cases[i].route ||
			m["status"] != float64(cases[i].code) {
			t.Errorf("line %d = %v", i, m)
		}
	}
	if lines[3]["principal"] != "client" || lines[0]["principal"] != nil {
		t.Errorf("principal attribution: %v / %v", lines[3], lines[0])
	}
}
