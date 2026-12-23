package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/events"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
)

// Runtime S2 views: step runtime fields, partial results, blocked reasons,
// fan-out manifests, failure history, and non-job stream SSE with a
// retention reset.

type runtimeSnap struct {
	State           string   `json:"state"`
	Partial         bool     `json:"partial"`
	MissingEvidence []string `json:"missing_evidence"`
	Progress        struct {
		Completed      int  `json:"completed"`
		Known          int  `json:"known"`
		ExpansionFinal bool `json:"expansion_final"`
	} `json:"progress"`
	Branches []struct {
		Step       string `json:"step"`
		Outcome    string `json:"outcome"`
		ChildCount int    `json:"child_count"`
	} `json:"branches"`
	Failures *struct {
		Href string `json:"href"`
	} `json:"failures"`
	Steps []struct {
		ID        string  `json:"id"`
		Name      string  `json:"name"`
		State     string  `json:"state"`
		Optional  bool    `json:"optional"`
		BranchKey *string `json:"branch_key"`
		FanInOf   *string `json:"fan_in_of"`
		Blocked   *struct {
			Reason string   `json:"reason"`
			Steps  []string `json:"steps"`
		} `json:"blocked"`
		Error *struct {
			Code  string `json:"code"`
			Class string `json:"class"`
		} `json:"error"`
	} `json:"steps"`
}

func (e *env) runtimeSnap(id string) runtimeSnap {
	e.t.Helper()
	r := e.do("GET", "/v1/jobs/"+id, itClient, "", nil)
	if r.code != 200 {
		e.t.Fatalf("get = %d %s", r.code, r.body)
	}
	var s runtimeSnap
	if err := json.Unmarshal(r.body, &s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func TestIntegrationRuntimeJobViews(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	plan := jobs.Plan{Version: "t-views-v1", Steps: []jobs.StepSpec{
		{Name: "base", MaxAttempts: 2},
		{Name: "region", DependsOn: []string{"base"}, MaxAttempts: 2,
			FanOut: &jobs.FanOutSpec{Kind: jobs.BranchRegion, MaxChildren: 3, ChildrenOptional: true,
				Child: jobs.ChildTemplate{Name: "crop", MaxAttempts: 2}}},
		{Name: "extra", DependsOn: []string{"base"}, MaxAttempts: 1, Optional: true},
		{Name: "merge", DependsOn: []string{"region"}, OptionalDependsOn: []string{"extra"}, FanIn: "region", MaxAttempts: 2},
	}}
	nj, err := plan.NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: "views",
		AssetID: e.asset.ID, AssetRevision: e.asset.Revision})
	if err != nil {
		t.Fatal(err)
	}
	js := postgres.NewJobStore(e.pool)
	j, _, err := js.Create(ctx, nj)
	if err != nil {
		t.Fatal(err)
	}
	sched := postgres.NewSchedulerStore(e.pool)
	steps := postgres.NewStepStore(e.pool)
	queueClaim := func(name string) jobs.Lease {
		t.Helper()
		if _, err := sched.QueueDue(ctx, 50); err != nil {
			t.Fatal(err)
		}
		all, _ := js.Steps(ctx, j.ID)
		for _, s := range all {
			if s.Name == name && s.State == jobs.StateQueued {
				l, err := steps.Claim(ctx, jobs.ClaimRequest{StepID: s.ID, DispatchGeneration: s.DispatchGeneration, Owner: "w", Lease: time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				return l
			}
		}
		t.Fatalf("no queued %s", name)
		return jobs.Lease{}
	}
	s := e.runtimeSnap(j.ID)
	if s.Progress.Known != 4 || s.Progress.ExpansionFinal || s.Partial {
		t.Fatalf("initial = %+v", s)
	}
	for _, st := range s.Steps {
		if st.Name == "merge" && (st.Blocked == nil || st.Blocked.Reason != "waiting_for_dependency" || st.FanInOf == nil) {
			t.Fatalf("merge blocked = %+v", st.Blocked)
		}
	}
	if _, err := steps.CompleteStep(ctx, queueClaim("base"), postgres.StepResult{}); err != nil {
		t.Fatal(err)
	}
	if _, err := steps.Fail(ctx, queueClaim("extra"), jobs.Failure{Category: jobs.CategoryPermanent, Code: "refused",
		Message: "provider refused", Class: jobs.ClassUnsupportedCapability}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := steps.CompleteStep(ctx, queueClaim("region"), postgres.StepResult{Branch: &postgres.BranchDecision{
		Outcome: jobs.BranchExpanded, Children: []jobs.BranchChild{{Key: "r1"}, {Key: "r2"}}}}); err != nil {
		t.Fatal(err)
	}
	s = e.runtimeSnap(j.ID)
	if !s.Partial || len(s.MissingEvidence) != 1 || s.MissingEvidence[0] != "extra" || !s.Progress.ExpansionFinal ||
		s.Progress.Known != 6 || len(s.Branches) != 1 || s.Branches[0].ChildCount != 2 || s.Failures == nil {
		t.Fatalf("after expansion = %+v", s)
	}
	for _, st := range s.Steps {
		switch {
		case st.Name == "merge" && (st.Blocked == nil || st.Blocked.Reason != "waiting_for_children"):
			t.Fatalf("merge blocked = %+v", st.Blocked)
		case st.Name == "extra" && (st.Error == nil || st.Error.Class != "unsupported_capability" || !st.Optional):
			t.Fatalf("extra = %+v", st)
		case st.Name == "crop" && st.BranchKey == nil:
			t.Fatal("child without branch key")
		}
	}
	// Failure history: visible to the owner, not to another client.
	r := e.do("GET", s.Failures.Href, itClient, "", nil)
	var fl struct {
		Items []struct {
			Code, Class, Category, NextAction, Source, TraceID, Message string
		} `json:"items"`
		NextAfter *int64 `json:"next_after"`
	}
	if r.code != 200 || json.Unmarshal(r.body, &fl) != nil || len(fl.Items) != 1 || fl.Items[0].Class != "unsupported_capability" {
		t.Fatalf("failures = %d %s", r.code, r.body)
	}
	if !strings.Contains(string(r.body), `"next_action":"operator_action"`) || !strings.Contains(string(r.body), `"source":"extra"`) {
		t.Fatalf("failure view = %s", r.body)
	}
	if r := e.do("GET", s.Failures.Href, itOther, "", nil); r.code != 404 {
		t.Fatalf("other client = %d", r.code)
	}
	if r := e.do("GET", s.Failures.Href+"?limit=0", itClient, "", nil); r.code != 400 {
		t.Fatalf("bad limit = %d", r.code)
	}
	// The job ends succeeded with partial results.
	for range 2 {
		if _, err := steps.CompleteStep(ctx, queueClaim("crop"), postgres.StepResult{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := steps.CompleteStep(ctx, queueClaim("merge"), postgres.StepResult{}); err != nil {
		t.Fatal(err)
	}
	if s = e.runtimeSnap(j.ID); s.State != "succeeded" || !s.Partial || s.Progress.Completed != 6 {
		t.Fatalf("final = %+v", s)
	}
}

func TestIntegrationStreamEventsSSE(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	ses := postgres.NewStreamEventStore(e.pool)
	_, ts := newServerWith(t, e.pool, func(st *api.Stores) { st.Streams = ses }, nil)
	appendN := func(n int) {
		for i := 0; i < n; i++ {
			if _, err := ses.Append(ctx, events.Event{Stream: "backends", Type: "backend.status", SubjectKind: events.SubjectBackend,
				SubjectID: "ai", Payload: json.RawMessage(`{"up":` + strconv.FormatBool(i%2 == 0) + `}`)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	appendN(5)
	open := func(token, lastID string) *http.Response {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		t.Cleanup(cancel)
		req, _ := http.NewRequestWithContext(cctx, "GET", ts.URL+"/v1/streams/backends/events", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		if lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	if r := open(itClient, ""); r.StatusCode != 403 {
		t.Fatalf("client = %d", r.StatusCode)
	}
	resp := open(itAdmin, "2")
	if resp.StatusCode != 200 {
		t.Fatalf("admin = %d", resp.StatusCode)
	}
	evs := readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.id == 5 })
	if len(evs) != 3 || evs[0].id != 3 || evs[0].event != "backend.status" || !strings.Contains(evs[0].data, `"subject_id":"ai"`) {
		t.Fatalf("resume = %+v", evs)
	}
	// Retention removes 1..4: a cursor of 1 gets events_expired with the
	// first retained position, then continues.
	if _, err := e.pool.Exec(ctx, `UPDATE stream_events SET created_at = now() - interval '2 days' WHERE stream = 'backends' AND seq <= 4`); err == nil {
		t.Fatal("stream events must be immutable")
	}
	n, err := ses.Retain(ctx, "backends", time.Now().Add(time.Hour), 4)
	if err != nil || n != 4 {
		t.Fatalf("retain = %d, %v", n, err)
	}
	appendN(1)
	resp = open(itAdmin, "1")
	evs = readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.id == 6 })
	if len(evs) < 2 || evs[0].event != "reset" || !strings.Contains(evs[0].data, `"reason":"events_expired"`) ||
		!strings.Contains(evs[0].data, `"resume_from":4`) || evs[1].id != 5 {
		t.Fatalf("expired = %+v", evs)
	}
	// Cursor ahead and unknown streams.
	resp = open(itAdmin, "99")
	evs = readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.event == "reset" })
	if len(evs) != 1 || !strings.Contains(evs[0].data, "cursor_ahead") {
		t.Fatalf("ahead = %+v", evs)
	}
	if r := open(itAdmin, ""); r.StatusCode != 200 {
		t.Fatal(r.StatusCode)
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/v1/streams/nope/events", nil)
	req.Header.Set("Authorization", "Bearer "+itAdmin)
	if r, err := ts.Client().Do(req); err != nil || r.StatusCode != 404 {
		t.Fatalf("unknown stream = %v %v", r, err)
	}
}
