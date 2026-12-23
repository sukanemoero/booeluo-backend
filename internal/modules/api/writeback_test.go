package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

const propID = "22222222-2222-4222-8222-222222222222"

type fakeWriteback struct {
	decideErr error
	lastBy    string
	lastF     writeback.ProposalFilter
}

func (f *fakeWriteback) prop() writeback.Proposal {
	return writeback.Proposal{ID: propID, Post: writeback.PostKey{Instance: "moe", PostID: 7}, AssetID: assetID,
		Domain: writeback.DomainSemantic, Op: writeback.OpAdd, Tag: "sky", State: writeback.StateProposed,
		CreatedAt: time.Unix(0, 0), UpdatedAt: time.Unix(0, 0)}
}
func (f *fakeWriteback) Status(context.Context) (writeback.Status, error) {
	return writeback.Status{Mode: writeback.ModeReview, Policy: writeback.DefaultPolicy(),
		Stats: writeback.Stats{ByState: map[writeback.State]int{writeback.StateProposed: 2}}}, nil
}
func (f *fakeWriteback) Proposals(_ context.Context, fl writeback.ProposalFilter) ([]writeback.Proposal, error) {
	f.lastF = fl
	return []writeback.Proposal{f.prop()}, nil
}
func (f *fakeWriteback) Proposal(_ context.Context, id string) (writeback.Proposal, error) {
	if id != propID {
		return writeback.Proposal{}, writeback.ErrNotFound
	}
	return f.prop(), nil
}
func (f *fakeWriteback) PlanAsset(context.Context, string) (writeback.PlanOutcome, error) {
	return writeback.PlanOutcome{}, writeback.ErrNotEligible
}
func (f *fakeWriteback) Decide(_ context.Context, _ string, approve bool, by, _ string) (writeback.Proposal, error) {
	f.lastBy = by
	if f.decideErr != nil {
		return writeback.Proposal{}, f.decideErr
	}
	p := f.prop()
	p.State = writeback.StateRejected
	if approve {
		p.State = writeback.StateApproved
	}
	return p, nil
}
func (f *fakeWriteback) Export(_ context.Context, w io.Writer, format string, _ writeback.ProposalFilter) (int, error) {
	_, _ = io.WriteString(w, "id,tag\n")
	return 0, nil
}
func (f *fakeWriteback) Run(context.Context, int) (writeback.RunReport, error) {
	return writeback.RunReport{}, writeback.ErrCapabilityUnverified
}
func (f *fakeWriteback) Reconcile(context.Context, writeback.PostKey, int) (writeback.ReconcileReport, writeback.PostKey, error) {
	return writeback.ReconcileReport{Settled: 1}, writeback.PostKey{}, nil
}
func (f *fakeWriteback) Incidents(context.Context, bool, int) ([]writeback.Incident, error) {
	return nil, nil
}
func (f *fakeWriteback) ResolveIncident(context.Context, string, string, string) (writeback.Incident, error) {
	return writeback.Incident{}, writeback.ErrConflict
}

type fakeLifecycle struct{}

func (fakeLifecycle) Overview(context.Context) (lifecycle.Overview, error) {
	return lifecycle.Overview{ByStatus: map[lifecycle.Status]int{lifecycle.StatusActive: 3}}, nil
}
func (fakeLifecycle) Asset(context.Context, string) (lifecycle.AssetView, error) {
	return lifecycle.AssetView{}, lifecycle.ErrNotFound
}
func (fakeLifecycle) Scan(context.Context) (lifecycle.ScanReport, error) {
	return lifecycle.ScanReport{ScanID: "s", State: lifecycle.ScanAbortedHealthGate}, lifecycle.ErrConflict
}
func (fakeLifecycle) RecordIntent(context.Context, string, string, string) (lifecycle.Intent, *lifecycle.DeletionResult, error) {
	return lifecycle.Intent{ID: "i", State: "requested"}, nil, nil
}
func (fakeLifecycle) CancelIntent(context.Context, string, string) error {
	return lifecycle.ErrNotFound
}
func (fakeLifecycle) ConfirmDeletion(context.Context, string, string) (lifecycle.DeletionResult, error) {
	return lifecycle.DeletionResult{}, lifecycle.ErrConflict
}

func newWritebackHarness(t *testing.T, wb WritebackService, lc LifecycleService) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	opts := testOptions()
	opts.Now = h.clock.Now
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store,
		Heartbeats: h.store, Writeback: wb, Lifecycle: lc}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h
}

func TestWritebackRoutesNotEnabledAndAdminOnly(t *testing.T) {
	h := newHarness(t, nil)
	for _, p := range []string{"/v1/writeback/status", "/v1/lifecycle/status"} {
		if rec := h.do("GET", p, adminToken, "", nil); rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != "not_enabled" {
			t.Fatalf("%s: %d %s", p, rec.Code, rec.Body)
		}
	}
	h = newWritebackHarness(t, &fakeWriteback{}, fakeLifecycle{})
	for _, r := range writebackRouteTable {
		path := strings.ReplaceAll(r.pattern, "{id}", assetID)
		if rec := h.do(r.method, path, clientToken, "", nil); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s as client: %d", r.method, path, rec.Code)
		}
		if rec := h.do(r.method, path, "", "", nil); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s anonymous: %d", r.method, path, rec.Code)
		}
	}
}

func TestWritebackHandlers(t *testing.T) {
	f := &fakeWriteback{}
	h := newWritebackHarness(t, f, fakeLifecycle{})
	rec := h.do("GET", "/v1/writeback/status", adminToken, "", nil)
	var st map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &st)
	if rec.Code != 200 || st["mode"] != "review" || st["proposals_by_state"].(map[string]any)["proposed"] != 2.0 {
		t.Fatalf("status %d %s", rec.Code, rec.Body)
	}
	rec = h.do("GET", "/v1/writeback/proposals?state=proposed,approved&limit=1", adminToken, "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"next_after":"`+propID) || len(f.lastF.States) != 2 {
		t.Fatalf("list %d %s", rec.Code, rec.Body)
	}
	for _, bad := range []string{"state=bogus", "limit=0", "after=x", "zzz=1"} {
		if rec := h.do("GET", "/v1/writeback/proposals?"+bad, adminToken, "", nil); rec.Code != 400 {
			t.Errorf("%s: %d", bad, rec.Code)
		}
	}
	if rec := h.do("GET", "/v1/writeback/proposals/"+assetID, adminToken, "", nil); rec.Code != 404 {
		t.Fatalf("unknown proposal %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/writeback/proposals/nope", adminToken, "", nil); rec.Code != 404 {
		t.Fatalf("malformed id %d", rec.Code)
	}
	rec = h.do("POST", "/v1/writeback/proposals/"+propID+"/approve", adminToken, "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"state":"approved"`) || f.lastBy != "admin" {
		t.Fatalf("approve %d %s by %q", rec.Code, rec.Body, f.lastBy)
	}
	rec = h.do("POST", "/v1/writeback/proposals/"+propID+"/reject", adminToken, `{"note":"wrong"}`, nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"state":"rejected"`) {
		t.Fatalf("reject %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/writeback/proposals/"+propID+"/reject", adminToken, `{"bogus":1}`, nil); rec.Code != 400 {
		t.Fatalf("unknown field %d", rec.Code)
	}
	f.decideErr = writeback.ErrDisabled
	if rec := h.do("POST", "/v1/writeback/proposals/"+propID+"/approve", adminToken, "", nil); rec.Code != 409 || errCode(t, rec) != "writeback_disabled" {
		t.Fatalf("disabled %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/assets/"+assetID+"/writeback/plan", adminToken, "", nil); rec.Code != 409 || errCode(t, rec) != "not_eligible" {
		t.Fatalf("plan %d %s", rec.Code, rec.Body)
	}
	rec = h.do("GET", "/v1/writeback/export?format=csv", adminToken, "", nil)
	if rec.Code != 200 || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/csv") ||
		!strings.Contains(rec.Header().Get("Content-Disposition"), ".csv") || rec.Body.String() != "id,tag\n" {
		t.Fatalf("export %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	if rec := h.do("GET", "/v1/writeback/export?format=xml", adminToken, "", nil); rec.Code != 400 {
		t.Fatalf("export format %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/writeback/run", adminToken, `{"limit":5}`, nil); rec.Code != 409 || errCode(t, rec) != "capability_unverified" {
		t.Fatalf("run %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/writeback/run", adminToken, `{"limit":9999}`, nil); rec.Code != 400 {
		t.Fatalf("run limit %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/writeback/reconcile", adminToken, "", nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), `"settled":1`) {
		t.Fatalf("reconcile %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/writeback/incidents?open=false", adminToken, "", nil); rec.Code != 200 || rec.Body.String() == "" {
		t.Fatalf("incidents %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/writeback/incidents/"+propID+"/resolve", adminToken, "", nil); rec.Code != 409 {
		t.Fatalf("resolve %d", rec.Code)
	}
}

func TestLifecycleHandlers(t *testing.T) {
	h := newWritebackHarness(t, nil, fakeLifecycle{})
	if rec := h.do("GET", "/v1/writeback/status", adminToken, "", nil); rec.Code != 503 {
		t.Fatalf("writeback nil %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/lifecycle/status", adminToken, "", nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), `"active":3`) {
		t.Fatalf("status %d %s", rec.Code, rec.Body)
	}
	// An aborted scan is a normal report, not an error.
	if rec := h.do("POST", "/v1/lifecycle/scan", adminToken, "", nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), "aborted_health_gate") {
		t.Fatalf("scan %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/assets/"+assetID+"/lifecycle", adminToken, "", nil); rec.Code != 404 {
		t.Fatalf("asset %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/assets/"+assetID+"/deletion-intent", adminToken, `{"reason":"dup"}`, nil); rec.Code != 201 {
		t.Fatalf("intent %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("DELETE", "/v1/assets/"+assetID+"/deletion-intent", adminToken, "", nil); rec.Code != 404 {
		t.Fatalf("cancel %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/assets/"+assetID+"/lifecycle/confirm-deletion", adminToken, "", nil); rec.Code != 409 {
		t.Fatalf("confirm %d", rec.Code)
	}
}
