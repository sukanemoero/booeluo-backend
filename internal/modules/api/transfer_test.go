package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

type fakeTransfers struct {
	approved map[string]bool
	viewers  []knowledge.Viewer
	notes    []string
}

func (f *fakeTransfers) Approve(_ context.Context, v knowledge.Viewer, id, note string) (transfer.Approval, bool, error) {
	f.viewers = append(f.viewers, v)
	f.notes = append(f.notes, note)
	if id == candB {
		return transfer.Approval{}, false, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	created := !f.approved[id]
	f.approved[id] = true
	return transfer.Approval{AssetID: id, Scope: transfer.ScopeExternalModel, ApprovedBy: v.Principal, ApprovedAt: time.Unix(0, 0), Note: note},
		created, nil
}

func (f *fakeTransfers) Revoke(_ context.Context, v knowledge.Viewer, id string) (transfer.Approval, error) {
	if !f.approved[id] {
		return transfer.Approval{}, fmt.Errorf("%w: active transfer approval", jobs.ErrNotFound)
	}
	delete(f.approved, id)
	now := time.Unix(1, 0)
	return transfer.Approval{AssetID: id, Scope: transfer.ScopeExternalModel, ApprovedBy: "client", RevokedBy: v.Principal, RevokedAt: &now}, nil
}

type fakeAnalysis struct {
	calls    int
	err      error
	admin    bool
	bindings jobs.SemanticBindings
}

func (f *fakeAnalysis) CreateAnalysisRefresh(_ context.Context, principal string, admin bool, id, key, _ string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	f.calls++
	f.admin = admin
	f.bindings = b
	if f.err != nil {
		return jobs.Job{}, false, f.err
	}
	return jobs.Job{ID: "77777777-7777-4777-8777-777777777777", State: jobs.StatePending, PlanVersion: jobs.P2SemanticV3RefreshPlanVersion, AssetID: id, AssetRevision: 1,
		Principal: principal, IdempotencyKey: key}, true, nil
}

func newTransferHarness(t *testing.T, tr TransferService, an AnalysisService) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	opts := testOptions()
	opts.Now = h.clock.Now
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store,
		Heartbeats: h.store, Transfers: tr, Analysis: an}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h
}

func TestTransferApprovalRoutes(t *testing.T) {
	if rec := newHarness(t, nil).do("POST", "/v1/assets/"+assetID+"/transfer-approval", clientToken, "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("not enabled: %d", rec.Code)
	}
	f := &fakeTransfers{approved: map[string]bool{}}
	h := newTransferHarness(t, f, nil)
	rec := h.do("POST", "/v1/assets/"+assetID+"/transfer-approval", clientToken, `{"note":"ok"}`, nil)
	if rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"active":true`) || f.viewers[0].Admin || f.notes[0] != "ok" {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/assets/"+assetID+"/transfer-approval", clientToken, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("again: %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/assets/"+candB+"/transfer-approval", clientToken, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("invisible: %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/assets/not-a-uuid/transfer-approval", clientToken, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("bad id: %d", rec.Code)
	}
	rec = h.do("DELETE", "/v1/assets/"+assetID+"/transfer-approval", clientToken, "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"active":false`) {
		t.Fatalf("revoke: %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("DELETE", "/v1/assets/"+assetID+"/transfer-approval", clientToken, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("revoke twice: %d", rec.Code)
	}

	// Admin bulk approval of specific asset IDs.
	body := `{"asset_ids":["` + assetID + `","` + candA + `","` + candB + `"],"note":"live run"}`
	if rec := h.do("POST", "/v1/admin/transfer-approvals", clientToken, body, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("client bulk: %d", rec.Code)
	}
	rec = h.do("POST", "/v1/admin/transfer-approvals", adminToken, body, nil)
	var out struct {
		Results []bulkApprovalResult `json:"results"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &out) != nil || len(out.Results) != 3 ||
		out.Results[0].Status != "approved" || out.Results[1].Status != "approved" || out.Results[2].Status != "not_found" {
		t.Fatalf("bulk: %d %s", rec.Code, rec.Body)
	}
	if !f.viewers[len(f.viewers)-1].Admin {
		t.Fatal("bulk approval must run as admin")
	}
	for _, bad := range []string{`{"asset_ids":[]}`, `{"asset_ids":["x"]}`, `{"asset_ids":["` + assetID + `","` + assetID + `"]}`, `{}`} {
		if rec := h.do("POST", "/v1/admin/transfer-approvals", adminToken, bad, nil); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: %d", bad, rec.Code)
		}
	}
}

func TestAnalysisRefreshRoute(t *testing.T) {
	an := &fakeAnalysis{}
	h := newTransferHarness(t, nil, an)
	if rec := h.do("POST", "/v1/assets/"+assetID+"/analysis/refresh", clientToken, "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("no key: %d %s", rec.Code, rec.Body)
	}
	key := map[string]string{"Idempotency-Key": "k-1"}
	rec := h.do("POST", "/v1/assets/"+assetID+"/analysis/refresh", clientToken, "", key)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), jobs.P2SemanticV3RefreshPlanVersion) || an.admin {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	an.err = fmt.Errorf("%w: asset", jobs.ErrQuarantined)
	if rec := h.do("POST", "/v1/assets/"+assetID+"/analysis/refresh", clientToken, "", key); rec.Code != http.StatusConflict ||
		!strings.Contains(rec.Body.String(), "asset_quarantined") {
		t.Fatalf("quarantined: %d %s", rec.Code, rec.Body)
	}
	an.err = fmt.Errorf("%w: asset", jobs.ErrNotFound)
	if rec := h.do("POST", "/v1/assets/"+assetID+"/analysis/refresh", clientToken, "", key); rec.Code != http.StatusNotFound {
		t.Fatalf("not found: %d", rec.Code)
	}
	if rec := newHarness(t, nil).do("POST", "/v1/assets/"+assetID+"/analysis/refresh", clientToken, "", key); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("not enabled: %d", rec.Code)
	}
}

// TestUploadExternalTransferApproval: ?external_transfer=approve grants
// the new asset's approval as the uploader before the response; without a
// transfer service the parameter is refused before anything is staged.
func TestUploadExternalTransferApproval(t *testing.T) {
	img := pngBytes(t, 4, 3)
	h, fs := storageHarness(t, newFakeStorage(), nil)
	if rec := h.uploadTo(p1Path+"&external_transfer=approve", clientToken, "x-0", "image/png", img); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("not enabled: %d %s", rec.Code, rec.Body)
	}
	if files, _, _, _ := fs.state(); files != 0 {
		t.Fatalf("staged %d files", files)
	}
	f := &fakeTransfers{approved: map[string]bool{}}
	h, _ = storageHarness(t, newFakeStorage(), nil)
	h.srv.st.Transfers = f
	if rec := h.uploadTo(p1Path+"&external_transfer=yes", clientToken, "x-1", "image/png", img); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad value: %d", rec.Code)
	}
	rec := h.uploadTo(p1Path+"&external_transfer=approve", clientToken, "x-2", "image/png", img)
	var resp uploadResponse
	decode(t, rec, &resp)
	if rec.Code != http.StatusAccepted || resp.ExternalTransfer != "approved" || !f.approved[resp.Asset.ID] || f.viewers[0].Principal != "client" {
		t.Fatalf("%d %+v", rec.Code, resp)
	}
	rec = h.uploadTo(p1Path, clientToken, "x-3", "image/png", pngBytes(t, 3, 3))
	var plain uploadResponse
	decode(t, rec, &plain)
	if rec.Code != http.StatusAccepted || plain.ExternalTransfer != "" || len(f.viewers) != 1 {
		t.Fatalf("no approval requested: %d %+v", rec.Code, plain)
	}
}
