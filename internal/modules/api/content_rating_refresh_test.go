package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

type fakeRatingRefresh struct{ fakeAnalysis }

func (f *fakeRatingRefresh) CreateContentRatingRefresh(ctx context.Context, principal string, admin bool, id, key, trace string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	job, created, err := f.CreateAnalysisRefresh(ctx, principal, admin, id, key, trace, b)
	job.PlanVersion = jobs.P2ContentRatingRefreshPlanVersion
	return job, created, err
}

func TestContentRatingRefreshRoute(t *testing.T) {
	f := &fakeRatingRefresh{}
	h := newTransferHarness(t, nil, f)
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{Vision: "rating-vision-v3", Semantic: "sem-v1", Enriched: "mixed-v1"}
	path := "/v1/assets/" + assetID + "/analysis/refresh?plan=" + jobs.P2ContentRatingRefreshPlanVersion
	key := map[string]string{"Idempotency-Key": "rating-refresh-1"}
	rec := h.do("POST", path, clientToken, "", key)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), jobs.P2ContentRatingRefreshPlanVersion) || f.bindings != h.srv.opts.SemanticBindings || f.calls != 1 {
		t.Fatalf("refresh %d %s bindings=%+v", rec.Code, rec.Body, f.bindings)
	}
	f.err = jobs.ErrContentRatingRefreshBusy
	if rec = h.do("POST", path, clientToken, "", key); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "analysis_refresh_in_progress") {
		t.Fatalf("busy %d %s", rec.Code, rec.Body)
	}
	if rec = newTransferHarness(t, nil, &fakeAnalysis{}).do("POST", path, clientToken, "", key); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("old store %d %s", rec.Code, rec.Body)
	}
	h.srv.opts.PlanAvailable = func(string) (bool, string) { return false, "content rating disabled" }
	before := f.calls
	if rec = h.do("POST", path, clientToken, "", key); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "plan_unavailable") || f.calls != before {
		t.Fatalf("disabled %d %s", rec.Code, rec.Body)
	}
}
