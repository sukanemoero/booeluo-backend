package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

const regionID = "66666666-6666-4666-8666-666666666666"

type fakeRegions struct{ viewer knowledge.Viewer }

func sampleRegionSet() regions.Set {
	return regions.Set{ID: setID, Ref: content.RevisionRef{AssetID: assetID, Revision: 1}, ContractVersion: regions.ContractVersion,
		Detector: regions.DetectorInfo{ID: "synthetic-fixed.v1", Kind: regions.KindSynthetic, Version: "1"}, Outcome: jobs.BranchExpanded,
		Reason: "synthetic_fixed", Synthetic: true, Policy: regions.DefaultPolicy(),
		InputTransform: content.Transform{SourceWidth: 400, SourceHeight: 300, ExifOrientation: 1, OutputWidth: 400, OutputHeight: 300},
		Regions: []regions.Region{{ID: regionID, SetID: setID, Synthetic: true, Detection: regions.Detection{Key: "r01", Label: "other",
			Box: content.Rect{X: 1, Y: 2, W: 30, H: 40}, ScoreKind: evidence.ScoreNone},
			Output: &regions.Output{ArtifactID: candA, ObservationID: candB, EmbeddingStatus: regions.EmbeddingNotApproved}}}}
}

func (f *fakeRegions) RegionSets(_ context.Context, v knowledge.Viewer, id string, _, _ int) ([]regions.Set, error) {
	f.viewer = v
	if id != assetID {
		return nil, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	return []regions.Set{sampleRegionSet()}, nil
}

func (f *fakeRegions) RegionView(_ context.Context, v knowledge.Viewer, id string) (regions.Set, error) {
	f.viewer = v
	if id != regionID {
		return regions.Set{}, fmt.Errorf("%w: region", jobs.ErrNotFound)
	}
	return sampleRegionSet(), nil
}

func (f *fakeRegions) ComparisonRuns(_ context.Context, v knowledge.Viewer, _ string, _ int) ([]comparison.Run, int, error) {
	f.viewer = v
	c := 0.7
	return []comparison.Run{{ID: runID, Origin: comparison.ImageRef{AssetID: assetID, Revision: 1}, Outcome: jobs.BranchExpanded, MaxPairs: 4,
		Pairs: []comparison.PairView{{Pair: comparison.Pair{ID: candA, Key: "p01", A: comparison.ImageRef{AssetID: assetID, Revision: 1},
			B: comparison.ImageRef{AssetID: candB, Revision: 1}}, State: "judged", Judgments: []comparison.Judgment{
			{Dimension: comparison.DimCharacter, Verdict: comparison.LikelySame, ModelVerdict: comparison.LikelySame, Confidence: &c},
			{Dimension: comparison.DimWork, Verdict: comparison.Inconclusive, ModelVerdict: comparison.LikelySame, Adjustment: "no_work_specific_support"}},
			Evidence: []comparison.Evidence{{Dimension: comparison.DimCharacter, Relation: comparison.Supporting, Cue: "hair", Image: "both"}},
			Dropped:  comparison.EvidenceDrop{Duplicates: 15}},
			{Pair: comparison.Pair{ID: candB, Key: "p02", A: comparison.ImageRef{AssetID: assetID, Revision: 1},
				B: comparison.ImageRef{AssetID: candA, Revision: 1}}, State: comparison.StateRefused,
				Reason: comparison.ReasonTransferNotApproved}}}}, 1, nil
}

func (f *fakeRegions) ComparisonPair(_ context.Context, v knowledge.Viewer, id string) (comparison.PairView, error) {
	f.viewer = v
	return comparison.PairView{}, fmt.Errorf("%w: pair", jobs.ErrNotFound)
}

func (f *fakeRegions) TransferApproval(_ context.Context, v knowledge.Viewer, id string) (transfer.Approval, error) {
	f.viewer = v
	return transfer.Approval{AssetID: id, Scope: transfer.ScopeExternalModel, ApprovedBy: "client", ApprovedAt: time.Unix(0, 0)}, nil
}

func newRegionHarness(t *testing.T, r RegionService) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	opts := testOptions()
	opts.Now = h.clock.Now
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store,
		Heartbeats: h.store, Regions: r}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h
}

func TestRegionRoutes(t *testing.T) {
	if rec := newHarness(t, nil).do("GET", "/v1/assets/"+assetID+"/regions", clientToken, "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("not enabled: %d", rec.Code)
	}
	f := &fakeRegions{}
	h := newRegionHarness(t, f)
	if rec := h.do("GET", "/v1/assets/"+assetID+"/regions", "", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	rec := h.do("GET", "/v1/assets/"+assetID+"/regions?revision=1&limit=5", clientToken, "", nil)
	if rec.Code != http.StatusOK || f.viewer.Admin || f.viewer.Principal == "" {
		t.Fatalf("%d %s %+v", rec.Code, rec.Body, f.viewer)
	}
	var body struct {
		RegionSets []regionSetView `json:"region_sets"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body.RegionSets) != 1 {
		t.Fatal(err)
	}
	s := body.RegionSets[0]
	if !s.Synthetic || s.Detected || s.Regions[0].Box.W != 30 || s.Regions[0].Output.EmbeddingStatus != "skipped_transfer_not_approved" {
		t.Fatalf("%+v", s)
	}
	for _, q := range []string{"?limit=21", "?revision=0", "?foo=1"} {
		if rec := h.do("GET", "/v1/assets/"+assetID+"/regions"+q, clientToken, "", nil); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: %d", q, rec.Code)
		}
	}
	if rec := h.do("GET", "/v1/regions/"+regionID, clientToken, "", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"region_set"`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/regions/"+candA, clientToken, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown region: %d", rec.Code)
	}
	rec = h.do("GET", "/v1/assets/"+assetID+"/comparisons", clientToken, "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"hidden_pairs":1`) ||
		!strings.Contains(rec.Body.String(), `"model_verdict":"likely_same"`) || !strings.Contains(rec.Body.String(), `"untrusted_notes":true`) ||
		!strings.Contains(rec.Body.String(), `"score_kind":"model_confidence_uncalibrated"`) ||
		!strings.Contains(rec.Body.String(), `"evidence_dropped":{"duplicates":15,"over_cap":0}`) ||
		!strings.Contains(rec.Body.String(), `"state":"refused","reason":"transfer_not_approved"`) ||
		strings.Count(rec.Body.String(), `"evidence_dropped"`) != 1 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/comparisons/pairs/"+candA, clientToken, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("pair: %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/assets/"+assetID+"/transfer-approval", clientToken, "", nil); rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), `"active":true`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/regions/"+regionID, clientToken, "", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("read only: %d", rec.Code)
	}
}
