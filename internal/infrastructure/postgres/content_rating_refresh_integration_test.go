package postgres

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// No external provider calls: exercise real admission, plan pinning,
// refresh mutual exclusion and the first fenced verify_stored step.
func TestIntegrationContentRatingRefreshAdmission(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	up, _ := f.storeV2(t, "rating-refresh", "stored-bytes", 41)
	profile := jobs.Profile{ID: "rating-vision-v3", Capability: jobs.CapabilityVision, Provider: "openrouter", Model: "m/vision", ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536", Connection: "openrouter", ContractVersion: "v3"}
	if _, err := NewProfileStore(f.pool).Register(ctx, profile); err != nil {
		t.Fatal(err)
	}
	b := jobs.SemanticBindings{Vision: profile.ID}
	if _, _, err := f.jobs.CreateContentRatingRefresh(ctx, "other", false, up.AssetID, "other-key", "", b); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("owner scope %v", err)
	}
	ref, created, err := f.jobs.CreateContentRatingRefresh(ctx, "client", false, up.AssetID, "rating-key", "", b)
	if err != nil || !created || ref.PlanVersion != jobs.P2ContentRatingRefreshPlanVersion || ref.AssetRevision != 1 {
		t.Fatalf("refresh %+v %v %v", ref, created, err)
	}
	p, err := jobs.BoundPlan(ref)
	if err != nil || jobs.BindingsOf(p) != b {
		t.Fatalf("bound %+v %v", p, err)
	}
	again, created, err := f.jobs.CreateContentRatingRefresh(ctx, "client", false, up.AssetID, "rating-key", "", jobs.SemanticBindings{Vision: "another-vision"})
	if err != nil || created || again.ID != ref.ID || string(again.Plan) != string(ref.Plan) {
		t.Fatalf("replay %+v %v %v", again, created, err)
	}
	again, created, err = f.jobs.CreateContentRatingRefresh(ctx, "client", false, up.AssetID, "another-key", "", b)
	if err != nil || created || again.ID != ref.ID {
		t.Fatalf("coalesce %+v %v %v", again, created, err)
	}
	if _, _, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "region-key", "", jobs.DefaultSemanticBindings()); !errors.Is(err, jobs.ErrContentRatingRefreshBusy) {
		t.Fatalf("overlapping refresh %v", err)
	}
	r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: ref}
	r.queueDue(t)
	if _, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep))); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	if st := r.static(t, jobs.P2AttributesStep); st.State != jobs.StateQueued {
		t.Fatalf("attributes not queued: %+v", st)
	}
	if st := r.static(t, jobs.P2VisionStep); st.State != jobs.StatePending {
		t.Fatalf("vision ran before attributes: %+v", st)
	}
	if st := r.static(t, jobs.P2SnapshotStep); st.State != jobs.StatePending {
		t.Fatalf("snapshot ran before vision: %+v", st)
	}
}
