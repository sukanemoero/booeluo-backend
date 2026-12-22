package postgres

import (
	"crypto/sha256"
	"errors"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
)

// p2-semantic-v3 upload and the region/comparison refresh of an already
// stored asset: idempotency, one non-terminal refresh per revision,
// ownership, storage and quarantine rules; the refresh runs verify_stored
// first and then both S4 branches.
func TestIntegrationAnalysisRefresh(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	data := "v3-image-bytes"
	ps := NewProfileStore(f.pool)
	for _, p := range []jobs.Profile{
		{ID: jobs.P2VisionProfileID, Capability: jobs.CapabilityVision},
		{ID: jobs.P2EmbeddingProfileID, Capability: jobs.CapabilityEmbedding, Dimension: 4},
		{ID: jobs.P2CompareProfileID, Capability: jobs.CapabilityComparison},
		{ID: jobs.P2DetectProfileID, Capability: jobs.CapabilityDetection},
	} {
		p.Provider, p.Model, p.ModelRevision, p.PreprocessingFingerprint, p.Connection, p.ContractVersion =
			"openrouter", "m/"+p.ID, "unpinned", "remote-whole-1536", "openrouter", "v1"
		if _, err := ps.Register(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	up, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/v3.png", data), func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P2SemanticV3Plan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "POST/v1/uploads",
			IdempotencyKey: "v3", AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-v3")))
	})
	if err != nil || !created || up.PlanVersion != jobs.P2SemanticV3PlanVersion {
		t.Fatalf("create v3 upload: %v %v %+v", created, err, up)
	}
	// Not stored yet: refused before any job is created.
	if _, _, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r0", "", jobs.SemanticBindings{}); !errors.Is(err, metadata.ErrNotStored) {
		t.Fatalf("refresh before storage: %v", err)
	}
	r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: up}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P1IngestionStep}) {
		t.Fatalf("queue = %v", got)
	}
	l := r.claimQueued(t, r.static(t, jobs.P1IngestionStep))
	op, _, err := f.store.Open(ctx, l, storageInput(up, data))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, 91)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(91, data)); err != nil {
		t.Fatal(err)
	}

	// Another owner cannot see the asset; the owner and an admin can.
	if _, _, err := f.jobs.CreateAnalysisRefresh(ctx, "client2", false, up.AssetID, "x", "", jobs.SemanticBindings{}); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("other owner: %v", err)
	}
	ref, created, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r1", "0b9e3d2a-4f1c-4a8e-9d7b-2c6f1e5a3b90", jobs.SemanticBindings{})
	if err != nil || !created || ref.PlanVersion != jobs.P2SemanticV3RefreshPlanVersion || ref.AssetRevision != 1 {
		t.Fatalf("refresh: %v %v %+v", created, err, ref)
	}
	again, created, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r1", "", jobs.SemanticBindings{})
	if err != nil || created || again.ID != ref.ID {
		t.Fatalf("replay: %v %v %s", created, err, again.ID)
	}
	// The replay is compared under the job's own plan: other configured
	// bindings do not turn it into a conflict, nor rebind the job.
	rebound := jobs.SemanticBindings{Detect: "other-detect-v1", Compare: "other-compare-v1"}
	again, created, err = f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r1", "", rebound)
	if err != nil || created || again.ID != ref.ID || string(again.Plan) != string(ref.Plan) {
		t.Fatalf("replay under other bindings: %v %v %s", created, err, again.ID)
	}
	if _, _, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r1", "", jobs.SemanticBindings{Detect: "other-detect-v1"}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("unbound comparison: %v", err)
	}
	other, created, err := f.jobs.CreateAnalysisRefresh(ctx, "client", false, up.AssetID, "r2", "", jobs.SemanticBindings{})
	if err != nil || created || other.ID != ref.ID {
		t.Fatalf("second refresh while one is running: %v %v %s", created, err, other.ID)
	}

	// The refresh runs verify_stored, then the region and comparison
	// branches (no vision dependency).
	rr := &branchRun{fixture: f.fixture, sched: r.sched, job: ref}
	q := rr.queueDue(t)
	if !slices.Contains(q, jobs.P2VerifyStoredStep) || slices.Contains(q, jobs.P2RegionDetectStep) || slices.Contains(q, jobs.P2CompareSelectStep) {
		t.Fatalf("first refresh queue = %v", q)
	}
	if _, err := f.steps.CompleteVerifyStored(ctx, rr.claimQueued(t, rr.static(t, jobs.P2VerifyStoredStep))); err != nil {
		t.Fatal(err)
	}
	q = rr.queueDue(t)
	if !slices.Contains(q, jobs.P2RegionDetectStep) || !slices.Contains(q, jobs.P2CompareSelectStep) {
		t.Fatalf("branch queue = %v", q)
	}

	// Quarantined: a new refresh is denied.
	if _, err := f.pool.Exec(ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status, quarantined)
		VALUES ($1, 1, $2, 91, 'changed', true)`, up.AssetID, string(testInstance)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.jobs.CreateAnalysisRefresh(ctx, "admin", true, up.AssetID, "r3", "", jobs.SemanticBindings{}); !errors.Is(err, jobs.ErrQuarantined) {
		t.Fatalf("quarantined: %v", err)
	}
}
