package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// p2-semantic-v1 end to end at the store level: storage, verify_stored and
// the analysis branches with optional failures (other teams' workers are
// simulated through the generic result API).
func TestIntegrationP2SemanticPlan(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	data := "p2-image-bytes"
	j, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/p2.png", data), func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P2SemanticPlan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "POST/v1/uploads",
			IdempotencyKey: "p2", AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-p2")))
	})
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: j}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P1IngestionStep}) {
		t.Fatalf("queue = %v", got)
	}
	ing := r.static(t, jobs.P1IngestionStep)
	// verify_stored before storage completes: not stored (data integrity
	// for the handler pre-check).
	if _, err := f.steps.StoredRevisionOf(ctx, j); !errors.Is(err, ErrNotStored) {
		t.Fatalf("pre-storage = %v", err)
	}
	l := r.claimQueued(t, ing)
	in := storageInput(j, data)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, 77)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(77, data)); err != nil {
		t.Fatal(err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P1MetadataStep, jobs.P2VerifyStoredStep}) {
		t.Fatalf("queue after storage = %v", got)
	}
	vs := r.static(t, jobs.P2VerifyStoredStep)
	sr, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, vs))
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte(data))
	if sr.Ref.StoredSHA256 != want || sr.Ref.Generation != j.AssetGeneration || sr.BooruPostID == "" {
		t.Fatalf("stored revision = %+v", sr)
	}
	res, err := f.steps.Result(ctx, vs.ID)
	var out map[string]any
	if err != nil || json.Unmarshal(res.Result, &out) != nil || out["stored_sha256"] != hex.EncodeToString(want[:]) {
		t.Fatalf("verify_stored result = %s, %v", res.Result, err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2AttributesStep, jobs.P2EmbedImageStep, jobs.P2VisionStep}) {
		t.Fatalf("branch queue = %v", got)
	}
	r.complete(t, r.static(t, jobs.P2AttributesStep), StepResult{Output: json.RawMessage(`{"measurement_id":"m1"}`)})
	r.fail(t, r.static(t, jobs.P2VisionStep), jobs.Failure{Category: jobs.CategoryPermanent, Code: "provider_auth",
		Message: "blocked", Class: jobs.ClassBlockedAuthPaymentConfig})
	r.complete(t, r.static(t, jobs.P2EmbedImageStep), StepResult{})
	// snapshot still waits for the optional metadata step.
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2IndexStep}) {
		t.Fatalf("queue = %v", got)
	}
	r.fail(t, r.static(t, jobs.P1MetadataStep), jobs.Failure{Category: jobs.CategoryPermanent, Code: "post_missing",
		Message: "gone", Class: jobs.ClassInvalidInput})
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2SnapshotStep}) {
		t.Fatalf("queue = %v", got)
	}
	r.fail(t, r.static(t, jobs.P2IndexStep), jobs.Failure{Category: jobs.CategoryPermanent, Code: "space_missing",
		Message: "no space", Class: jobs.ClassUnsupportedCapability})
	r.complete(t, r.static(t, jobs.P2SnapshotStep), StepResult{Output: json.RawMessage(`{"snapshot_version":1}`)})
	if st := r.jobState(t); st != jobs.StateSucceeded {
		t.Fatalf("job = %s", st)
	}
	missing := jobs.MissingEvidence(r.all(t))
	slices.Sort(missing)
	if !slices.Equal(missing, []string{jobs.P2IndexStep, jobs.P1MetadataStep, jobs.P2VisionStep}) {
		t.Fatalf("missing = %v", missing)
	}
}

func storageInput(j jobs.Job, data string) storage.Input {
	return storage.Input{AssetID: j.AssetID, AssetRevision: 1, Instance: testInstance,
		UploadSHA256: sha256.Sum256([]byte(data)), UploadSize: int64(len(data)), MediaType: "image/png"}
}
