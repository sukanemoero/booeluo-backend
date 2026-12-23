package postgres

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// p2-semantic-v2 through the fenced C1 committers: observations and the
// whole-image vector are written with the step completion in one
// transaction; a stale lease or a foreign subject writes nothing.
func TestIntegrationP2V2Committers(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	ps := NewProfileStore(f.pool)
	vis := jobs.Profile{ID: jobs.P2VisionProfileID, Capability: jobs.CapabilityVision, Provider: "openrouter", Model: "m/v",
		ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536", Connection: "openrouter", ContractVersion: "v1"}
	emb := jobs.Profile{ID: jobs.P2EmbeddingProfileID, Capability: jobs.CapabilityEmbedding, Provider: "openrouter", Model: "m/e",
		ModelRevision: "unpinned", Dimension: 4, PreprocessingFingerprint: "remote-whole-1536", Connection: "openrouter", ContractVersion: "v1"}
	for _, p := range []jobs.Profile{vis, emb} {
		if _, err := ps.Register(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	vs := NewVectorStore(f.pool)
	sp := vectors.Space{ID: jobs.P2VisualSpaceID, Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone}
	if _, err := vs.CreateSpace(ctx, sp); err != nil {
		t.Fatal(err)
	}
	if _, err := vs.AddMember(ctx, vectors.Member{SpaceID: sp.ID, ProfileID: emb.ID, Role: vectors.RoleBoth,
		Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}); err != nil {
		t.Fatal(err)
	}

	data := "p2v2-image-bytes"
	j, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/p2v2.png", data), func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P2SemanticV2Plan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "POST/v1/uploads",
			IdempotencyKey: "p2v2", AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-p2v2")))
	})
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: j}
	r.queueDue(t)
	l := r.claimQueued(t, r.static(t, jobs.P1IngestionStep))
	op, _, err := f.store.Open(ctx, l, storageInput(j, data))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, 78)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(78, data)); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	sr, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep)))
	if err != nil {
		t.Fatal(err)
	}
	ref := sr.Ref
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2AttributesStep}) {
		t.Fatalf("v2 queue after verify = %v (vision/embed wait for attributes)", got)
	}
	// attributes: measurement + technical tag observations (C1 finding 3)
	// + completion in one transaction.
	al := r.claimQueued(t, r.static(t, jobs.P2AttributesStep))
	m := coreattr.Measurement{Source: ref, AlgorithmVersion: "luma.v1", ExifOrientation: 1, OrientedWidth: 100, OrientedHeight: 300,
		AspectNum: 1, AspectDen: 3, AspectRatio: 1.0 / 3.0, Orientation: coreattr.Portrait, AlphaMode: coreattr.AlphaOpaque,
		OpaqueFraction: 1, Color: coreattr.ColorSRGB, Brightness: &coreattr.Brightness{Mean: 0.01, Median: 0.01, P05: 0, P95: 0.03, StdDev: 0.01}}
	cls := coreattr.Classification{PolicyVersion: "attributes-policy.v1-provisional", Brightness: coreattr.Dark,
		Orientation: coreattr.Portrait, TechnicalTags: []string{"tech_portrait", "tech_dark"}}
	if _, err := NewAttributesStore(f.pool).Complete(ctx, al, coreattr.Result{Measurement: m, Classification: cls}); err != nil {
		t.Fatal(err)
	}
	type techObs struct{ Tag, Basis, Policy, SourceKind, ScoreKind string }
	rows, err := f.pool.Query(ctx, `SELECT value ->> 'tag', value ->> 'basis', source_ref, source_kind, score_kind
		FROM observations WHERE asset_id = $1 AND kind = 'technical_tag' AND (value ->> 'proposal_only')::boolean ORDER BY value ->> 'tag'`, j.AssetID)
	if err != nil {
		t.Fatal(err)
	}
	var tobs []techObs
	for rows.Next() {
		var x techObs
		if err := rows.Scan(&x.Tag, &x.Basis, &x.Policy, &x.SourceKind, &x.ScoreKind); err != nil {
			t.Fatal(err)
		}
		tobs = append(tobs, x)
	}
	want := []techObs{{"tech_dark", "policy", cls.PolicyVersion, "computed", "none"}, {"tech_portrait", "measured", cls.PolicyVersion, "computed", "none"}}
	if !slices.Equal(tobs, want) {
		t.Fatalf("technical tag observations = %+v", tobs)
	}
	// Re-recording the same classification adds nothing (idempotent).
	if err := WithTx(ctx, f.pool, func(tx pgx.Tx) error {
		n, err := insertTechnicalTagObservations(ctx, tx, al, j, m, cls)
		if err == nil && n != 0 {
			t.Errorf("replay wrote %d observations", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2EmbedImageStep, jobs.P2VisionStep}) {
		t.Fatalf("queue = %v", got)
	}
	visStep := r.static(t, jobs.P2VisionStep)
	if visStep.ProfileID != vis.ID {
		t.Fatalf("vision profile binding %q", visStep.ProfileID)
	}

	// Vision: observations + completion in one transaction.
	sem := NewSemanticStore(f.pool)
	obs := func(kind evidence.Kind, v string) LinkedObservation {
		return LinkedObservation{Observation: evidence.Observation{Subject: ref, Kind: kind, SourceKind: evidence.SourceModel,
			SourceRef: vis.ID, Value: json.RawMessage(v), ScoreKind: evidence.ScoreNone}}
	}
	vl := r.claimQueued(t, visStep)
	stale := vl
	stale.FencingToken++
	in := []LinkedObservation{obs(evidence.KindCaption, `{"caption":"a red umbrella","untrusted_text":true}`),
		obs(evidence.KindTag, `{"tag":"umbrella","namespace":"general","origin":"vision"}`)}
	if err := sem.CompleteObservations(ctx, stale, in); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("stale lease = %v", err)
	}
	foreign := obs(evidence.KindTag, `{"tag":"x","namespace":"general","origin":"vision"}`)
	foreign.Observation.Subject.Revision = 2
	if err := sem.CompleteObservations(ctx, vl, append(in, foreign)); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("foreign subject = %v", err)
	}
	if n := countP2(t, f, `SELECT count(*) FROM observations WHERE asset_id = $1 AND kind <> 'technical_tag'`, j.AssetID); n != 0 {
		t.Fatalf("rejected commits wrote %d observations", n)
	}
	if err := sem.CompleteObservations(ctx, vl, in); err != nil {
		t.Fatal(err)
	}
	if n := countP2(t, f, `SELECT count(*) FROM observations WHERE asset_id = $1 AND step_id = $2`, j.AssetID, visStep.ID); n != 2 {
		t.Fatalf("observations = %d", n)
	}
	if st := r.step(t, visStep.ID); st.State != jobs.StateSucceeded {
		t.Fatalf("vision step = %s", st.State)
	}

	// embed_image: vector + completion; JobStepVector resolves it.
	embStep := r.static(t, jobs.P2EmbedImageStep)
	el := r.claimQueued(t, embStep)
	e := vectors.Embedding{SpaceID: sp.ID, ProfileID: emb.ID, Input: vectors.Input{Scope: vectors.ScopeFull, Source: &ref},
		Vector: []float32{0.1, 0.2, 0.3, 0.4}}
	if _, err := vs.JobStepVector(ctx, j, jobs.P2EmbedImageStep); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("vector before commit = %v", err)
	}
	if err := vs.CompleteVector(ctx, el, e); err != nil {
		t.Fatal(err)
	}
	sv, err := vs.JobStepVector(ctx, j, jobs.P2EmbedImageStep)
	if err != nil || sv.SpaceID != sp.ID {
		t.Fatalf("step vector = %+v %v", sv, err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2IndexStep}) {
		t.Fatalf("queue = %v", got)
	}
	r.complete(t, r.static(t, jobs.P2IndexStep), StepResult{Output: json.RawMessage(`{"vector_id":"` + sv.VectorID + `"}`)})
	r.fail(t, r.static(t, jobs.P1MetadataStep), jobs.Failure{Category: jobs.CategoryPermanent, Code: "post_missing",
		Message: "gone", Class: jobs.ClassInvalidInput})
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2SnapshotStep}) {
		t.Fatalf("queue = %v", got)
	}
	r.complete(t, r.static(t, jobs.P2SnapshotStep), StepResult{})
	if st := r.jobState(t); st != jobs.StateSucceeded {
		t.Fatalf("job = %s", st)
	}
}

func countP2(t *testing.T, f *storageFixture, q string, args ...any) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(testCtx(t), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
