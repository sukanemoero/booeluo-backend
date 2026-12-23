package postgres

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

// Store-level acceptance using the existing disposable PostgreSQL harness.
// Real scheduler, leases, evidence fusion, snapshot and representation commits;
// fixture measurements/model observations/vectors, no decoder, NATS or provider.
func TestIntegrationContentRatingRefreshLifecycle(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	upload, _ := f.storeV2(t, "rating-lifecycle", "synthetic-stored-bytes", 41)
	asset := upload.AssetID
	owner := knowledge.Viewer{Principal: "client"}
	sem := NewSemanticStore(f.pool)
	ref, err := sem.StoredRevision(ctx, owner, asset, 1)
	if err != nil {
		t.Fatal(err)
	}
	fusion, err := semantic.New(sem, semantic.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	profiles := NewProfileStore(f.pool)
	vision := jobs.Profile{ID: "rating-fixture-vision-v3", Capability: jobs.CapabilityVision, Provider: "openrouter", Model: "fixture/vision", ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536", Connection: "openrouter", ContractVersion: "v3"}
	rep := jobs.Profile{ID: "rating-fixture-semantic", Capability: jobs.CapabilityEmbedding, Provider: "openrouter", Model: "fixture/embedding", ModelRevision: "unpinned", Dimension: 4, PreprocessingFingerprint: "remote-whole-1536", Connection: "openrouter", ContractVersion: "v1"}
	visual := rep
	visual.ID = "rating-fixture-visual"
	for _, p := range []jobs.Profile{vision, rep, visual} {
		if _, err := profiles.Register(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	vs := NewVectorStore(f.pool)
	for _, entry := range []struct {
		id      string
		profile string
		scope   vectors.InputScope
	}{
		{"rating-semantic-space", rep.ID, vectors.ScopeText},
		{"rating-visual-space", visual.ID, vectors.ScopeFull},
	} {
		sp := vectors.Space{ID: entry.id, Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone}
		if _, err := vs.CreateSpace(ctx, sp); err != nil {
			t.Fatal(err)
		}
		if _, err := vs.AddMember(ctx, vectors.Member{SpaceID: sp.ID, ProfileID: entry.profile, Role: vectors.RoleBoth, Scopes: []vectors.InputScope{entry.scope}}); err != nil {
			t.Fatal(err)
		}
	}
	visualID, created, err := vs.ImportEmbedding(ctx, vectors.Embedding{SpaceID: "rating-visual-space", ProfileID: visual.ID,
		Input: vectors.Input{Scope: vectors.ScopeFull, Source: &ref}, Vector: []float32{1, 0, 0, 0}})
	if err != nil || !created {
		t.Fatalf("visual seed: %v %v", created, err)
	}

	bindings := jobs.SemanticBindings{Vision: vision.ID, Semantic: rep.ID}
	m := coreattr.Measurement{Source: ref, AlgorithmVersion: "luma.v1", ExifOrientation: 1, OrientedWidth: 100, OrientedHeight: 300,
		AspectNum: 1, AspectDen: 3, AspectRatio: 1.0 / 3.0, Orientation: coreattr.Portrait, AlphaMode: coreattr.AlphaOpaque,
		OpaqueFraction: 1, Color: coreattr.ColorSRGB, Brightness: &coreattr.Brightness{Mean: 0.01, Median: 0.01, P05: 0, P95: 0.03, StdDev: 0.01}}
	cls := coreattr.Classification{PolicyVersion: "attributes-policy.v1-provisional", Brightness: coreattr.Dark,
		Orientation: coreattr.Portrait, TechnicalTags: []string{"tech_portrait", "tech_dark"}}
	var previous knowledge.SnapshotView
	var previousVector vectors.Embedding
	var previousVectorID string
	for _, tc := range []struct {
		key, rating, raw string
		category         bool
	}{
		{"rating-round-1", "questionable", `{"rating":"questionable","categories":["adult_content"]}`, true},
		{"rating-round-2", "general", `{"rating":"general","categories":[]}`, false},
	} {
		j, created, err := f.jobs.CreateContentRatingRefresh(ctx, "client", false, asset, tc.key, "", bindings)
		if err != nil || !created {
			t.Fatalf("refresh %s: created=%v err=%v", tc.key, created, err)
		}
		r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: j}
		r.queueDue(t)
		stored, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep)))
		if err != nil || stored.Ref != ref {
			t.Fatalf("verify stored %s: %+v %v", tc.key, stored, err)
		}
		r.queueDue(t)
		if _, err := NewAttributesStore(f.pool).Complete(ctx, r.claimQueued(t, r.static(t, jobs.P2AttributesStep)), coreattr.Result{Measurement: m, Classification: cls}); err != nil {
			t.Fatal(err)
		}
		r.queueDue(t)
		if st := r.static(t, jobs.P2SnapshotStep); st.State != jobs.StatePending {
			t.Fatalf("snapshot ran before vision: %+v", st)
		}
		summary, categories := contentrating.Decode([]byte(tc.raw))
		ob := func(kind evidence.Kind, value []byte) LinkedObservation {
			return LinkedObservation{Observation: evidence.Observation{Subject: ref, Kind: kind, SourceKind: evidence.SourceModel,
				SourceRef: vision.ID, RequestRef: tc.key, Value: value, ScoreKind: evidence.ScoreNone}}
		}
		classification, err := json.Marshal(map[string]any{"domain": "general", "medium": "illustration", "subjects": []string{"other"}, "composition": "single_scene", "nsfw": summary})
		if err != nil {
			t.Fatal(err)
		}
		observations := []LinkedObservation{ob(evidence.KindClassification, classification), ob(evidence.KindTag, []byte(`{"tag":"blue_sky","namespace":"general","origin":"vision"}`))}
		for _, category := range categories {
			raw, err := json.Marshal(map[string]string{"tag": category, "namespace": "general", "origin": "content_rating"})
			if err != nil {
				t.Fatal(err)
			}
			observations = append(observations, ob(evidence.KindTag, raw))
		}
		if err := sem.CompleteObservations(ctx, r.claimQueued(t, r.static(t, jobs.P2VisionStep)), observations); err != nil {
			t.Fatal(err)
		}
		r.queueDue(t)
		if st := r.static(t, jobs.P2EmbedSemanticStep); st.State != jobs.StatePending {
			t.Fatalf("representation ran before snapshot: %+v", st)
		}
		lease := r.claimQueued(t, r.static(t, jobs.P2SnapshotStep))
		result, err := fusion.RebuildFenced(ctx, lease, ref)
		if err != nil || !result.Changed || result.Snapshot.Version != previous.Version+1 || result.Snapshot.PreviousID != previous.ID {
			t.Fatalf("snapshot %s: %+v %v", tc.key, result, err)
		}
		if _, err := f.steps.CompleteStep(ctx, lease, StepResult{}); err != nil {
			t.Fatal(err)
		}
		var c semantic.Content
		if err := json.Unmarshal(result.Snapshot.Content, &c); err != nil || c.NSFW == nil || c.NSFW.Rating != tc.rating || c.NSFW.AnalysisState != "succeeded" {
			t.Fatalf("snapshot rating %s: %+v %v", tc.key, c.NSFW, err)
		}
		found := false
		for _, tag := range c.TagCandidates {
			if tag.Tag == "adult_content" && tag.State == semantic.StateModelUnscored {
				found = true
			}
		}
		if found != tc.category {
			t.Fatalf("candidate tag presence %s: %v", tc.key, found)
		}
		for _, tag := range c.Tags {
			if tag.Tag == "adult_content" {
				t.Fatal("unscored category became an adopted tag")
			}
		}
		doc, err := embedding.RepresentationText("semantic", result.Snapshot.Content)
		if err != nil || strings.Contains(doc, "adult content") != tc.category || !strings.Contains(doc, "blue sky") {
			t.Fatalf("semantic document %s: %q %v", tc.key, doc, err)
		}
		links, err := NewViewStore(f.pool).Links(ctx, owner, string(testInstance), []int64{41})
		if err != nil || links[41].NSFW == nil || links[41].NSFW.Summary != c.NSFW.Summary ||
			!slices.Equal(links[41].NSFW.Categories, c.NSFW.Categories) ||
			slices.Contains(c.NSFW.Categories, "adult_content") != tc.category {
			t.Fatalf("metadata projection %s: %+v %v", tc.key, links, err)
		}
		r.queueDue(t)
		embedStep := r.static(t, jobs.P2EmbedSemanticStep)
		el := r.claimQueued(t, embedStep)
		if previousVectorID != "" {
			if !slices.Equal(result.InvalidatedEmbeddings, []string{previousVectorID}) {
				t.Fatalf("invalidated vectors: %v, want %s", result.InvalidatedEmbeddings, previousVectorID)
			}
			if err := vs.CompleteVectors(ctx, el, []vectors.Embedding{previousVector}); !errors.Is(err, jobs.ErrInputInvalidated) {
				t.Fatalf("stale snapshot vector accepted: %v", err)
			}
			var lifecycle string
			if err := f.pool.QueryRow(ctx, `SELECT lifecycle FROM embedding_vectors WHERE id=$1`, previousVectorID).Scan(&lifecycle); err != nil || lifecycle != "invalidated" {
				t.Fatalf("old vector lifecycle %q %v", lifecycle, err)
			}
		}
		e := vectors.Embedding{SpaceID: "rating-semantic-space", ProfileID: rep.ID, Vector: []float32{0, 1, 0, 0},
			Input: vectors.Input{Scope: vectors.ScopeText, Source: &ref, SnapshotID: result.Snapshot.ID, TextDigest: sha256.Sum256([]byte(doc)), TextKind: vectors.TextSnapshot}}
		if previousVectorID != "" && previousVector.Input.TextDigest == e.Input.TextDigest {
			t.Fatal("rating evidence change did not change semantic input digest")
		}
		if err := vs.CompleteVectors(ctx, el, []vectors.Embedding{e}); err != nil {
			t.Fatal(err)
		}
		var id, lifecycle string
		if err := f.pool.QueryRow(ctx, `SELECT id::text,lifecycle FROM embedding_vectors WHERE step_id=$1 AND semantic_snapshot_id=$2`, embedStep.ID, result.Snapshot.ID).Scan(&id, &lifecycle); err != nil || lifecycle != "active" {
			t.Fatalf("new vector not active %q %v", lifecycle, err)
		}
		if st := r.jobState(t); st != jobs.StateSucceeded {
			t.Fatalf("refresh %s ended in %s", tc.key, st)
		}
		previous, previousVector, previousVectorID = result.Snapshot, e, id
	}
	// A required vision failure on a later refresh must not retire the last
	// good snapshot or its current vector. Settle failed dependencies without
	// executing the snapshot or representation workers.
	j, created, err := f.jobs.CreateContentRatingRefresh(ctx, "client", false, asset, "rating-round-refused", "", bindings)
	if err != nil || !created {
		t.Fatalf("failed-refresh admission: %v %v", created, err)
	}
	r := &branchRun{fixture: f.fixture, sched: NewSchedulerStore(f.pool), job: j}
	r.queueDue(t)
	if _, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep))); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	if _, err := NewAttributesStore(f.pool).Complete(ctx, r.claimQueued(t, r.static(t, jobs.P2AttributesStep)), coreattr.Result{Measurement: m, Classification: cls}); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	r.fail(t, r.static(t, jobs.P2VisionStep), permanent)
	for i := 0; i < 4; i++ {
		r.settle(t)
		r.queueDue(t)
	}
	if st := r.jobState(t); st != jobs.StateFailed {
		t.Fatalf("refused refresh state: %s", st)
	}
	if latest, err := sem.CurrentSnapshot(ctx, owner, asset, 1); err != nil || latest.ID != previous.ID {
		t.Fatalf("failed refresh changed snapshot: %+v %v", latest, err)
	}
	var lifecycle string
	if err := f.pool.QueryRow(ctx, `SELECT lifecycle FROM embedding_vectors WHERE id=$1`, previousVectorID).Scan(&lifecycle); err != nil || lifecycle != "active" {
		t.Fatalf("failed refresh invalidated last good vector: %q %v", lifecycle, err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT lifecycle FROM embedding_vectors WHERE id=$1`, visualID).Scan(&lifecycle); err != nil || lifecycle != "active" {
		t.Fatalf("unrelated visual vector changed: %q %v", lifecycle, err)
	}
	if n := countP2(t, f.storageFixture, `SELECT count(*) FROM observations WHERE asset_id=$1 AND value->>'origin'='content_rating'`, asset); n != 1 {
		t.Fatalf("historical rating evidence lost: %d", n)
	}
}
