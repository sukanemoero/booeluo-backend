package knowledgesvc_test

import (
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// Uses the existing isolated-schema pgvector harness. It is skipped unless
// BOOELUO_TEST_POSTGRES_DSN is configured; no provider request is made.
// This also exercises migration 0028 by importing snapshot-bound text.
func TestMultiTextSnapshotVisibilityAndPersistedScopes(t *testing.T) {
	e := newEnv(t)
	a, b, c := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client")
	other := e.seedAsset("client2")
	e.vector("s4", "emb-both", a, vectors.ScopeFull, "", 1, 0, 0, 0)
	e.vector("s4", "emb-both", b, vectors.ScopeFull, "", 0.8, 0.2, 0, 0)
	e.vector("s4", "emb-both", other, vectors.ScopeFull, "", 1, 0, 0, 0)
	for i, ref := range []content.RevisionRef{b, c, other} {
		e.observe(ref, evidence.KindTag, evidence.SourceModel, map[string]string{"tag": "cat"}, evidence.ScoreModelConfidence, f64(0.95))
		r, err := e.facade.RebuildSnapshot(e.ctx, admin, ref.AssetID, 0)
		if err != nil {
			t.Fatal(err)
		}
		vec := []float32{1, 0, 0, 0}
		if i == 1 {
			vec = []float32{0.8, 0.2, 0, 0}
		}
		_, _, err = e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4b", ProfileID: "emb-other", Vector: vec,
			Input: vectors.Input{Scope: vectors.ScopeText, Source: &ref, SnapshotID: r.Snapshot.ID, TextDigest: sha256.Sum256([]byte("cat")), TextKind: vectors.TextSnapshot}})
		if err != nil {
			t.Fatalf("import snapshot text: %v", err)
		}
	}
	req := knowledge.TextSearch{Text: "cat", TopK: 10, Targets: []knowledge.TextTarget{
		{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"}, Scopes: []vectors.InputScope{vectors.ScopeFull}},
		{Space: knowledge.SpaceRef{SpaceID: "s4b", QueryProfileID: "emb-other"}, Scopes: []vectors.InputScope{vectors.ScopeText}},
	}}
	res, err := e.facade.SearchText(e.ctx, client, req)
	if err != nil {
		t.Fatal(err)
	}
	set := res.Set
	if set.Fusion != "rrf" || len(set.Candidates) != 3 || set.Candidates[0].AssetID != b.AssetID || slices.Contains(assets(set), other.AssetID) {
		t.Fatalf("set %+v", set)
	}
	lead := set.Candidates[0]
	if lead.ArtifactID != "" || len(lead.Components) != 2 || lead.FusionScore == nil || math.Abs(*lead.FusionScore-(1.0/61+1.0/62)) > 1e-12 {
		t.Fatalf("fused candidate %+v", lead)
	}
	if len(set.Spaces) != 2 || !slices.Equal(set.Spaces[0].Scopes, []vectors.InputScope{vectors.ScopeFull}) || !slices.Equal(set.Spaces[1].Scopes, []vectors.InputScope{vectors.ScopeText}) {
		t.Fatalf("persisted scopes %+v", set.Spaces)
	}
	if _, _, err := e.facade.CandidateSet(e.ctx, client2, set.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-owner set read: %v", err)
	}
	store := postgres.NewRetrievalStore(e.pool)
	mats, err := store.RerankMaterial(e.ctx, client, set.ID)
	if err != nil || len(mats) != 3 {
		t.Fatalf("before correction: %d materials %v", len(mats), err)
	}
	// A correction supersedes only b's semantic document. Its visual vector
	// is still valid, but the historical fused score must not be rewritten.
	_, changed, err := e.facade.AddHumanObservation(e.ctx, admin, b.AssetID, 0, knowledge.HumanObservation{Kind: "tag", Value: []byte(`{"tag":"cat","action":"reject"}`)})
	if err != nil || !changed.Changed {
		t.Fatalf("correction %+v %v", changed, err)
	}
	old, hidden, err := e.facade.CandidateSet(e.ctx, client, set.ID)
	if err != nil || hidden != 1 || len(old.Candidates) != 2 || slices.Contains(assets(old), b.AssetID) {
		t.Fatalf("old set %+v hidden %d err %v", old, hidden, err)
	}
	mats, err = store.RerankMaterial(e.ctx, client, set.ID)
	if err != nil || len(mats) != 2 {
		t.Fatalf("stale rerank material: %d %v", len(mats), err)
	}
	fresh, err := e.facade.SearchText(e.ctx, client, req)
	if err != nil || len(fresh.Set.Candidates) != 3 {
		t.Fatalf("fresh set %+v %v", fresh.Set, err)
	}
	for _, cand := range fresh.Set.Candidates {
		if cand.AssetID == b.AssetID && (len(cand.Components) != 1 || cand.Components[0].Scope != vectors.ScopeFull) {
			t.Fatalf("stale semantic vector revived: %+v", cand)
		}
	}
}
