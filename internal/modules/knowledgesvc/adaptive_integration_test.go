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
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	embmock "github.com/sukanemoero/booeluo-backend/internal/modules/retrieval/mock"
)

// Uses the existing isolated schema harness; no real provider calls.
func TestAdaptiveLocalTagVisibility(t *testing.T) {
	e := newEnv(t)
	a, b, other := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client2")
	for _, ref := range []content.RevisionRef{a, b, other} {
		source := evidence.SourceBooru
		if ref.AssetID == b.AssetID {
			source = evidence.SourceModel
		}
		e.observe(ref, evidence.KindTag, source, map[string]string{"tag": "black_hair", "namespace": "general"}, evidence.ScoreNone, nil)
		if _, err := e.facade.RebuildSnapshot(e.ctx, admin, ref.AssetID, 0); err != nil {
			t.Fatal(err)
		}
	}
	// No query text, no provider, and no vectors are needed for exact local tags.
	f, err := knowledgesvc.NewPostgres(e.pool, knowledgesvc.Ports{}, e.policy, graph.Options{MinPoints: 5})
	if err != nil {
		t.Fatal(err)
	}
	res, err := f.SearchText(e.ctx, client, knowledge.TextSearch{TopK: 10, Adaptive: &knowledge.AdaptiveOptions{Intent: "tags", RequiredTags: []string{"black_hair"}}})
	if err != nil {
		t.Fatal(err)
	}
	set := res.Set
	if set.Adaptive == nil || len(set.Spaces) != 0 || len(set.Candidates) != 1 || set.Candidates[0].AssetID != a.AssetID || len(set.Candidates[0].Components) != 0 {
		t.Fatalf("local results %+v", set)
	}
	c := set.Candidates[0]
	if c.Assessment == nil || c.Assessment.RankingScore != 1 || c.Assessment.Coverage != 1 || c.Assessment.Constraints.TagState != "matched" {
		t.Fatal(c)
	}
	if _, _, err = f.CandidateSet(e.ctx, client2, set.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-owner read %v", err)
	}
	if _, _, err = f.AddHumanObservation(e.ctx, admin, a.AssetID, 0, knowledge.HumanObservation{Kind: "tag", Value: []byte(`{"tag":"black_hair","action":"reject"}`)}); err != nil {
		t.Fatal(err)
	}
	old, hidden, err := f.CandidateSet(e.ctx, client, set.ID)
	if err != nil || hidden != 1 || len(old.Candidates) != 0 {
		t.Fatal(old, hidden, err)
	}
}

type adaptiveFixtureEmbedder struct{ *embmock.Embedder }

func (e adaptiveFixtureEmbedder) AdaptiveTargets() []knowledge.AdaptiveTarget {
	return []knowledge.AdaptiveTarget{
		{Role: "visual", TextTarget: knowledge.TextTarget{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"}, Scopes: []vectors.InputScope{vectors.ScopeFull}}},
		{Role: "semantic", TextTarget: knowledge.TextTarget{Space: knowledge.SpaceRef{SpaceID: "s4b", QueryProfileID: "emb-other"}, Scopes: []vectors.InputScope{vectors.ScopeText}}},
	}
}
func TestAdaptiveCompletesDistancesOutsideRecall(t *testing.T) {
	e := newEnv(t)
	a, b, other := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client2")
	e.vector("s4", "emb-both", a, vectors.ScopeFull, "", 1, 0, 0, 0)
	e.vector("s4", "emb-both", b, vectors.ScopeFull, "", .8, .6, 0, 0)
	e.vector("s4", "emb-both", other, vectors.ScopeFull, "", 1, 0, 0, 0)
	for i, ref := range []content.RevisionRef{a, b, other} {
		e.observe(ref, evidence.KindTag, evidence.SourceBooru, map[string]string{"tag": "cat"}, evidence.ScoreNone, nil)
		sn, err := e.facade.RebuildSnapshot(e.ctx, admin, ref.AssetID, 0)
		if err != nil {
			t.Fatal(err)
		}
		vec := []float32{1, 0, 0, 0}
		if i == 0 {
			vec = []float32{.8, .6, 0, 0}
		}
		_, _, err = e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4b", ProfileID: "emb-other", Input: vectors.Input{Scope: vectors.ScopeText, Source: &ref, SnapshotID: sn.Snapshot.ID, TextDigest: sha256.Sum256([]byte("cat")), TextKind: vectors.TextSnapshot}, Vector: vec})
		if err != nil {
			t.Fatal(err)
		}
	}
	f, err := knowledgesvc.NewPostgres(e.pool, knowledgesvc.Ports{QueryEmbedder: adaptiveFixtureEmbedder{e.emb}}, e.policy, graph.Options{MinPoints: 5})
	if err != nil {
		t.Fatal(err)
	}
	res, err := f.SearchText(e.ctx, client, knowledge.TextSearch{Text: "cat", TopK: 1, Adaptive: &knowledge.AdaptiveOptions{Intent: "general", Strategy: "weighted_score", Roles: []string{"visual", "semantic"}, Weights: map[string]float64{"visual": 9, "semantic": 1}, CandidateWindow: 1}})
	if err != nil {
		t.Fatal(err)
	}
	set := res.Set
	if set.Adaptive == nil || set.Adaptive.UnionCount != 2 || len(set.Candidates) != 1 || slices.Contains(assets(set), other.AssetID) || set.Candidates[0].AssetID != a.AssetID {
		t.Fatal(set)
	}
	c := set.Candidates[0]
	if c.Assessment == nil || len(c.Components) != 2 || c.Assessment.Coverage != 1 || math.Abs(c.Assessment.RankingScore-.99) > 1e-6 {
		t.Fatal(c)
	}
	if c.FusionScore == nil || *c.FusionScore != c.Assessment.RankingScore {
		t.Fatal(c)
	}
}
