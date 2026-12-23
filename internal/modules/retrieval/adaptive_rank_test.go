package retrieval

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/modules/constraints"
	"github.com/sukanemoero/booeluo-backend/internal/modules/scoring"
	"math"
	"testing"
)

func TestAdaptiveRankingMissingAndTies(t *testing.T) {
	p := knowledge.AdaptivePlan{Channels: []knowledge.AdaptiveChannel{{Role: "visual", Weight: .25, SpaceID: "visual"}, {Role: "tag", Weight: .75}}}
	// Both candidates match source tags. Missing visual evidence must not
	// receive a fabricated distance or score nor inflate the lower bound.
	a := &adaptiveCandidate{key: knowledge.RevisionKey{AssetID: "a", Revision: 1}, signals: map[string]measuredSignal{"tag": {score: .8, order: .8}}, evidence: constraints.Result{Evidence: knowledge.ConstraintEvidence{TagMatches: 1}}}
	b := &adaptiveCandidate{key: knowledge.RevisionKey{AssetID: "b", Revision: 1}, signals: map[string]measuredSignal{"tag": {score: .8, order: .8}, "visual": {score: .4, order: -1.2}}, evidence: constraints.Result{Evidence: knowledge.ConstraintEvidence{TagMatches: 1}}}
	all := map[knowledge.RevisionKey]*adaptiveCandidate{a.key: a, b.key: b}
	f, _ := scoring.NewFusion("weighted_score")
	got, err := rankAdaptive(p, nil, all, f, 2)
	if err != nil || len(got) != 2 {
		t.Fatal(got, err)
	}
	if got[0].AssetID != "b" || got[1].AssetID != "a" {
		t.Fatal(got)
	}
	x, y := got[0].Assessment, got[1].Assessment
	if math.Abs(x.RankingScore-.7) > 1e-9 || math.Abs(y.RankingScore-.6) > 1e-9 || math.Abs(y.UpperBound-.85) > 1e-9 || y.Coverage != .75 || y.Signals[0].State != "missing" || y.Signals[0].Score != nil || y.Signals[0].Rank != nil {
		t.Fatal(x, y)
	}
	if x.Signals[1].Rank == nil || y.Signals[1].Rank == nil || *x.Signals[1].Rank != 1 || *y.Signals[1].Rank != 1 {
		t.Fatal("ties must have equal competition rank")
	}
	min := .65
	p.MinScore = &min
	got, err = rankAdaptive(p, nil, all, f, 2)
	if err != nil || len(got) != 1 || got[0].AssetID != "b" {
		t.Fatal(got, err)
	}
}
