package api

import (
	"encoding/json"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"testing"
)

func TestAdaptiveViewRetainsScoreMeaning(t *testing.T) {
	var body textSearchBody
	if err := json.Unmarshal([]byte(`{"top_k":10,"adaptive":{"intent":"tags","required_tags":["cat"]}}`), &body); err != nil {
		t.Fatal(err)
	}
	r := body.req()
	if r.Adaptive == nil || r.Adaptive.Intent != "tags" || len(r.Adaptive.RequiredTags) != 1 {
		t.Fatal(r)
	}
	score := .6
	out := viewSet(knowledge.CandidateSet{Fusion: "adaptive_weighted_score", Adaptive: &knowledge.AdaptivePlan{Version: knowledge.AdaptivePolicyVersion}, Candidates: []knowledge.Candidate{{FusionScore: &score, Assessment: &knowledge.CandidateAssessment{RankingScore: score, UpperBound: .9, Coverage: .7}}}}, 0)
	if out.Adaptive == nil || out.Spaces == nil || len(out.Candidates) != 1 || out.Candidates[0].FusionKind != "adaptive_weighted_score" || out.Candidates[0].Assessment.UpperBound != .9 {
		t.Fatal(out)
	}
	old := viewSet(knowledge.CandidateSet{Fusion: "rrf", Candidates: []knowledge.Candidate{{FusionScore: &score}}}, 0)
	if old.Adaptive != nil || old.Candidates[0].Assessment != nil || old.Candidates[0].FusionKind != "rrf" {
		t.Fatal(old)
	}
}
