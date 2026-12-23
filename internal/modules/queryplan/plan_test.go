package queryplan

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"math"
	"strings"
	"testing"
)

func targets() []knowledge.AdaptiveTarget {
	var out []knowledge.AdaptiveTarget
	for _, role := range roles {
		out = append(out, knowledge.AdaptiveTarget{Role: role, TextTarget: knowledge.TextTarget{Space: knowledge.SpaceRef{SpaceID: role + "-space", QueryProfileID: role + "-profile"}, Scopes: []vectors.InputScope{vectors.ScopeText}}})
	}
	return out
}
func TestResolveIntentAndWeights(t *testing.T) {
	p, e := Resolve("black hair", knowledge.AdaptiveOptions{}, targets(), 20, nil)
	if e != nil || p.Record.Intent != "appearance" || len(p.Targets) != 4 || p.Record.Strategy != "weighted_rrf" {
		t.Fatal(p, e)
	}
	sum := 0.
	weights := map[string]float64{}
	for _, c := range p.Record.Channels {
		sum += c.Weight
		weights[c.Role] = c.Weight
	}
	if math.Abs(sum-1) > 1e-12 || weights["subject"] <= weights["visual"] || p.Subject != nil || len(p.RequiredTags) != 0 {
		t.Fatal(p)
	}
	p, e = Resolve("winter", knowledge.AdaptiveOptions{Intent: "comprehensive"}, targets(), 100, nil)
	if e != nil || len(p.Targets) != 6 || p.Record.CandidateWindow != 128 {
		t.Fatal(p, e)
	}
	p, e = Resolve("lonely", knowledge.AdaptiveOptions{}, targets()[:1], 10, nil)
	if e != nil || len(p.Targets) != 1 || len(p.Record.UnavailableRoles) != 3 {
		t.Fatal(p, e)
	}
}
func TestResolveLocalAndInvalid(t *testing.T) {
	p, e := Resolve("", knowledge.AdaptiveOptions{RequiredTags: []string{" Black Hair "}}, nil, 10, nil)
	if e != nil || len(p.Targets) != 0 || p.Record.Intent != "tags" || len(p.Tags) != 1 || p.Tags[0] != "black_hair" || p.Record.Channels[0].Weight != 1 {
		t.Fatal(p, e)
	}
	for _, in := range []knowledge.AdaptiveOptions{
		{Roles: []string{"subject", "subject"}},
		{Roles: []string{"subject"}, Weights: map[string]float64{"subject": math.SmallestNonzeroFloat64}},
		{Roles: []string{"visual"}, Weights: map[string]float64{"subject": 2}},
		{Strategy: "rrf", Weights: map[string]float64{"visual": 2}},
		{Intent: "tags"},
		{CandidateWindow: 1},
		{Intent: "structured", Subject: &knowledge.SubjectRequirement{SubjectPredicate: knowledge.SubjectPredicate{Kind: "unknown"}}},
		{Strategy: "weighted_score", Roles: []string{"visual", "semantic"}, Calibrations: map[string]knowledge.LogisticCalibration{"visual": {SpaceFingerprint: strings.Repeat("a", 64), QueryProfileID: "visual-profile", SampleID: "fit-v1", Slope: 1}}},
	} {
		if _, e := Resolve("query", in, targets(), 20, nil); e == nil {
			t.Fatalf("accepted %+v", in)
		}
	}
	if _, e := Resolve("query", knowledge.AdaptiveOptions{Roles: []string{"subject"}}, targets()[:1], 20, nil); e == nil {
		t.Fatal("missing explicit role accepted")
	}
}
