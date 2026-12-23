package regions

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestUnderstandingRoutingV2(t *testing.T) {
	cases := []struct {
		name, domain    string
		real, fictional provider.CountBand
		region, compare bool
	}{
		{"acg scenery", "acg", provider.CountNone, provider.CountNone, false, false},
		{"single character", "acg", provider.CountNone, provider.CountOne, true, true},
		{"crowd", "acg", provider.CountNone, provider.CountMany, true, true},
		{"photograph", "general", provider.CountOne, provider.CountNone, true, false},
		{"mixed real and fictional", "mixed", provider.CountFew, provider.CountOne, true, false},
		{"abstract", "general", provider.CountNone, provider.CountNone, false, false},
		{"ambiguous", "mixed", provider.CountUnknown, provider.CountUnknown, false, false},
		{"possible real person", "acg", provider.CountUnknown, provider.CountOne, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cls := &provider.Classification{Domain: tc.domain, Understanding: &provider.ImageUnderstanding{
				RealPersonCount: tc.real, FictionalCharacterCount: tc.fictional}}
			if got, why := Selected(ModeCharacters, cls); got != tc.region || why == "" {
				t.Fatalf("region selection %v %q", got, why)
			}
			if got, why := SelectedComparison(ModeCharacters, cls); got != tc.compare || why == "" {
				t.Fatalf("comparison selection %v %q", got, why)
			}
			if got, _ := SelectedComparison(ModeAlways, cls); got != tc.compare {
				t.Fatal("always bypassed the v2 comparison origin gate")
			}
			if got, _ := Selected(ModeAlways, cls); !got {
				t.Fatal("always did not select region detection")
			}
			if got, _ := SelectedComparison(ModeNever, cls); got {
				t.Fatal("never selected comparison")
			}
		})
	}
}

func TestUnderstandingRoutingV1ComparisonCompatibility(t *testing.T) {
	for _, mode := range []SelectionMode{ModeAlways, ModeCharacters, ModeNever} {
		for _, cls := range []*provider.Classification{nil, {Domain: "acg"}, {Domain: "general", Subjects: []string{"landscape"}}} {
			want, reason := Selected(mode, cls)
			if got, why := SelectedComparison(mode, cls); got != want || why != reason {
				t.Fatalf("v1 comparison selection changed: %s %+v", mode, cls)
			}
		}
	}
}
