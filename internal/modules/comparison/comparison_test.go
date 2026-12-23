package comparison

import (
	"reflect"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/regions"
)

func TestStepsAreOptional(t *testing.T) {
	p := jobs.Plan{Version: "t-compare-v1", Steps: append([]jobs.StepSpec{{Name: "base", MaxAttempts: 3}}, Steps("base", "", "cmp", 4)...)}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	s, _ := p.StepByName(SelectStep)
	if !s.Optional || s.FanOut.Kind != jobs.BranchComparison || !s.FanOut.ChildrenOptional || s.FanOut.Child.ProfileID != "cmp" {
		t.Fatalf("%+v", s)
	}
}

func TestDepictedIsAnonymousPerRevision(t *testing.T) {
	a := Depicted("character", content.RevisionRef{AssetID: "x", Revision: 1})
	b := Depicted("character", content.RevisionRef{AssetID: "x", Revision: 2})
	if a.AnonymousKey == b.AnonymousKey || a.Namespace != DepictedNamespace || a.AnonymousKey != "x:1" {
		t.Fatalf("%+v %+v", a, b)
	}
}

// TestP2SemanticV3UsesTheS4Steps: the lead-owned p2-semantic-v3 branch
// steps are exactly the S4 proposals (regions.Steps, Steps) with fan-out 8.
func TestP2SemanticV3UsesTheS4Steps(t *testing.T) {
	v3 := jobs.P2SemanticV3Plan()
	det, _ := v3.StepByName(regions.DetectStep)
	sel, _ := v3.StepByName(SelectStep)
	want := append(regions.Steps(jobs.P2AttributesStep, jobs.P2VisionStep, jobs.P2DetectProfileID, "", jobs.P2V3MaxRegions),
		Steps(jobs.P2IndexStep, jobs.P2VisionStep, jobs.P2CompareProfileID, jobs.P2V3MaxComparePairs)...)
	if !reflect.DeepEqual([]jobs.StepSpec{det, sel}, want) {
		t.Fatalf("v3 branch steps differ from the S4 proposals:\n%+v\n%+v", []jobs.StepSpec{det, sel}, want)
	}
	if regions.DetectStep != jobs.P2RegionDetectStep || regions.AnalyzeStep != jobs.P2RegionAnalyzeStep ||
		SelectStep != jobs.P2CompareSelectStep || PairStep != jobs.P2ComparePairStep {
		t.Fatal("step names differ")
	}
}
