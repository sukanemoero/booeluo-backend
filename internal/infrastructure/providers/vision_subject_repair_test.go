package providers

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func visionSubjectRepairFixture() provider.SubjectAnalysis {
	facets := []provider.FeatureFacet{}
	for _, d := range provider.SubjectDimensions {
		f := provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}}
		if d == "appearance" {
			f.State, f.Tags = "present", []string{"black_hair"}
		}
		facets = append(facets, f)
	}
	return provider.SubjectAnalysis{Coverage: "visible", Subjects: []provider.LocalSubject{{ID: "s1", Kind: "character", Box: []int{0, 0, 400, 800}, Facets: facets}}, Relations: []provider.SubjectRelation{}}
}

func TestDecodeSubjectAnalysisRepairPolicy(t *testing.T) {
	in := visionSubjectRepairFixture()
	in.Subjects[0].Facets[1].Tags = []string{"unsupported_clothing"} // unknown with tags
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, old := range []string{"", provider.UnderstandingRepairV1} {
		if _, _, err := decodeSubjectAnalysisWithPolicy(raw, old); err == nil {
			t.Fatal("existing policy accepted invalid facet")
		}
	}
	got, repair, err := decodeSubjectAnalysisWithPolicy(raw, provider.VisionRepairV1)
	if err != nil || got == nil || repair.InvalidFacets != 1 || repair.SectionDiscarded || got.Coverage != "partial" {
		t.Fatalf("unexpected repair: %+v %+v %v", got, repair, err)
	}
	if got.Subjects[0].Facets[1].State != "unknown" || len(got.Subjects[0].Facets[1].Tags) != 0 {
		t.Fatal("invalid facet survived")
	}
	if _, err := provider.NormalizeSubjectAnalysis(*got); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeSubjectAnalysisRepairQuarantine(t *testing.T) {
	for _, raw := range []json.RawMessage{nil, json.RawMessage(`null`), json.RawMessage(`{"coverage":"visible","subjects":[],"relations":[]}`), json.RawMessage(`{"coverage":"none","subjects":[],"relations":[],"unexpected":true}`)} {
		if _, _, err := decodeSubjectAnalysisWithPolicy(raw, provider.UnderstandingRepairV1); err == nil {
			t.Fatal("old policy accepted invalid extension")
		}
		got, repair, err := decodeSubjectAnalysisWithPolicy(raw, provider.VisionRepairV1)
		if got != nil || err != nil || !repair.SectionDiscarded || repair.Reason == "" {
			t.Fatalf("extension was not quarantined: %+v %+v %v", got, repair, err)
		}
	}
}

func TestVisionSubjectRepairEndToEnd(t *testing.T) {
	cfg := OpenRouterDefaults("")
	vc := cfg.Vision
	vc.AnalysisVersion, vc.MaxTokens = VisionAnalysisV3, 0
	vc.ValidationPolicy = provider.UnderstandingRepairV1
	r1, err := NewVision(validationClient(cfg.Connection), vc)
	if err != nil {
		t.Fatal(err)
	}
	vc.ValidationPolicy = provider.VisionRepairV1
	r2, err := NewVision(validationClient(cfg.Connection), vc)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Params()["validation_policy"] != provider.VisionRepairV1 || reflect.DeepEqual(r1.Params(), r2.Params()) ||
		r1.PromptID() != r2.PromptID() || !reflect.DeepEqual(r1.schema(), r2.schema()) {
		t.Fatal("profile parameters or upstream contract are incorrect")
	}
	obj := visionV2Fixture(t)
	obj["subject_analysis"] = visionSubjectRepairFixture()
	want, err := validateVisionV2Fixture(t, r1, obj)
	if err != nil {
		t.Fatal(err)
	}
	got, err := validateVisionV2Fixture(t, r2, obj)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("valid output changed: %v", err)
	}
	u := obj["understanding"].(provider.ImageUnderstanding)
	u.Impressions[0].EvidenceTags = []string{"not_observed"}
	obj["understanding"] = u
	a := obj["subject_analysis"].(provider.SubjectAnalysis)
	a.Subjects[0].Facets[1].Tags = []string{"unsupported_clothing"}
	obj["subject_analysis"] = a
	if _, err := validateVisionV2Fixture(t, r1, obj); err == nil {
		t.Fatal("old policy accepted invalid subject")
	}
	got, err = validateVisionV2Fixture(t, r2, obj)
	if err != nil || got.Classification.SubjectAnalysis == nil || got.Classification.Understanding == nil || got.Caption == "" || got.Normalization == nil {
		t.Fatalf("base evidence lost: %+v %v", got, err)
	}
	if len(got.Classification.Understanding.Impressions) != 0 || !slices.Contains(got.Normalization.Fields, "understanding") || !slices.Contains(got.Normalization.Fields, "subject_analysis") {
		t.Fatal("missing combined repair provenance")
	}
	repair, ok := got.Normalization.Raw["subject_analysis_repair"].(provider.SubjectRepair)
	if !ok || repair.InvalidFacets != 1 || slices.Contains(got.Tags, "unsupported_clothing") || slices.Contains(got.Tags, "black_hair") {
		t.Fatal("invalid provenance or subject tags leaked to flat candidates")
	}
	if err := provider.ValidateClassification(got.Classification); err != nil {
		t.Fatal(err)
	}
	// A malformed extension may be absent, but valid image-level evidence
	// is still saved. Missing Understanding or invalid caption stay fatal.
	obj["subject_analysis"] = json.RawMessage(`{"coverage":"visible","subjects":[],"relations":[]}`)
	got, err = validateVisionV2Fixture(t, r2, obj)
	if err != nil || got.Classification.SubjectAnalysis != nil || got.Classification.Understanding == nil || got.Normalization == nil {
		t.Fatalf("quarantine did not preserve base evidence: %+v %v", got, err)
	}
	if r, ok := got.Normalization.Raw["subject_analysis_repair"].(provider.SubjectRepair); !ok || !r.SectionDiscarded {
		t.Fatal("missing quarantine provenance")
	}
	obj["caption"] = ""
	if _, err := validateVisionV2Fixture(t, r2, obj); err == nil {
		t.Fatal("invalid caption accepted")
	}
	obj["caption"] = "Valid caption."
	delete(obj, "understanding")
	if _, err := validateVisionV2Fixture(t, r2, obj); err == nil {
		t.Fatal("missing understanding accepted")
	}
	vc.AnalysisVersion = VisionAnalysisV2
	if _, err := NewVision(validationClient(cfg.Connection), vc); err == nil {
		t.Fatal("v2 accepted v3-only policy")
	}
}
