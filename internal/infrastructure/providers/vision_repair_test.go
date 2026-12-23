package providers

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestVisionUnderstandingRepairPolicy(t *testing.T) {
	for _, version := range []string{VisionAnalysisV2, VisionAnalysisV3} {
		t.Run(version, func(t *testing.T) {
			cfg := OpenRouterDefaults("")
			vc := cfg.Vision
			vc.AnalysisVersion, vc.MaxTokens = version, 0
			strict, err := NewVision(validationClient(cfg.Connection), vc)
			if err != nil {
				t.Fatal(err)
			}
			vc.ValidationPolicy = provider.UnderstandingRepairV1
			repair, err := NewVision(validationClient(cfg.Connection), vc)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := strict.Params()["validation_policy"]; ok || repair.Params()["validation_policy"] != provider.UnderstandingRepairV1 {
				t.Fatal("policy not isolated in profile parameters")
			}
			if strict.PromptID() != repair.PromptID() || !reflect.DeepEqual(strict.schema(), repair.schema()) {
				t.Fatal("repair policy changed the upstream prompt or schema")
			}
			obj := visionV2Fixture(t)
			if version == VisionAnalysisV3 {
				facets := []provider.FeatureFacet{}
				for _, d := range provider.SubjectDimensions {
					facets = append(facets, provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}})
				}
				obj["subject_analysis"] = provider.SubjectAnalysis{Coverage: "visible", Subjects: []provider.LocalSubject{{ID: "s1", Kind: "object", Box: []int{0, 0, 1000, 1000}, Facets: facets}}, Relations: []provider.SubjectRelation{}}
			}
			if _, err := validateVisionV2Fixture(t, strict, obj); err != nil {
				t.Fatal(err)
			}
			u := obj["understanding"].(provider.ImageUnderstanding)
			u.Impressions[0].EvidenceTags = []string{"not_observed"}
			obj["understanding"] = u
			if _, err := validateVisionV2Fixture(t, strict, obj); err == nil || !strings.Contains(err.Error(), "impression refers to a missing visible feature") {
				t.Fatalf("strict validation or diagnostic changed: %v", err)
			}
			got, err := validateVisionV2Fixture(t, repair, obj)
			if err != nil {
				t.Fatal(err)
			}
			if got.Classification.Understanding == nil || len(got.Classification.Understanding.Impressions) != 0 || got.Caption == "" || got.Normalization == nil {
				t.Fatalf("valid evidence lost or provenance missing: %+v", got)
			}
			if version == VisionAnalysisV3 && (got.Classification.SubjectAnalysis == nil || len(got.Classification.SubjectAnalysis.Subjects) != 1) {
				t.Fatal("valid subject evidence lost")
			}
			r, ok := got.Normalization.Raw["understanding_repair"].(provider.UnderstandingRepair)
			if !ok || r.DroppedUngroundedImpressions != 1 {
				t.Fatalf("missing repair counts: %+v", got.Normalization)
			}
			if err := provider.ValidateClassification(got.Classification); err != nil {
				t.Fatal(err)
			}
			// JSON syntax, required fields and subject validation remain strict.
			obj["understanding"] = json.RawMessage(`{"facets":[],"unknown_field":true}`)
			if _, err := validateVisionV2Fixture(t, repair, obj); err == nil {
				t.Fatal("repair accepted malformed understanding")
			}
			if version == VisionAnalysisV3 {
				obj["understanding"] = u
				obj["subject_analysis"] = json.RawMessage(`{"coverage":"visible","subjects":[],"relations":[]}`)
				if _, err := validateVisionV2Fixture(t, repair, obj); err == nil {
					t.Fatal("repair accepted invalid subject analysis")
				}
			}
		})
	}
}

func TestVisionUnderstandingRepairRejectsInvalidPolicy(t *testing.T) {
	cfg := OpenRouterDefaults("")
	vc := cfg.Vision
	vc.ValidationPolicy = provider.UnderstandingRepairV1
	if _, err := NewVision(validationClient(cfg.Connection), vc); err == nil {
		t.Fatal("v1 accepted repair policy")
	}
	vc.AnalysisVersion, vc.MaxTokens, vc.ValidationPolicy = VisionAnalysisV3, 0, "unrecognized"
	if _, err := NewVision(validationClient(cfg.Connection), vc); err == nil {
		t.Fatal("unknown policy accepted")
	}
}
