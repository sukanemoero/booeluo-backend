package providers

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func visionV2Fixture(t *testing.T) map[string]any {
	t.Helper()
	facets := []provider.FeatureFacet{}
	for _, d := range provider.UnderstandingDimensions {
		f := provider.FeatureFacet{Dimension: d, State: "not_applicable", Tags: []string{}}
		if d == "color_lighting" {
			f.State, f.Tags = "present", []string{"blue_palette"}
		}
		facets = append(facets, f)
	}
	return map[string]any{"domain": "general", "medium": "illustration", "subjects": []string{"other"},
		"composition": "single_scene", "caption": "Blue abstract shapes.", "tags": []string{"abstract"},
		"understanding": provider.ImageUnderstanding{ContentKind: "abstract", RealPersonCount: provider.CountNone,
			FictionalCharacterCount: provider.CountNone, Facets: facets, Impressions: []provider.ImageImpression{{
				Kind: "atmosphere", Tags: []string{"calm"}, Description: "The blue palette may feel calm.", EvidenceTags: []string{"blue_palette"},
			}}}}
}

func validateVisionV2Fixture(t *testing.T, v *Vision, obj map[string]any) (provider.VisionResult, error) {
	t.Helper()
	content, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	response, err := json.Marshal(chatOK(string(content), "stop"))
	if err != nil {
		t.Fatal(err)
	}
	var cr chatResponse
	if err := json.Unmarshal(response, &cr); err != nil {
		t.Fatal(err)
	}
	return v.validate(cr, provider.CallInfo{})
}

func TestVisionV2ContractAndV1Isolation(t *testing.T) {
	cfg := OpenRouterDefaults("")
	v1, err := NewVision(validationClient(cfg.Connection), cfg.Vision)
	if err != nil {
		t.Fatal(err)
	}
	v2cfg := cfg.Vision
	v2cfg.AnalysisVersion, v2cfg.MaxTokens = VisionAnalysisV2, 0
	v2, err := NewVision(validationClient(cfg.Connection), v2cfg)
	if err != nil {
		t.Fatal(err)
	}
	if v1.PromptID() != VisionPromptID || v1.Config().MaxTokens != MaxVisionTokens || v2.PromptID() != VisionPromptV2ID || v2.Config().MaxTokens != MaxVisionV2Tokens {
		t.Fatal("vision version/token bounds mismatch")
	}
	if v1.Params()["taxonomy"] != provider.TaxonomyVersion || v2.Params()["taxonomy"] != provider.UnderstandingTaxonomyVersion {
		t.Fatal("profile parameters do not bind the taxonomy")
	}
	// A v2 schema must not mutate the v1 properties map.
	_ = v2.schema()
	if _, ok := v1.schema()["properties"].(map[string]any)["understanding"]; ok {
		t.Fatal("v1 schema was mutated")
	}
	obj := visionV2Fixture(t)
	res, err := validateVisionV2Fixture(t, v2, obj)
	if err != nil {
		t.Fatal(err)
	}
	if res.Classification.Understanding == nil || !slices.Contains(res.Tags, "blue_palette") || slices.Contains(res.Tags, "calm") {
		t.Fatalf("unexpected v2 projection: %+v", res)
	}
	if _, err := validateVisionV2Fixture(t, v1, obj); err == nil {
		t.Fatal("v1 accepted a v2 extension")
	}
	delete(obj, "understanding")
	if _, err := validateVisionV2Fixture(t, v2, obj); err == nil {
		t.Fatal("v2 accepted missing understanding")
	}
	if _, err := validateVisionV2Fixture(t, v1, obj); err != nil {
		t.Fatalf("v1 rejected its original contract: %v", err)
	}
}
