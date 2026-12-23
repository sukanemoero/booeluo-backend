package providers

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestVisionCompactContract(t *testing.T) {
	cfg := OpenRouterDefaults("")
	v3 := cfg.Vision
	v3.AnalysisVersion, v3.MaxTokens = VisionAnalysisV3, 0
	v3.ContentRating = true
	legacy, err := NewVision(validationClient(cfg.Connection), v3)
	if err != nil {
		t.Fatal(err)
	}
	oldSchema, _ := json.Marshal(legacy.schema())
	v3.OutputPolicy = VisionCompactV1
	compact, err := NewVision(validationClient(cfg.Connection), v3)
	if err != nil {
		t.Fatal(err)
	}
	if compact.PromptID() == legacy.PromptID() || compact.schemaName() == legacy.schemaName() || reflect.DeepEqual(compact.Params(), legacy.Params()) || compact.Params()["output_policy"] != VisionCompactV1 || compact.Config().MaxTokens != MaxVisionV3Tokens {
		t.Fatal("compact policy not versioned or completion budget changed")
	}
	props := compact.schema()["properties"].(map[string]any)
	understanding := props["understanding"].(map[string]any)["properties"].(map[string]any)
	subjects := props["subject_analysis"].(map[string]any)["properties"].(map[string]any)["subjects"].(map[string]any)
	facets := understanding["facets"].(map[string]any)
	if props["tags"].(map[string]any)["maxItems"] != compactFlatTags || props["caption"].(map[string]any)["maxLength"] != compactCaptionRunes || subjects["maxItems"] != compactSubjects || facets["minItems"] != len(provider.UnderstandingDimensions) || facets["maxItems"] != len(provider.UnderstandingDimensions) || understanding["impressions"].(map[string]any)["maxItems"] != compactImpressions {
		t.Fatal("compact schema lost bounds or required dimensions")
	}
	if _, ok := props["nsfw"]; !ok {
		t.Fatal("rating extension missing")
	}
	if !strings.Contains(compact.systemPrompt(), compact.PromptID()) || strings.Contains(compact.systemPrompt(), "at most eight distinguishable") || !strings.Contains(compact.systemPrompt(), "at most four distinguishable") {
		t.Fatal("inconsistent compact prompt")
	}
	// Calling compact must not mutate shared legacy schema objects.
	after, _ := json.Marshal(legacy.schema())
	if string(after) != string(oldSchema) {
		t.Fatal("legacy schema mutated")
	}
	obj := visionV2Fixture(t)
	obj["subject_analysis"] = provider.SubjectAnalysis{Coverage: "none", Subjects: []provider.LocalSubject{}, Relations: []provider.SubjectRelation{}}
	obj["nsfw"] = map[string]any{"rating": "questionable", "categories": []string{}}
	res, err := validateVisionV2Fixture(t, compact, obj)
	if err != nil {
		t.Fatal(err)
	}
	s := contentrating.ReadSummary(res.ContentRating)
	if s.Rating != "questionable" || s.AnalysisState != "succeeded" || s.DetailState != "failed" {
		t.Fatalf("bad detail lost rating: %+v", s)
	}
	// The setting is optional for the rating extension too.
	v3.ContentRating = false
	without, err := NewVision(validationClient(cfg.Connection), v3)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := without.schema()["properties"].(map[string]any)["nsfw"]; ok {
		t.Fatal("compact enabled rating implicitly")
	}
	v3.AnalysisVersion = VisionAnalysisV2
	if _, err := NewVision(validationClient(cfg.Connection), v3); err == nil {
		t.Fatal("v2 accepted compact policy")
	}
	v3.AnalysisVersion, v3.OutputPolicy = VisionAnalysisV3, "unknown-policy"
	if _, err := NewVision(validationClient(cfg.Connection), v3); err == nil {
		t.Fatal("unknown compact policy accepted")
	}
}
