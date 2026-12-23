package providers

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Synthetic response fixtures only. No credentials, image transfer or model calls.
func TestVisionContentRatingContract(t *testing.T) {
	cfg := OpenRouterDefaults("")
	v3cfg := cfg.Vision
	v3cfg.AnalysisVersion, v3cfg.MaxTokens = VisionAnalysisV3, 0
	base, err := NewVision(validationClient(cfg.Connection), v3cfg)
	if err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(base.schema())
	onCfg := v3cfg
	onCfg.ContentRating = true
	on, err := NewVision(validationClient(cfg.Connection), onCfg)
	if err != nil {
		t.Fatal(err)
	}
	if on.PromptID() == base.PromptID() || on.schemaName() == base.schemaName() || reflect.DeepEqual(on.Params(), base.Params()) {
		t.Fatal("opt-in must bind a distinct provider contract")
	}
	if _, ok := on.schema()["properties"].(map[string]any)["nsfw"]; !ok {
		t.Fatal("missing opt-in schema")
	}
	after, _ := json.Marshal(base.schema())
	if string(before) != string(after) {
		t.Fatal("opt-in changed the disabled schema")
	}
	badCfg := onCfg
	badCfg.AnalysisVersion = VisionAnalysisV2
	if _, err := NewVision(validationClient(cfg.Connection), badCfg); err == nil {
		t.Fatal("accepted an unsupported opt-in contract")
	}
	obj := visionV2Fixture(t)
	obj["subject_analysis"] = provider.SubjectAnalysis{Coverage: "none", Subjects: []provider.LocalSubject{}, Relations: []provider.SubjectRelation{}}
	legacy, err := validateVisionV2Fixture(t, base, obj)
	if err != nil || len(legacy.ContentRating) != 0 || len(legacy.ContentRatingTags) != 0 {
		t.Fatalf("legacy response changed: %v", err)
	}
	for _, tc := range []struct {
		name                  string
		value                 any
		rating, state, detail string
		tags                  []string
	}{
		{"low", map[string]any{"rating": "sensitive", "categories": []string{"nudity"}}, "sensitive", "succeeded", "skipped", nil},
		{"high", map[string]any{"rating": "explicit", "categories": []string{"nudity"}}, "explicit", "succeeded", "succeeded", []string{"nudity"}},
		{"empty high detail", map[string]any{"rating": "questionable", "categories": []string{}}, "questionable", "succeeded", "failed", nil},
		{"bad detail", map[string]any{"rating": "explicit", "categories": true}, "explicit", "succeeded", "failed", nil},
		{"missing rating", nil, "general", "failed", "not_started", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj["nsfw"] = tc.value
			res, err := validateVisionV2Fixture(t, on, obj)
			if err != nil {
				t.Fatal(err)
			}
			s := contentrating.ReadSummary(res.ContentRating)
			if s.Rating != tc.rating || s.AnalysisState != tc.state || s.DetailState != tc.detail || !reflect.DeepEqual(tc.tags, res.ContentRatingTags) || res.Caption != legacy.Caption {
				t.Fatalf("summary=%+v tags=%v caption=%q", s, res.ContentRatingTags, res.Caption)
			}
		})
	}
	if _, err := validateVisionV2Fixture(t, base, obj); err == nil {
		t.Fatal("disabled profile accepted the opt-in extension")
	}
}
