package providers

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
)

func TestIndependentContentRatingContract(t *testing.T) {
	cfg := OpenRouterDefaults("")
	vc := cfg.Vision
	c := validationClient(cfg.Connection)
	r, err := NewContentRating(c, ChatJSONConfig{Model: vc.Model, Routing: vc.Routing, Prices: vc.Prices})
	if err != nil {
		t.Fatal(err)
	}
	if r.Config().MaxTokens != 512 || r.Params()["prompt_id"] != contentrating.ContractVersion || r.Estimate(512, 512) == "" {
		t.Fatal("dedicated configuration or accounting is missing")
	}
	schema := independentRatingSchema()
	props, ok := schema["properties"].(map[string]any)
	if !ok || len(props) != 2 || props["rating"] == nil || props["categories"] == nil {
		t.Fatalf("schema must contain only moderation fields: %+v", schema)
	}
	bad := r.Config()
	bad.MaxTokens = MaxVisionTokens + 1
	if _, err := NewContentRating(c, bad); err == nil {
		t.Fatal("accepted unbounded completion")
	}
}
