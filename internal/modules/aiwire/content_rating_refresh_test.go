package aiwire

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

func TestContentRatingRefreshAvailability(t *testing.T) {
	v := jobs.P2ContentRatingRefreshPlanVersion
	cfg := config.ProvidersConfig{ConfigFile: "test.yaml"}
	cat := &Runtime{Vision: &VisionBinding{Binding: Binding{Profile: jobs.Profile{ID: "rating-vision-v3"}}, Config: providers.VisionConfig{AnalysisVersion: providers.VisionAnalysisV3}}}
	if ok, _ := PlanAvailability(cfg, cat, "")(v); ok {
		t.Fatal("rating-disabled vision admitted")
	}
	cat.Vision.Config.ContentRating = true
	if ok, reason := PlanAvailability(cfg, cat, "")(v); !ok {
		t.Fatalf("rating-enabled vision unavailable: %s", reason)
	}
	cat.Vision.Config.AnalysisVersion = providers.VisionAnalysisV2
	if ok, _ := PlanAvailability(cfg, cat, "")(v); ok {
		t.Fatal("old vision version admitted")
	}
	if ok, _ := PlanAvailability(config.ProvidersConfig{}, cat, "")(v); ok {
		t.Fatal("AI disabled admitted")
	}
}
