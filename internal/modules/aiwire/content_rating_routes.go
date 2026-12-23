package aiwire

import (
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// ValidateContentRatingRoute is conditional, so existing split NATS routes
// are unchanged when the new classifier is not configured. Its consumer is
// hosted by worker-vision and must be provisioned on that worker's backend.
func ValidateContentRatingRoute(cfg *config.Config, rt *Runtime) error {
	if rt == nil || rt.ContentRating == nil {
		return nil
	}
	if rt.Vision == nil {
		return fmt.Errorf("profiles.content_rating requires profiles.vision for worker hosting")
	}
	routes, err := cfg.RoutePlan()
	if err != nil {
		return err
	}
	backend := routes.BackendFor(jobs.P2VisionStep)
	if routes.BackendFor(jobs.P2ContentRatingStep) != backend {
		return fmt.Errorf("worker-vision step content_rating must be routed to backend %q with vision; update nats_backends.steps and route_revision", backend)
	}
	return nil
}
