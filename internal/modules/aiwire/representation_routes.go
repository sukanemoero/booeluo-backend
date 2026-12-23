package aiwire

import (
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// StepName is the worker-embedding step bound to this representation. Do
// not silently route an unknown registry name to a different step.
func (r RepresentationBinding) StepName() (string, error) {
	switch r.Name {
	case "semantic":
		return jobs.P2EmbedSemanticStep, nil
	case "affective":
		return jobs.P2EmbedAffectiveStep, nil
	case "subject":
		return jobs.P2EmbedSubjectStep, nil
	case "region":
		return jobs.P2EmbedRegionStep, nil
	case "enriched":
		return jobs.P2EmbedEnrichedStep, nil
	default:
		return "", fmt.Errorf("unknown representation binding %q", r.Name)
	}
}

// ValidateRepresentationRoutes is a plan-only cross-config check shared by
// migrate and the embedding worker. Core config resolves the unconditional
// role steps without reading the provider file. Only enabled representations
// add routes, so historical named backends with AI off/legacy stay valid.
func ValidateRepresentationRoutes(cfg *config.Config, rt *Runtime) error {
	if rt == nil || len(rt.Representations) == 0 {
		return nil
	}
	routes, err := cfg.RoutePlan()
	if err != nil {
		return err
	}
	backend := routes.BackendFor(jobs.P0EmbeddingStep)
	steps := config.RoleSteps(config.RoleWorkerEmbedding)
	for _, r := range rt.Representations {
		step, err := r.StepName()
		if err != nil {
			return err
		}
		steps = append(steps, step)
	}
	for _, step := range steps {
		if routes.BackendFor(step) != backend {
			return fmt.Errorf("worker-embedding step %s must be routed to backend %q with the other enabled embedding steps; update nats_backends.steps and route_revision", step, backend)
		}
	}
	return nil
}
