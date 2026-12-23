// Package analysisprep selects a recipe from the immutable provider profiles
// named by the job's persisted plan, not from the worker's current config.
package analysisprep

import (
	"context"
	"fmt"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

// Selector uses the existing immutable provider-profile store. A plan with
// mixed legacy and conditional image inputs is refused instead of choosing
// a mutable default. Text-only representations do not choose an image recipe.
type Selector struct {
	Get func(context.Context, string) (jobs.Profile, error)
}

func (s Selector) conditional(ctx context.Context, job jobs.Job) (bool, error) {
	plan, err := jobs.ParseDocument(job.Plan)
	if err != nil {
		return false, err
	}
	if s.Get == nil {
		return false, fmt.Errorf("%w: analysis preprocessing profile lookup is missing", jobs.ErrInvalidArgument)
	}
	seen := map[string]bool{}
	var legacy, conditional bool
	for _, step := range plan.Steps {
		id := step.ProfileID
		switch step.Name {
		case jobs.P2VisionStep, jobs.P2ContentRatingStep, jobs.P2EmbedImageStep,
			jobs.P2RegionDetectStep, jobs.P2EmbedRegionStep, jobs.P2EmbedEnrichedStep:
		case jobs.P2CompareSelectStep:
			if step.FanOut == nil {
				continue
			}
			id = step.FanOut.Child.ProfileID
		default:
			continue
		}
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		profile, err := s.Get(ctx, id)
		if err != nil {
			return false, fmt.Errorf("resolve analysis profile %q: %w", id, err)
		}
		if profile.ID != id {
			return false, fmt.Errorf("%w: analysis profile identity mismatch", jobs.ErrInvalidArgument)
		}
		f := profile.PreprocessingFingerprint
		switch {
		case f == content.WholeConditionalProfile || f == content.RegionConditionalProfile ||
			strings.HasSuffix(f, "+"+content.WholeConditionalProfile) || strings.HasSuffix(f, "+"+content.RegionConditionalProfile):
			conditional = true
		default:
			legacy = true
		}
	}
	if legacy && conditional {
		return false, fmt.Errorf("%w: mixed legacy and conditional image preprocessing in one job plan", jobs.ErrInvalidArgument)
	}
	return conditional, nil
}

// Whole returns the recipe to commit with the attributes step.
func (s Selector) Whole(ctx context.Context, job jobs.Job) ([]content.PreprocessProfile, error) {
	conditional, err := s.conditional(ctx, job)
	if err != nil {
		return nil, err
	}
	id := imaging.ProfileWholeJPEG1536
	if conditional {
		id = content.WholeConditionalProfile
	}
	return []content.PreprocessProfile{imaging.BuiltinProfiles()[id]}, nil
}

// Region returns the crop recipe belonging to the same immutable job.
func (s Selector) Region(ctx context.Context, job jobs.Job) (content.PreprocessProfile, error) {
	conditional, err := s.conditional(ctx, job)
	if err != nil {
		return content.PreprocessProfile{}, err
	}
	id := imaging.ProfileRegionJPEG1024
	if conditional {
		id = content.RegionConditionalProfile
	}
	return imaging.BuiltinProfiles()[id], nil
}
