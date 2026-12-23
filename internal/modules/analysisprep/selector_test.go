package analysisprep

import (
	"context"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

func TestSelectorBindsRecipeToPersistedPlan(t *testing.T) {
	bindings := jobs.DefaultSemanticBindings()
	bindings.Vision = "vision-conditional-test"
	bindings.Embedding = "embedding-conditional-test"
	bindings.Detect = "detect-conditional-test"
	bindings.Compare = "compare-conditional-test"
	p, err := jobs.PlanWithBindings(jobs.P2SemanticV3PlanVersion, bindings)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := p.Document()
	if err != nil {
		t.Fatal(err)
	}
	job := jobs.Job{Plan: doc, PlanVersion: p.Version}
	ctx := context.Background()
	lookup := map[string]string{
		bindings.Vision: content.WholeConditionalProfile, bindings.Embedding: content.WholeConditionalProfile,
		bindings.Detect: content.WholeConditionalProfile, bindings.Compare: content.WholeConditionalProfile,
	}
	s := Selector{Get: func(_ context.Context, id string) (jobs.Profile, error) {
		f, ok := lookup[id]
		if !ok {
			return jobs.Profile{}, jobs.ErrNotFound
		}
		return jobs.Profile{ID: id, PreprocessingFingerprint: f}, nil
	}}
	whole, err := s.Whole(ctx, job)
	if err != nil || len(whole) != 1 || whole[0].ID != content.WholeConditionalProfile {
		t.Fatalf("conditional whole: %v", err)
	}
	crop, err := s.Region(ctx, job)
	if err != nil || crop.ID != content.RegionConditionalProfile {
		t.Fatalf("conditional crop: %v", err)
	}
	lookup[bindings.Compare] = "remote-whole-1536"
	if _, err := s.Whole(ctx, job); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("mixed compare child profile must not fall back: %v", err)
	}
	for id := range lookup {
		lookup[id] = "remote-whole-1536"
	}
	whole, err = s.Whole(ctx, job)
	if err != nil || len(whole) != 1 || whole[0].ID != imaging.ProfileWholeJPEG1536 {
		t.Fatalf("legacy whole: %v", err)
	}
	crop, err = s.Region(ctx, job)
	if err != nil || crop.ID != imaging.ProfileRegionJPEG1024 {
		t.Fatalf("legacy crop: %v", err)
	}
	delete(lookup, bindings.Detect)
	if _, err := s.Region(ctx, job); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("missing bound profile must not silently fall back: %v", err)
	}
}
