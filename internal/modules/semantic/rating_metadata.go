package semantic

import (
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

// retainRatingProvenance is called only after the current rating request,
// source, unscored evidence and fixed category have been validated. Preserve
// bounded origin metadata, never arbitrary strings from the provider.
func retainRatingProvenance(e *Evidence, v tagValue) {
	e.Origin = "content_rating"
	e.Category = v.Tag
	switch v.CategorySource {
	case "model_category":
		e.CategorySource = v.CategorySource
	case "normalized_vision_tag":
		if contentrating.CategoryForTag(v.NormalizedFrom) == v.Tag {
			e.CategorySource = v.CategorySource
			e.NormalizedFrom = v.NormalizedFrom
		}
	}
}

// projectedRatingCategories uses fused, non-suppressed entries only. The
// original canonical category is kept even if the fusion policy aliases the
// display tag. An ordinary Vision tag of the same spelling is not enough to
// assert dedicated classification provenance. No candidate is promoted.
func projectedRatingCategories(c Content) []string {
	seen := map[string]bool{}
	for _, group := range [][]Tag{c.Tags, c.TagCandidates} {
		for _, tag := range group {
			if tag.State == StateRejectedByHuman || tag.State == StateReadbackOnly {
				continue
			}
			for _, ev := range tag.Evidence {
				if ev.Origin == "content_rating" && ev.SourceKind == string(evidence.SourceModel) &&
					ev.Independent && ev.ScoreKind == string(evidence.ScoreNone) && ev.RawScore == nil &&
					contentrating.IsCategory(ev.Category) {
					seen[ev.Category] = true
				}
			}
		}
	}
	var categories []string
	for category := range seen {
		categories = append(categories, category)
	}
	slices.Sort(categories)
	return categories
}
