package semantic

import (
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

func TestRatingMetadataKeepsOnlyActiveCategoryEvidence(t *testing.T) {
	high, _ := contentrating.Decode([]byte(`{"rating":"questionable","categories":["nudity"]}`))
	low, _ := contentrating.Decode([]byte(`{"rating":"general","categories":[]}`))
	failedDetail, _ := contentrating.Decode([]byte(`{"rating":"explicit","categories":[]}`))
	rating := func(kind evidence.Kind, profile, request string, s contentrating.Summary) Obs {
		o := ob(kind, evidence.SourceModel, profile, map[string]any{"nsfw": s}, evidence.ScoreNone, nil)
		o.RequestRef = request
		return o
	}
	tag := func(profile, request, label, origin string) Obs {
		o := ob(evidence.KindTag, evidence.SourceModel, profile, map[string]any{"namespace": "general", "tag": label, "origin": origin, "category_source": "model_category"}, evidence.ScoreNone, nil)
		o.RequestRef = request
		return o
	}
	legacy := rating(evidence.KindClassification, "legacy", "old", high)
	ordinary := tag("ordinary", "vision", "nudity", "vision")
	dedicated := rating(evidence.KindContentRating, "rating-v1", "current", high)
	category := tag("rating-v1", "current", "nudity", "content_rating")
	obs := []Obs{legacy, tag("legacy", "old", "adult_content", "content_rating"), ordinary,
		tag("ordinary", "vision", "ecchi", "vision"), dedicated, category,
		tag("rating-v1", "stale", "sexual_suggestiveness", "content_rating"),
		tag("rating-v1", "current", "unknown_label", "content_rating")}
	build := func() Content { return BuildContent(Fuse(obs, DefaultPolicy()), nil) }
	c := build()
	if c.NSFW == nil || !slices.Equal(c.NSFW.Categories, []string{"nudity"}) || !c.NSFW.Valid() {
		t.Fatalf("categories: %+v", c.NSFW)
	}
	f := Fuse(obs, DefaultPolicy())
	n := tagState(t, f, "general", "nudity")
	if n.State != StateModelUnscored || len(n.Evidence) != 2 || slices.Contains(f.Adopted, category.ID) {
		t.Fatalf("category changed adoption policy: %+v", n)
	}
	for _, e := range n.Evidence {
		switch e.ObservationID {
		case category.ID:
			if e.Origin != "content_rating" || e.Category != "nudity" || e.CategorySource != "model_category" || e.SourceRef != "rating-v1" {
				t.Fatalf("lost category provenance: %+v", e)
			}
		case ordinary.ID:
			if e.Origin != "" || e.Category != "" {
				t.Fatalf("ordinary tag became category evidence: %+v", e)
			}
		default:
			t.Fatalf("unexpected evidence: %+v", e)
		}
	}
	// A later result with invalid detail removes dedicated category evidence,
	// while preserving the actual reported grade and ordinary Vision tags.
	obs = append(obs, rating(evidence.KindContentRating, "rating-v2", "bad-detail", failedDetail))
	c = build()
	if c.NSFW.Rating != "explicit" || c.NSFW.DetailState != "failed" || len(c.NSFW.Categories) != 0 {
		t.Fatalf("failed detail projection: %+v", c.NSFW)
	}
	obs = append(obs, rating(evidence.KindContentRating, "rating-v2", "lower", low))
	c = build()
	if c.NSFW.Rating != "general" || len(c.NSFW.Categories) != 0 || len(c.TagCandidates) != 2 {
		t.Fatalf("stale category or lost ordinary evidence: %+v", c)
	}
	obs = append(obs, rating(evidence.KindContentRating, "rating-v2", "higher", high), tag("rating-v2", "higher", "nudity", "content_rating"))
	obs = append(obs, ob(evidence.KindTag, evidence.SourceHuman, "principal:owner", map[string]any{"namespace": "general", "tag": "nudity", "action": "reject"}, evidence.ScoreNone, nil))
	c = build()
	if len(c.NSFW.Categories) != 0 || c.NSFW.DetailState != "succeeded" || len(c.Suppressed) != 1 || c.Suppressed[0].Tag != "nudity" {
		t.Fatalf("human rejection did not suppress projection: %+v", c)
	}
}

func TestLegacyNormalizedCategoryMetadata(t *testing.T) {
	s, _ := contentrating.Decode([]byte(`{"rating":"questionable","categories":["nudity"]}`))
	cl := ob(evidence.KindClassification, evidence.SourceModel, "legacy", map[string]any{"nsfw": s}, evidence.ScoreNone, nil)
	cl.RequestRef = "request"
	tag := ob(evidence.KindTag, evidence.SourceModel, "legacy", map[string]any{
		"namespace": "general", "tag": "nudity", "origin": "content_rating", "category_source": "normalized_vision_tag", "normalized_from": "nude",
	}, evidence.ScoreNone, nil)
	tag.RequestRef = cl.RequestRef
	c := BuildContent(Fuse([]Obs{cl, tag}, DefaultPolicy()), nil)
	if c.NSFW == nil || !slices.Equal(c.NSFW.Categories, []string{"nudity"}) || len(c.TagCandidates) != 1 || len(c.TagCandidates[0].Evidence) != 1 {
		t.Fatalf("legacy projection: %+v", c)
	}
	e := c.TagCandidates[0].Evidence[0]
	if e.Origin != "content_rating" || e.CategorySource != "normalized_vision_tag" || e.NormalizedFrom != "nude" {
		t.Fatalf("legacy normalized provenance: %+v", e)
	}
}
