package semantic

import (
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

func TestIndependentRatingFailedDetailRetiresCategories(t *testing.T) {
	high, _ := contentrating.Decode([]byte(`{"rating":"questionable","categories":["nudity"]}`))
	failed, _, reason := contentrating.DecodeWithDiagnostics([]byte(`{"rating":"explicit","categories":[]}`))
	if reason != contentrating.DetailReasonEmpty {
		t.Fatalf("unexpected failed-detail reason: %s", reason)
	}
	rating := func(profile, request string, s contentrating.Summary) Obs {
		o := ob(evidence.KindContentRating, evidence.SourceModel, profile, map[string]any{"nsfw": s}, evidence.ScoreNone, nil)
		o.RequestRef = request
		return o
	}
	tag := ob(evidence.KindTag, evidence.SourceModel, "rating-v1", map[string]any{"tag": "nudity", "namespace": "general", "origin": "content_rating", "category_source": "model_category"}, evidence.ScoreNone, nil)
	tag.RequestRef = "request-first"
	ordinary := ob(evidence.KindTag, evidence.SourceModel, "vision-v3", map[string]any{"tag": "landscape", "namespace": "general", "origin": "vision"}, evidence.ScoreNone, nil)
	ordinary.RequestRef = "request-vision"
	obs := []Obs{rating("rating-v1", "request-first", high), tag, ordinary}
	initial := BuildContent(Fuse(obs, DefaultPolicy()), nil)
	if initial.NSFW == nil || !slices.Equal(initial.NSFW.Categories, []string{"nudity"}) {
		t.Fatalf("valid projected classification not available: %+v", initial.NSFW)
	}
	obs = append(obs, rating("rating-v2", "request-next", failed))
	current := BuildContent(Fuse(obs, DefaultPolicy()), nil)
	if current.NSFW == nil || current.NSFW.Rating != "explicit" || current.NSFW.DetailState != "failed" || len(current.NSFW.Categories) != 0 {
		t.Fatalf("new valid grade must not revive stale categories: %+v", current.NSFW)
	}
	if len(current.TagCandidates) != 1 || current.TagCandidates[0].Tag != "landscape" {
		t.Fatalf("ordinary evidence changed: %+v", current.TagCandidates)
	}
}
