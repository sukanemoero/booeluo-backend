package semantic

import (
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

func TestIndependentRatingSupersedesOnlyModeration(t *testing.T) {
	high, _ := contentrating.Decode([]byte(`{"rating":"questionable","categories":["nudity"]}`))
	low, _ := contentrating.Decode([]byte(`{"rating":"general","categories":[]}`))
	rating := func(kind evidence.Kind, profile, request string, s contentrating.Summary) Obs {
		o := ob(kind, evidence.SourceModel, profile, map[string]any{"nsfw": s}, evidence.ScoreNone, nil)
		o.RequestRef = request
		return o
	}
	tag := func(profile, request, label, origin string) Obs {
		o := ob(evidence.KindTag, evidence.SourceModel, profile, map[string]any{"tag": label, "namespace": "general", "origin": origin}, evidence.ScoreNone, nil)
		o.RequestRef = request
		return o
	}
	legacy := rating(evidence.KindClassification, "legacy-vision", "old", high)
	ordinary := tag("legacy-vision", "old", "landscape", "vision")
	dedicated := rating(evidence.KindContentRating, "rating-v1", "new", high)
	obs := []Obs{legacy, ordinary, tag("legacy-vision", "old", "adult_content", "content_rating"), dedicated, tag("rating-v1", "new", "nudity", "content_rating")}
	f := Fuse(obs, DefaultPolicy())
	c := BuildContent(f, nil)
	if c.NSFW == nil || c.NSFW.Rating != "questionable" || len(c.Classifications) != 1 || !slices.Contains(f.Adopted, dedicated.ID) {
		t.Fatalf("dedicated evidence projection: %+v", f)
	}
	if len(f.Tags) != 2 || tagState(t, f, "general", "nudity").State != StateModelUnscored || tagState(t, f, "general", "landscape").State != StateModelUnscored {
		t.Fatalf("ordinary/active moderation candidates: %+v", f.Tags)
	}
	// A later dedicated result with a different immutable profile replaces
	// old dedicated and inline moderation; ordinary vision survives.
	last := rating(evidence.KindContentRating, "rating-v2", "latest", low)
	obs = append(obs, last)
	f = Fuse(obs, DefaultPolicy())
	c = BuildContent(f, nil)
	if c.NSFW == nil || c.NSFW.Rating != "general" || len(f.Tags) != 1 || f.Tags[0].Tag != "landscape" || !slices.Contains(f.Adopted, last.ID) {
		t.Fatalf("stale moderation remained active: %+v", f)
	}
}
