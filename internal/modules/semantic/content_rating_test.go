package semantic

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

func TestRatingCategoryEvidenceRequestAndProfileScope(t *testing.T) {
	good, _ := contentrating.Decode([]byte(`{"rating":"explicit","categories":["adult_content"]}`))
	low, _ := contentrating.Decode([]byte(`{"rating":"general","categories":[]}`))
	classification := func(profile, req string, s contentrating.Summary) Obs {
		o := ob(evidence.KindClassification, evidence.SourceModel, profile, map[string]any{"nsfw": s}, evidence.ScoreNone, nil)
		o.RequestRef = req
		return o
	}
	tag := func(profile, req, label string) Obs {
		o := ob(evidence.KindTag, evidence.SourceModel, profile, map[string]any{"tag": label, "namespace": "general", "origin": "content_rating"}, evidence.ScoreNone, nil)
		o.RequestRef = req
		return o
	}
	obs := []Obs{classification("profile-a", "a-old", good), tag("profile-a", "a-old", "nudity"), classification("profile-b", "b-current", good), tag("profile-b", "b-current", "adult_content"), classification("profile-a", "a-new", low), tag("profile-a", "a-new", "sexualized_attire"), tag("profile-b", "", "sexual_activity"), tag("profile-b", "b-current", "invalid_label")}
	fu := Fuse(obs, DefaultPolicy())
	if len(fu.Tags) != 1 || fu.Tags[0].Tag != "adult_content" || fu.Tags[0].State != StateModelUnscored {
		t.Fatalf("unexpected active categories: %+v", fu.Tags)
	}
	if BuildContent(fu, nil).NSFW.Rating != "explicit" {
		t.Fatal("independent profile rating was discarded")
	}
	// Old model categories are filtered, but an independent human assertion survives.
	obs = append(obs, ob(evidence.KindTag, evidence.SourceHuman, "principal:owner", map[string]any{"tag": "nudity", "namespace": "general", "action": "assert"}, evidence.ScoreNone, nil))
	if got := tagState(t, Fuse(obs, DefaultPolicy()), "general", "nudity"); got.State != StateHumanConfirmed || len(got.Evidence) != 0 {
		t.Fatalf("human assertion lost or stale model evidence retained: %+v", got)
	}
}
