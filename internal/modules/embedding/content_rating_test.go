package embedding_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/modules/vision"
)

// Exercise the actual observation binder, fusion, snapshot serialization and
// semantic document builder. EnrichedBuilder uses the same semantic text.
func TestContentRatingSemanticDocument(t *testing.T) {
	ref := content.RevisionRef{AssetID: "10000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	const artifact = "10000000-0000-4000-8000-000000000002"
	var obs []knowledge.Obs
	seq := 0
	add := func(o evidence.Observation) {
		seq++
		o.ID = fmt.Sprintf("20000000-0000-4000-8000-%012d", seq)
		obs = append(obs, knowledge.Obs{Observation: o, CreatedAt: time.Unix(int64(seq), 0).UTC()})
	}
	run := func(profile, request, raw string, ordinary []string) {
		t.Helper()
		s, tags := contentrating.Decode(json.RawMessage(raw))
		b, _ := json.Marshal(s)
		inputs, err := vision.Observations(ref, artifact, profile, request, provider.VisionResult{
			Classification: provider.Classification{Domain: "general", Medium: "illustration", Subjects: []string{"other"}, Composition: "single_scene"},
			Caption:        "A synthetic fixture.", Tags: ordinary, ContentRating: b, ContentRatingTags: tags,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range inputs {
			add(i.Observation)
		}
	}
	document := func() (semantic.Content, string) {
		t.Helper()
		c := semantic.BuildContent(semantic.Fuse(obs, semantic.DefaultPolicy()), nil)
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		text, err := embedding.RepresentationText("semantic", raw)
		if err != nil {
			t.Fatal(err)
		}
		return c, text
	}
	check := func(wantRating string, wantDetail bool) {
		t.Helper()
		c, text := document()
		if c.NSFW == nil || c.NSFW.Rating != wantRating {
			t.Fatalf("rating=%+v", c.NSFW)
		}
		if strings.Contains(text, "nudity") != wantDetail || !strings.Contains(text, "blue sky") {
			t.Fatalf("semantic document: %q", text)
		}
		for _, tag := range c.Tags {
			if tag.Tag == "nudity" {
				t.Fatal("unscored model category became an adopted/writeback tag")
			}
		}
		if wantDetail {
			if !strings.Contains(text, "Unverified model tags:") {
				t.Fatal("category not marked unverified")
			}
			found := false
			for _, tag := range c.TagCandidates {
				if tag.Tag == "nudity" && tag.State == semantic.StateModelUnscored {
					found = true
				}
			}
			if !found {
				t.Fatal("missing category candidate")
			}
		}
	}
	run("rating-profile", "req-1", `{"rating":"questionable","categories":[]}`, []string{"blue_sky", "nude"})
	check("questionable", true)
	var normalized bool
	for _, o := range obs {
		if o.Kind != evidence.KindTag {
			continue
		}
		var v map[string]any
		if json.Unmarshal(o.Value, &v) != nil {
			t.Fatal("invalid tag evidence")
		}
		if v["tag"] == "nudity" && v["origin"] == "content_rating" && v["category_source"] == "normalized_vision_tag" && v["normalized_from"] == "nude" && o.RequestRef == "req-1" {
			normalized = true
		}
	}
	if !normalized {
		t.Fatal("normalized category provenance missing")
	}
	_, before := document()
	run("rating-profile", "req-2", `{"rating":"general","categories":[]}`, []string{"blue_sky"})
	check("general", false)
	_, after := document()
	if before == after {
		t.Fatal("refresh did not change semantic vector input")
	}
	run("rating-profile", "req-3", `{"rating":"explicit","categories":["nudity"]}`, nil)
	check("explicit", true)
	run("rating-profile", "req-4", `{"rating":"explicit","categories":null}`, nil)
	check("explicit", false)
	run("rating-profile", "req-5", `{"rating":"explicit","categories":["nudity"]}`, nil)
	check("explicit", true)
	// A human rejection still wins. It is not filtered as model evidence.
	add(evidence.Observation{Subject: ref, Kind: evidence.KindTag, SourceKind: evidence.SourceHuman, SourceRef: "principal:owner", ScoreKind: evidence.ScoreNone, Value: json.RawMessage(`{"namespace":"general","tag":"nudity","action":"reject"}`)})
	check("explicit", false)
}
