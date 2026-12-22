package embedding_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	ratingmodule "github.com/sukanemoero/booeluo-backend/internal/modules/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

// The real independent observation binder through fusion, snapshot JSON,
// and the semantic text shared by Semantic and Enriched embeddings.
// Fixture labels only: no image or provider call.
func TestIndependentRatingMetadataSemanticDocument(t *testing.T) {
	ref := content.RevisionRef{AssetID: "10000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	const artifact = "10000000-0000-4000-8000-000000000002"
	var obs []knowledge.Obs
	add := func(o evidence.Observation) {
		n := len(obs) + 1
		o.ID = fmt.Sprintf("20000000-0000-4000-8000-%012d", n)
		obs = append(obs, knowledge.Obs{Observation: o, CreatedAt: time.Unix(int64(n), 0).UTC()})
	}
	add(evidence.Observation{Subject: ref, Kind: evidence.KindTag, SourceKind: evidence.SourceModel, SourceRef: "ordinary-vision", RequestRef: "vision-1", ScoreKind: evidence.ScoreNone,
		Value: json.RawMessage(`{"tag":"blue_sky","namespace":"general","origin":"vision"}`)})
	run := func(profile, request, raw string) {
		t.Helper()
		s, tags := contentrating.Decode([]byte(raw))
		out, err := ratingmodule.Observations(ref, artifact, profile, request, contentrating.Result{Summary: s, Categories: tags})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range out {
			add(o.Observation)
		}
	}
	check := func(want []string, wantRating string) string {
		t.Helper()
		c := semantic.BuildContent(semantic.Fuse(obs, semantic.DefaultPolicy()), nil)
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if c.NSFW == nil || c.NSFW.Rating != wantRating || !slices.Equal(c.NSFW.Categories, want) {
			t.Fatalf("metadata: %+v", c.NSFW)
		}
		text, err := embedding.RepresentationText("semantic", raw)
		if err != nil || !strings.Contains(text, "blue sky") || strings.Contains(text, "nudity") != slices.Contains(want, "nudity") {
			t.Fatalf("semantic input %q: %v", text, err)
		}
		if len(c.Classifications) != 0 || len(c.Tags) != 0 {
			t.Fatalf("rating fabricated understanding or adopted tags: %+v", c)
		}
		if len(want) != 0 && !strings.Contains(text, "Unverified model tags:") {
			t.Fatalf("category not marked unverified: %q", text)
		}
		return text
	}
	run("rating-v1", "rating-1", `{"rating":"questionable","categories":["nudity"]}`)
	before := check([]string{"nudity"}, "questionable")
	run("rating-v2", "rating-2", `{"rating":"general","categories":[]}`)
	after := check(nil, "general")
	if before == after {
		t.Fatal("category change did not change representation text")
	}
	run("rating-v2", "rating-3", `{"rating":"questionable","categories":["nudity"]}`)
	check([]string{"nudity"}, "questionable")
	add(evidence.Observation{Subject: ref, Kind: evidence.KindTag, SourceKind: evidence.SourceHuman, SourceRef: "principal:owner", ScoreKind: evidence.ScoreNone,
		Value: json.RawMessage(`{"tag":"nudity","namespace":"general","action":"reject"}`)})
	check(nil, "questionable")
}
