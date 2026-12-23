package contentrating

import (
	"encoding/json"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	core "github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

func TestIndependentRatingObservations(t *testing.T) {
	ref := content.RevisionRef{AssetID: "10000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	const artifact = "10000000-0000-4000-8000-000000000002"
	for _, tc := range []struct {
		raw, detail string
		count       int
	}{
		{`{"rating":"general","categories":[]}`, "skipped", 1},
		{`{"rating":"questionable","categories":["nudity"]}`, "succeeded", 2},
		{`{"rating":"questionable","categories":[]}`, "failed", 1},
	} {
		s, tags := core.Decode([]byte(tc.raw))
		out, err := Observations(ref, artifact, "rating-v1", "request-1", core.Result{Summary: s, Categories: tags})
		if err != nil || len(out) != tc.count {
			t.Fatalf("%s: %v %+v", tc.raw, err, out)
		}
		first := out[0].Observation
		got := core.FromClassification(first.Value)
		if first.Kind != evidence.KindContentRating || got == nil || got.DetailState != tc.detail || got.Rating != s.Rating {
			t.Fatalf("independent rating result: %+v", first)
		}
		for _, x := range out {
			if x.Observation.SourceRef != "rating-v1" || x.Observation.RequestRef != "request-1" || len(x.Links) != 1 || x.Links[0].RefID != artifact {
				t.Fatalf("missing evidence binding: %+v", x)
			}
		}
		if len(out) == 2 {
			var v map[string]any
			if err := json.Unmarshal(out[1].Observation.Value, &v); err != nil || out[1].Observation.Kind != evidence.KindTag || v["origin"] != "content_rating" || v["tag"] != "nudity" {
				t.Fatalf("category not bound: %v %+v", err, v)
			}
		}
		if _, err := Observations(ref, artifact, "rating-v1", "", core.Result{Summary: s, Categories: tags}); err == nil {
			t.Fatal("accepted category without request provenance")
		}
	}
	if _, err := Observations(ref, artifact, "rating-v1", "request-1", core.Result{Summary: core.Default()}); err == nil {
		t.Fatal("unanalysed default is not a completed result")
	}
}
