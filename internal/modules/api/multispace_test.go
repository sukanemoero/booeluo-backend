package api

import (
	"net/http"
	"reflect"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

func TestMultiTextRequestAndScopeProvenance(t *testing.T) {
	f := &fakeKnowledge{set: sampleSet()}
	f.set.Fusion = "rrf"
	f.set.Spaces = []knowledge.SpaceUse{
		{Origin: "text", SpaceID: "visual", QueryProfileID: "visual-query", Metric: vectors.Cosine, Scopes: []vectors.InputScope{vectors.ScopeFull}},
		{Origin: "text", SpaceID: "semantic", QueryProfileID: "semantic-query", Metric: vectors.Cosine, Scopes: []vectors.InputScope{vectors.ScopeText}},
	}
	h := newKnowledgeHarness(t, f)
	body := `{"text":"black hair","top_k":20,"targets":[{"space_id":"visual","query_profile_id":"visual-query","scopes":["full"]},{"space_id":"semantic","query_profile_id":"semantic-query","scopes":["text"]}]}`
	rec := h.do("POST", "/v1/search/text", clientToken, body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if f.text.Text != "black hair" || len(f.text.Targets) != 2 || f.text.Targets[1].Space.QueryProfileID != "semantic-query" ||
		!reflect.DeepEqual(f.text.Targets[0].Scopes, []vectors.InputScope{vectors.ScopeFull}) || f.viewer.Principal != "client" || f.viewer.Admin {
		t.Fatalf("request mapping %+v viewer %+v", f.text, f.viewer)
	}
	var out searchView
	decode(t, rec, &out)
	if out.Set.Fusion != "rrf" || len(out.Set.Spaces) != 2 || !reflect.DeepEqual(out.Set.Spaces[1].Scopes, []vectors.InputScope{vectors.ScopeText}) {
		t.Fatalf("response %+v", out.Set)
	}
	// The legacy hybrid contract still accepts a single text space only.
	rec = h.do("POST", "/v1/search/hybrid", clientToken, `{"text":`+body+`,"image":{"space_id":"visual","asset_id":"`+assetID+`"}}`, nil)
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "invalid_argument" {
		t.Fatalf("nested targets: %d %s", rec.Code, rec.Body)
	}
}
