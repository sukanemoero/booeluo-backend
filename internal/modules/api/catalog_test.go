package api

import (
	"context"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

type fakeCatalog struct{ c views.SearchCatalog }

func (f fakeCatalog) SearchCatalog(context.Context) (views.SearchCatalog, error) { return f.c, nil }

func TestSearchSpacesCatalog(t *testing.T) {
	cat := fakeCatalog{c: views.SearchCatalog{
		Spaces: []views.SearchSpace{{ID: "p2-visual", Dimension: 1536, Metric: "cosine",
			Members: []views.SpaceMember{{ProfileID: "emb-1", Role: "both", InputScopes: []string{"full", "text"}}}}},
		RerankProfiles: []views.ProfileRef{{ID: "rr-1", Capability: "rerank"}}}}
	// Without the knowledge service or the catalog: 503 not_enabled.
	h := newS7a(t, nil, func(s *Stores) { s.Catalog = cat })
	if rec := h.do("GET", "/v1/search/spaces", clientToken, "", nil); rec.Code != 503 || !strings.Contains(rec.Body.String(), "not_enabled") {
		t.Fatalf("no knowledge = %d %s", rec.Code, rec.Body)
	}
	h = newS7a(t, nil, func(s *Stores) { s.Knowledge = &fakeKnowledge{} })
	if rec := h.do("GET", "/v1/search/spaces", clientToken, "", nil); rec.Code != 503 {
		t.Fatalf("no catalog = %d", rec.Code)
	}
	h = newS7a(t, nil, func(s *Stores) { s.Knowledge, s.Catalog = &fakeKnowledge{}, cat })
	if rec := h.do("GET", "/v1/search/spaces", "", "", nil); rec.Code != 401 {
		t.Fatalf("anonymous = %d", rec.Code)
	}
	rec := h.do("GET", "/v1/search/spaces", clientToken, "", nil)
	var got views.SearchCatalog
	decode(t, rec, &got)
	if rec.Code != 200 || len(got.Spaces) != 1 || got.Spaces[0].Members[0].Role != "both" || got.RerankProfiles[0].ID != "rr-1" {
		t.Fatalf("catalog = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/search/spaces?x=1", clientToken, "", nil); rec.Code != 400 {
		t.Fatalf("unknown param = %d", rec.Code)
	}
}

func TestAssetDetailGraphLink(t *testing.T) {
	h := newS7a(t, nil, nil)
	node := "11111111-2222-4333-8444-555555555555"
	h.views.detail = &views.AssetDetail{ID: assetA, CurrentRevision: 1, GraphNodeID: &node}
	rec := h.do("GET", "/v1/assets/"+assetA, clientToken, "", nil)
	var d views.AssetDetail
	decode(t, rec, &d)
	if rec.Code != 200 || d.GraphNodeID == nil || d.Links["graph"] != "/v1/graph/nodes/"+node+"/neighborhood" {
		t.Fatalf("detail = %d %s", rec.Code, rec.Body)
	}
	h.views.detail = &views.AssetDetail{ID: assetA, CurrentRevision: 1}
	rec = h.do("GET", "/v1/assets/"+assetA, clientToken, "", nil)
	if strings.Contains(rec.Body.String(), "graph") {
		t.Fatalf("graph link without node: %s", rec.Body)
	}
}
