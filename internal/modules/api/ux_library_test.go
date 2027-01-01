package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

const (
	uxAssetA = "00000000-0000-4000-8000-000000000003"
	uxAssetB = "00000000-0000-4000-8000-000000000004"
	uxCharA  = "00000000-0000-4000-8000-000000000006"
	uxCharB  = "00000000-0000-4000-8000-000000000007"
)

type uxAttentionStore struct {
	JobStore
	query jobs.AttentionQuery
}

func (f *uxAttentionStore) JobAttention(_ context.Context, q jobs.AttentionQuery) ([]jobs.AttentionImage, int64, error) {
	f.query = q
	items := []jobs.AttentionImage{
		{AssetID: uxAssetA, Revision: 1, JobCount: 5, Reasons: []jobs.AttentionReason{jobs.AttentionUncertain}},
		{AssetID: uxAssetB, Revision: 1, JobCount: 1, Reasons: []jobs.AttentionReason{jobs.AttentionUncertain}},
	}
	if q.AfterAssetID != "" {
		items = items[1:]
	}
	return items, 2, nil
}

func (f *uxAttentionStore) AttentionNativeSources(context.Context, jobs.AttentionQuery) (map[int64]federation.NativeMediaLink, error) {
	return nil, nil
}

type uxCharactersReader struct {
	KnowledgeService
	query knowledge.CharacterQuery
	who   knowledge.Viewer
}

func (f *uxCharactersReader) CharactersEnabled() bool { return true }

func (f *uxCharactersReader) Characters(_ context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) ([]knowledge.Character, error) {
	f.query, f.who = q, v
	return []knowledge.Character{
		{ID: uxCharA, Name: "Aki", Aliases: []string{"アキ"}, Works: []string{"Series"}, CoverAssetID: uxAssetA, CoverRevision: 1},
	}, nil
}

func (f *uxCharactersReader) CharacterDetail(_ context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) (knowledge.Character, []knowledge.Character, []knowledge.CharacterImage, error) {
	items, _ := f.Characters(context.Background(), v, q)
	images := []knowledge.CharacterImage{{AssetID: uxAssetA, Revision: 1}, {AssetID: uxAssetB, Revision: 1}}
	if q.After != "" {
		images = images[1:]
	}
	return items[0], nil, images, nil
}

func uxRequest(s *Server, path, token string, handler func(*Server, http.ResponseWriter, *http.Request, *principal)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.Header.Set("Authorization", "Bearer "+token)
	r.SetPathValue("id", uxCharA)
	w := httptest.NewRecorder()
	s.wrap(routeSpec{http.MethodGet, r.URL.Path, authClient, false, handler}).ServeHTTP(w, r)
	return w
}

func TestUXJobAttentionCursorAndShape(t *testing.T) {
	h := newHarness(t, nil)
	st := &uxAttentionStore{JobStore: h.store}
	h.srv.st.Jobs = st
	const path = "/v1/jobs/attention?reason=uncertain&limit=1"
	w := uxRequest(h.srv, path, clientToken, (*Server).jobAttention)
	var page struct {
		Items []jobs.AttentionImage `json:"items"`
		Total int64                 `json:"total_images"`
		Next  *string               `json:"next"`
	}
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" ||
		json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Next == nil || page.Total != 2 ||
		len(page.Items) != 1 || page.Items[0].JobCount != 5 || st.query.Principal != "client" {
		t.Fatalf("first page: %d %s (%+v)", w.Code, w.Body, st.query)
	}
	cursor := "&cursor=" + url.QueryEscape(*page.Next)
	w = uxRequest(h.srv, path+cursor, clientToken, (*Server).jobAttention)
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Next != nil ||
		page.Total != 2 || len(page.Items) != 1 || page.Items[0].AssetID != uxAssetB || st.query.AfterRevision != 1 {
		t.Fatalf("second page: %d %s (%+v)", w.Code, w.Body, st.query)
	}
	tests := []struct{ path, token string }{
		{path + cursor, client2Token},
		{"/v1/jobs/attention?reason=retryable" + cursor, clientToken},
		{path + cursor + "&post_id=42", clientToken},
		{path + "&cursor=", clientToken},
		{path + "&limit=2", clientToken},
		{path + "&post_id=9007199254740992", clientToken},
	}
	for _, test := range tests {
		if w := uxRequest(h.srv, test.path, test.token, (*Server).jobAttention); w.Code != http.StatusBadRequest {
			t.Errorf("invalid query should fail: %s: %d %s", test.path, w.Code, w.Body)
		}
	}
}

func TestUXCharactersRejectIntegratedLegacyGraph(t *testing.T) {
	h := newHarness(t, nil)
	h.srv.st.Knowledge = &uxCharactersReader{}
	h.srv.st.Booru = newFakeBooru()
	h.srv.opts.AuthMode = federation.AuthModeIntegrated
	if h.srv.charactersEnabled() {
		t.Fatal("legacy graph cannot provide native character evidence")
	}
}

func TestUXCharactersImageCursorBindsCoOccurrence(t *testing.T) {
	h := newHarness(t, nil)
	st := &uxCharactersReader{}
	h.srv.st.Knowledge = st
	h.srv.st.Booru = newFakeBooru()
	w := uxRequest(h.srv, "/v1/characters?q=%E3%82%A2%E3%82%AD", clientToken, (*Server).listCharacters)
	if w.Code != 200 || st.query.Search != "アキ" || st.who.Principal != "client" || st.query.Limit != 20 {
		t.Fatalf("character search: %d %s (%+v)", w.Code, w.Body, st.query)
	}
	path := "/v1/characters/" + uxCharA + "?limit=1"
	w = uxRequest(h.srv, path+"&with="+uxCharB, clientToken, (*Server).getCharacter)
	var detail struct {
		knowledge.Character
		Related []knowledge.Character `json:"related"`
		Images  struct {
			Items []knowledge.CharacterImage `json:"items"`
			Next  *string                    `json:"next"`
		} `json:"images"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &detail) != nil || detail.ID != uxCharA ||
		detail.Related == nil || len(detail.Images.Items) != 1 || detail.Images.Next == nil || st.query.With != uxCharB {
		t.Fatalf("character detail: %d %s (%+v)", w.Code, w.Body, st.query)
	}
	cursor := "&cursor=" + url.QueryEscape(*detail.Images.Next)
	if w := uxRequest(h.srv, path+cursor, clientToken, (*Server).getCharacter); w.Code != 400 {
		t.Fatalf("a co-occurrence cursor must not paginate an unfiltered detail: %d %s", w.Code, w.Body)
	}
	if w := uxRequest(h.srv, path+"&with="+uxCharB+cursor, clientToken, (*Server).getCharacter); w.Code != 200 || st.query.After != uxAssetA {
		t.Fatalf("continuation: %d %s (%+v)", w.Code, w.Body, st.query)
	}
}

type uxAttentionCore struct {
	calls []int
}

func (c *uxAttentionCore) ReadNativeMediaSources(_ context.Context, ids []int64, _ secrets.Secret) (map[int64]federation.NativeMediaSource, error) {
	c.calls = append(c.calls, len(ids))
	out := make(map[int64]federation.NativeMediaSource)
	for _, id := range ids {
		if id != 2 {
			out[id] = federation.NativeMediaSource{PostID: id}
		}
	}
	out[3] = federation.NativeMediaSource{PostID: 3, IngestionID: "changed"}
	return out, nil
}

func TestUXAttentionNativeBatchesOmitHiddenAndChangedSources(t *testing.T) {
	local := make(map[int64]federation.NativeMediaLink)
	for id := int64(1); id <= 65; id++ {
		local[id] = federation.NativeMediaLink{AssetID: fmt.Sprintf("asset-%d", id), Source: federation.NativeMediaSource{PostID: id}}
	}
	core := &uxAttentionCore{}
	got, err := authorizedAttentionAssets(t.Context(), core, secrets.New("fixture"), local)
	if err != nil || len(core.calls) != 2 || core.calls[0] != 64 || core.calls[1] != 1 ||
		len(got) != 63 || got[0] != "asset-1" || got[1] != "asset-4" {
		t.Fatalf("scoped result: %+v from batches %v, err=%v", got, core.calls, err)
	}
}
