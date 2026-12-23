package api

import (
	"slices"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
)

func TestBooruContentRatingMetadataProjection(t *testing.T) {
	h := newS7a(t, nil, nil)
	summary, categories := contentrating.Decode([]byte(`{"rating":"explicit","categories":["adult_content"]}`))
	s := contentrating.NewMetadata(summary, categories)
	h.links.links[3] = PostLink{AssetID: assetA, Revision: 1, StorageState: "stored", Visible: true, NSFW: &s}
	h.links.links[2] = PostLink{AssetID: assetQ, Revision: 1, StorageState: "stored", Visible: true, Quarantined: true, NSFW: &s}
	h.links.links[1] = PostLink{AssetID: assetID, Revision: 1, StorageState: "stored", NSFW: &s}
	rec := h.do("GET", "/v1/booru/posts", clientToken, "", nil)
	var page booruPageBody
	decode(t, rec, &page)
	if rec.Code != 200 || len(page.Posts) != 3 {
		t.Fatalf("posts %d %s", rec.Code, rec.Body)
	}
	p := page.Posts[0]
	if p.Rating != string(booru.RatingSafe) || p.Media.Original == "" || p.Processing == nil || p.Processing.Metadata == nil || p.Processing.Metadata.NSFW == nil ||
		p.Processing.Metadata.NSFW.Summary != s.Summary ||
		!slices.Equal(p.Processing.Metadata.NSFW.Categories, s.Categories) {
		t.Fatalf("metadata changed native post or media: %+v", p)
	}
	if page.Posts[1].Processing != nil || page.Posts[2].Processing != nil {
		t.Fatal("hidden metadata leaked")
	}
	rec = h.do("GET", "/v1/booru/posts/3", clientToken, "", nil)
	var detail booruPostDetailView
	decode(t, rec, &detail)
	if rec.Code != 200 || detail.Processing == nil || detail.Processing.Metadata == nil || detail.Processing.Metadata.NSFW == nil ||
		detail.Processing.Metadata.NSFW.Summary != s.Summary ||
		!slices.Equal(detail.Processing.Metadata.NSFW.Categories, s.Categories) {
		t.Fatalf("detail %d %s", rec.Code, rec.Body)
	}
	for _, id := range []string{"1", "2"} {
		rec := h.do("GET", "/v1/booru/posts/"+id, clientToken, "", nil)
		if strings.Contains(rec.Body.String(), `"nsfw"`) {
			t.Fatalf("metadata leaked for post %s", id)
		}
	}
	h.booru.posts[3].Status = booru.PostDeleted
	rec = h.do("GET", "/v1/booru/posts/3", clientToken, "", nil)
	if strings.Contains(rec.Body.String(), `"nsfw"`) {
		t.Fatal("deleted post leaked metadata")
	}
	// Optional metadata must stay absent for the old response shape.
	l := h.links.links[3]
	l.NSFW = nil
	h.links.links[3] = l
	h.booru.posts[3].Status = booru.PostActive
	rec = h.do("GET", "/v1/booru/posts/3", clientToken, "", nil)
	if rec.Code != 200 || strings.Contains(rec.Body.String(), `"metadata"`) {
		t.Fatalf("legacy shape changed: %d %s", rec.Code, rec.Body)
	}
}
