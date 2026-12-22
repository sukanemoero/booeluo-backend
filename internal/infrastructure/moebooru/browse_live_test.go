package moebooru_test

// Live BFF reads and edits against a disposable Moebooru (same opt-in
// variables as TestLive). It uploads one post, browses it, edits tags,
// rating and source (unguarded: the stock image has no conditional update)
// and soft-deletes it.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/clienttest"
)

func TestLiveBrowse(t *testing.T) {
	cfg := liveConfig(t)
	key := cfg.Auth.APIKey.Reveal()
	c := liveClient(t, cfg)
	ctx := context.Background()
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	tag := "booeluo_bff_" + hex.EncodeToString(rnd[:])

	data := clienttest.PNG(t, 40, 30)
	res, err := c.Upload(ctx, clienttest.Request(data, "bff.png", tag))
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	id := res.PostID

	page, err := c.SearchPosts(ctx, booru.PostQuery{Tags: tag, Page: 1, Limit: 5})
	if err != nil || len(page.Posts) != 1 || page.Posts[0].ID != id || page.HasMore {
		t.Fatalf("search %+v %v", page, err)
	}
	page, err = c.SearchPosts(ctx, booru.PostQuery{Tags: "-" + tag + " order:id_desc", Page: 1, Limit: 1})
	if err != nil {
		t.Fatalf("exclusion: %v", err)
	}
	if len(page.Posts) == 1 && page.Posts[0].ID == id {
		t.Fatal("exclusion returned the post")
	}
	p, types, err := c.GetPost(ctx, id)
	if err != nil || p.ID != id || !slices.Contains(p.Tags, tag) || types[tag] != "general" || p.PreviewURL == "" {
		t.Fatalf("get %+v %v %v", p, types, err)
	}
	tags, err := c.Tags(ctx, booru.TagQuery{Prefix: tag, Limit: 5})
	if err != nil || len(tags) != 1 || tags[0].Name != tag || tags[0].Type != "general" {
		t.Fatalf("tags %+v %v", tags, err)
	}
	if _, err := c.Pools(ctx, "", 1); err != nil {
		t.Fatalf("pools: %v", err)
	}
	_, _, err = c.Pool(ctx, 987654321, 1, 5)
	liveExpect(t, err, booru.ErrNotFound, key)
	if users, err := c.FavoritedBy(ctx, id); err != nil || len(users) != 0 {
		t.Fatalf("favorites %v %v", users, err)
	}
	for _, v := range []booru.MediaVariant{booru.MediaPreview, booru.MediaOriginal} {
		rc, err := c.OpenMedia(ctx, p, v)
		if err != nil {
			t.Fatalf("media %s: %v", v, err)
		}
		b, _ := io.ReadAll(io.LimitReader(rc, 1<<20))
		rc.Close()
		if len(b) < 8 {
			t.Fatalf("media %s %d bytes", v, len(b))
		}
	}

	// Unguarded edit: merge semantics keep the existing tags.
	src := "https://example.invalid/bff"
	added := tag + "_added"
	if err := c.UpdatePost(ctx, id, booru.PostEdit{AddTags: []string{added}, Rating: booru.RatingQuestionable, Source: &src}); err != nil {
		t.Fatalf("update: %v", err)
	}
	p2, _, err := c.GetPost(ctx, id)
	if err != nil || !slices.Contains(p2.Tags, tag) || !slices.Contains(p2.Tags, added) || p2.Rating != booru.RatingQuestionable ||
		p2.Source != src || p2.Change <= p.Change {
		t.Fatalf("after update %+v %v", p2, err)
	}
	if err := c.UpdatePost(ctx, id, booru.PostEdit{RemoveTags: []string{added}}); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if p3, _, _ := c.GetPost(ctx, id); slices.Contains(p3.Tags, added) || !slices.Contains(p3.Tags, tag) {
		t.Fatalf("after remove %+v", p3.Tags)
	}
	// Soft delete; a second call succeeds ("already deleted").
	if err := c.DeletePost(ctx, id, "booeluo BFF live test"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := c.DeletePost(ctx, id, "booeluo BFF live test"); err != nil {
		t.Fatalf("delete again: %v", err)
	}
	if p4, _, err := c.GetPost(ctx, id); err == nil && p4.Status != booru.PostDeleted {
		t.Fatalf("not deleted: %+v", p4)
	}
}
