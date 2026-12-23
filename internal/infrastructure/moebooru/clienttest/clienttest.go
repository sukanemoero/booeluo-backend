// Package clienttest is the behavioral contract suite of booru.Client. It
// runs against the deterministic mock, the Moebooru adapter with a fake
// upstream, and (env-gated) a real Moebooru, so the three agree on the
// outcomes callers depend on.
//
// It uploads synthetic, unique PNG images only.
package clienttest

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// Harness describes the client under test.
type Harness struct {
	Client booru.Client
	// MaxUploadBytes is the client's configured upload limit.
	MaxUploadBytes int64
	// TagPrefix makes tags unique per run (a real Booru keeps old posts).
	TagPrefix string
	// FindAttempts bounds FindByMD5 polling for a new post (default 10,
	// 300ms apart): a real Booru may need a moment.
	FindAttempts int
}

// PNG returns a unique synthetic w×h PNG.
func PNG(t testing.TB, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	noise := make([]byte, w*h*3)
	if _, err := rand.Read(noise); err != nil {
		t.Fatal(err)
	}
	for i := range w * h {
		img.Pix[i*4], img.Pix[i*4+1], img.Pix[i*4+2], img.Pix[i*4+3] = noise[i*3], noise[i*3+1], noise[i*3+2], 0xff
	}
	img.Set(0, 0, color.NRGBA{1, 2, 3, 0xff})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// MD5 is the lower-case hex MD5 of b.
func MD5(b []byte) string {
	s := md5.Sum(b)
	return hex.EncodeToString(s[:])
}

// Request builds an UploadRequest for data.
func Request(data []byte, name string, tags ...string) booru.UploadRequest {
	return booru.UploadRequest{Body: bytes.NewReader(data), Size: int64(len(data)), Filename: name, Tags: tags,
		Rating: booru.RatingSafe, Source: "booeluo clienttest"}
}

// Find polls FindByMD5 until a post appears or attempts run out.
func Find(t testing.TB, c booru.Client, md5 string, attempts int) []booru.Post {
	t.Helper()
	if attempts <= 0 {
		attempts = 10
	}
	for i := range attempts {
		posts, err := c.FindByMD5(context.Background(), md5)
		if err != nil {
			t.Fatalf("FindByMD5: %v", err)
		}
		if len(posts) > 0 {
			return posts
		}
		if i < attempts-1 {
			time.Sleep(300 * time.Millisecond)
		}
	}
	return nil
}

// Run runs the suite.
func Run(t *testing.T, h Harness) {
	c := h.Client
	ctx := context.Background()
	tag := func(s string) string { return strings.ToLower(h.TagPrefix + s) }

	t.Run("probe", func(t *testing.T) {
		if err := c.Probe(ctx); err != nil {
			t.Fatal(err)
		}
	})

	data := PNG(t, 48, 32)
	sum := MD5(data)
	var post booru.Post
	t.Run("upload_find_read", func(t *testing.T) {
		res, err := c.Upload(ctx, Request(data, "a.png", tag("first"), tag("second")))
		if err != nil {
			t.Fatal(err)
		}
		if res.PostID <= 0 || res.Duplicate {
			t.Fatalf("result = %+v", res)
		}
		posts := Find(t, c, sum, h.FindAttempts)
		if len(posts) != 1 || posts[0].ID != res.PostID {
			t.Fatalf("FindByMD5 = %+v", posts)
		}
		post = posts[0]
		if post.MD5 != sum || post.FileURL == "" || post.Width != 48 || post.Height != 32 || post.FileSize != int64(len(data)) ||
			post.Rating != booru.RatingSafe || post.Source != "booeluo clienttest" || post.Change <= 0 || post.CreatedAt.IsZero() ||
			(post.Status != booru.PostActive && post.Status != booru.PostPending) ||
			!slices.Contains(post.Tags, tag("first")) || !slices.Contains(post.Tags, tag("second")) {
			t.Fatalf("post = %+v", post)
		}
		got, err := c.GetPosts(ctx, []int64{res.PostID, res.PostID, 999999999})
		if err != nil || len(got) != 1 || got[0].ID != res.PostID || got[0].MD5 != sum {
			t.Fatalf("GetPosts = %+v, %v", got, err)
		}
		rc, err := c.OpenOriginal(ctx, post)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(b, data) || MD5(b) != post.MD5 {
			t.Fatalf("original: %d bytes, err %v", len(b), err)
		}
	})
	if post.ID == 0 {
		return
	}

	t.Run("post_metadata", func(t *testing.T) {
		got, types, err := c.GetPostMetadata(ctx, []int64{post.ID, post.ID, 999999997})
		if err != nil || len(got) != 1 {
			t.Fatalf("GetPostMetadata = %+v, %v", got, err)
		}
		p := got[0]
		if p.ID != post.ID || p.MD5 != post.MD5 || p.FileSize != post.FileSize || p.Width != post.Width || p.Height != post.Height ||
			p.Rating != post.Rating || p.Source != post.Source || p.Status != post.Status || !slices.Equal(p.Tags, post.Tags) ||
			p.Change != post.Change || !p.CreatedAt.Equal(post.CreatedAt) {
			t.Fatalf("GetPostMetadata post = %+v, GetPosts/FindByMD5 post = %+v", p, post)
		}
		// Types only for the post's tags, as reported: a new tag is
		// general (upstream's type of a tag created by an upload).
		for name, ty := range types {
			if !slices.Contains(p.Tags, name) || ty == "" {
				t.Fatalf("type %q=%q is not a reported type of a post tag (%q)", name, ty, p.Tags)
			}
		}
		for _, name := range []string{tag("first"), tag("second")} {
			if types[name] != "general" {
				t.Fatalf("type of %q = %q, want general (types %v)", name, types[name], types)
			}
		}
		if got, types, err := c.GetPostMetadata(ctx, []int64{999999996}); err != nil || len(got) != 0 || len(types) != 0 {
			t.Fatalf("GetPostMetadata(unknown) = %+v, %v, %v", got, types, err)
		}
		if got, types, err := c.GetPostMetadata(ctx, nil); err != nil || len(got) != 0 || len(types) != 0 {
			t.Fatalf("GetPostMetadata(nil) = %+v, %v, %v", got, types, err)
		}
		ids := make([]int64, booru.MaxPostsPerRequest+1)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		for _, bad := range [][]int64{ids, {0}, {-1}} {
			if _, _, err := c.GetPostMetadata(ctx, bad); !errors.Is(err, booru.ErrInvalidInput) {
				t.Errorf("GetPostMetadata(%d ids): %v", len(bad), err)
			}
		}
	})

	t.Run("duplicate_without_tags", func(t *testing.T) {
		res, err := c.Upload(ctx, Request(data, "again.png"))
		if err != nil || !res.Duplicate || res.PostID != post.ID {
			t.Fatalf("duplicate = %+v, %v", res, err)
		}
		got, err := c.GetPosts(ctx, []int64{post.ID})
		if err != nil || len(got) != 1 || !slices.Equal(got[0].Tags, post.Tags) {
			t.Fatalf("tags changed by a tagless duplicate: %+v, %v", got, err)
		}
	})

	t.Run("duplicate_merges_tags", func(t *testing.T) {
		res, err := c.Upload(ctx, Request(data, "again.png", tag("merged")))
		if err != nil || !res.Duplicate || res.PostID != post.ID {
			t.Fatalf("duplicate = %+v, %v", res, err)
		}
		got, err := c.GetPosts(ctx, []int64{post.ID})
		if err != nil || len(got) != 1 || !slices.Contains(got[0].Tags, tag("merged")) || got[0].Change <= post.Change {
			t.Fatalf("merge: %+v, %v", got, err)
		}
	})

	t.Run("refused_before_sending", func(t *testing.T) {
		other := PNG(t, 8, 8)
		cases := []struct {
			name string
			req  booru.UploadRequest
			want error
		}{
			{"empty", booru.UploadRequest{Body: bytes.NewReader(nil), Size: 0}, booru.ErrInvalidInput},
			{"nil body", booru.UploadRequest{Size: 1}, booru.ErrInvalidInput},
			{"too large", booru.UploadRequest{Body: bytes.NewReader(other), Size: h.MaxUploadBytes + 1}, booru.ErrTooLarge},
			{"space in tag", Request(other, "x.png", "a b"), booru.ErrInvalidInput},
			{"empty tag", Request(other, "x.png", ""), booru.ErrInvalidInput},
			{"metatag pool", Request(other, "x.png", "pool:1"), booru.ErrInvalidInput},
			{"metatag parent", Request(other, "x.png", "parent:1"), booru.ErrInvalidInput},
			{"metatag rating", Request(other, "x.png", "Rating:e"), booru.ErrInvalidInput},
			{"bare rating", Request(other, "x.png", "e"), booru.ErrInvalidInput},
			{"metatag hold", Request(other, "x.png", "hold"), booru.ErrInvalidInput},
			{"metatag unhold", Request(other, "x.png", "UNHOLD"), booru.ErrInvalidInput},
			{"metatag show", Request(other, "x.png", "show"), booru.ErrInvalidInput},
			{"metatag hide", Request(other, "x.png", "hide"), booru.ErrInvalidInput},
			{"metatag flag", Request(other, "x.png", "+flag"), booru.ErrInvalidInput},
			{"metatag source", Request(other, "x.png", "source:http://example.invalid/x"), booru.ErrInvalidInput},
			{"metatag child", Request(other, "x.png", "child:2"), booru.ErrInvalidInput},
			{"metatag -pool", Request(other, "x.png", "-pool:3"), booru.ErrInvalidInput},
			{"percent in tag", Request(other, "x.png", "100%"), booru.ErrInvalidInput},
			{"comma in tag", Request(other, "x.png", "a,b"), booru.ErrInvalidInput},
			{"bad rating", func() booru.UploadRequest { r := Request(other, "x.png"); r.Rating = "x"; return r }(), booru.ErrInvalidInput},
			{"control in source", func() booru.UploadRequest { r := Request(other, "x.png"); r.Source = "a\nb"; return r }(), booru.ErrInvalidInput},
			{"quote in name", Request(other, `x".png`), booru.ErrInvalidInput},
		}
		for _, tc := range cases {
			if _, err := c.Upload(ctx, tc.req); !errors.Is(err, tc.want) {
				t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
			}
		}
		if posts, err := c.FindByMD5(ctx, MD5(other)); err != nil || len(posts) != 0 {
			t.Errorf("refused upload created a post: %+v, %v", posts, err)
		}
		for _, bad := range []string{"", "xyz", strings.ToUpper(sum), sum + "0", "md5:" + sum} {
			if _, err := c.FindByMD5(ctx, bad); !errors.Is(err, booru.ErrInvalidInput) {
				t.Errorf("FindByMD5(%q): %v", bad, err)
			}
		}
		ids := make([]int64, booru.MaxPostsPerRequest+1)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		if _, err := c.GetPosts(ctx, ids); !errors.Is(err, booru.ErrInvalidInput) {
			t.Errorf("GetPosts(101 ids): %v", err)
		}
		if _, err := c.GetPosts(ctx, []int64{0}); !errors.Is(err, booru.ErrInvalidInput) {
			t.Errorf("GetPosts(0): %v", err)
		}
		if got, err := c.GetPosts(ctx, nil); err != nil || len(got) != 0 {
			t.Errorf("GetPosts(nil) = %v, %v", got, err)
		}
		if _, err := c.OpenOriginal(ctx, booru.Post{ID: post.ID, MD5: post.MD5}); !errors.Is(err, booru.ErrNotFound) {
			t.Errorf("OpenOriginal without file URL: %v", err)
		}
	})

	t.Run("missing", func(t *testing.T) {
		if posts, err := c.FindByMD5(ctx, MD5(PNG(t, 4, 4))); err != nil || len(posts) != 0 {
			t.Fatalf("FindByMD5(unknown) = %+v, %v", posts, err)
		}
		if got, err := c.GetPosts(ctx, []int64{999999998}); err != nil || len(got) != 0 {
			t.Fatalf("GetPosts(unknown) = %+v, %v", got, err)
		}
	})
}
