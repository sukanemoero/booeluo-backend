package moebooru_test

// Live tests against a real Moebooru (the pinned revision). They are
// skipped unless BOOELUO_TEST_MOEBOORU_URL, BOOELUO_TEST_MOEBOORU_USER and
// BOOELUO_TEST_MOEBOORU_API_KEY (or BOOELUO_TEST_MOEBOORU_API_KEY_FILE)
// are set. The account needs level >= 30 (Privileged) so uploads become
// active. They upload synthetic images only, with tags prefixed
// booeluo_live_<random>; point them at a disposable instance.
// TestLive/post_metadata_edits also edits its own post (post/update.json:
// tags, rating, source) and the type of its own tags (tag/update.json,
// member level), outside the adapter (which never edits posts).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/clienttest"
)

func liveConfig(t *testing.T) config.BooruConfig {
	t.Helper()
	endpoint, user := os.Getenv("BOOELUO_TEST_MOEBOORU_URL"), os.Getenv("BOOELUO_TEST_MOEBOORU_USER")
	key := os.Getenv("BOOELUO_TEST_MOEBOORU_API_KEY")
	if f := os.Getenv("BOOELUO_TEST_MOEBOORU_API_KEY_FILE"); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read BOOELUO_TEST_MOEBOORU_API_KEY_FILE: %v", err)
		}
		key = strings.TrimSpace(string(b))
	}
	if endpoint == "" || user == "" || key == "" {
		t.Skip("set BOOELUO_TEST_MOEBOORU_URL, BOOELUO_TEST_MOEBOORU_USER and BOOELUO_TEST_MOEBOORU_API_KEY(_FILE)")
	}
	return config.BooruConfig{
		Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "live-test", Endpoint: endpoint,
		Auth: config.BooruAuthConfig{Username: user, APIKey: config.NewSecret(key)},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: 5 * time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: 2 * time.Minute,
			MaxUploadBytes: 64 << 20, MaxOriginalBytes: 64 << 20, MaxResponseBytes: 4 << 20},
	}
}

func liveClient(t *testing.T, cfg config.BooruConfig) *moebooru.Client {
	t.Helper()
	c, err := moebooru.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// liveExpect asserts the class and that the key never appears.
func liveExpect(t *testing.T, err, class error, key string) {
	t.Helper()
	if !errors.Is(err, class) {
		t.Fatalf("err = %v, want %v", err, class)
	}
	if strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "api_key") {
		t.Fatal("error leaks credentials")
	}
}

// jpegWithComment returns a synthetic JPEG carrying a COM segment, which
// upstream strips (jhead -dc) before computing the stored MD5.
func jpegWithComment(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 32, 24))
	if _, err := rand.Read(img.Pix); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	comment := []byte("booeluo live test comment segment")
	seg := []byte{0xff, 0xfe, byte((len(comment) + 2) >> 8), byte(len(comment) + 2)}
	out := append([]byte{}, b[:2]...)
	out = append(out, seg...)
	out = append(out, comment...)
	return append(out, b[2:]...)
}

func TestLive(t *testing.T) {
	cfg := liveConfig(t)
	key := cfg.Auth.APIKey.Reveal()
	c := liveClient(t, cfg)
	ctx := context.Background()
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	prefix := "booeluo_live_" + hex.EncodeToString(rnd[:]) + "_"

	clienttest.Run(t, clienttest.Harness{Client: c, MaxUploadBytes: cfg.HTTP.MaxUploadBytes, TagPrefix: prefix, FindAttempts: 20})

	t.Run("jpeg_metadata_stripped", func(t *testing.T) {
		data := jpegWithComment(t)
		sub := clienttest.MD5(data)
		res, err := c.Upload(ctx, clienttest.Request(data, "exif.jpg", prefix+"jpeg"))
		if err != nil || res.Duplicate {
			t.Fatalf("%+v %v", res, err)
		}
		posts, err := c.GetPosts(ctx, []int64{res.PostID})
		if err != nil || len(posts) != 1 {
			t.Fatalf("%+v %v", posts, err)
		}
		p := posts[0]
		if p.MD5 == sub || p.FileSize >= int64(len(data)) {
			t.Fatalf("stored md5/size not transformed: %+v", p)
		}
		if f, err := c.FindByMD5(ctx, sub); err != nil || len(f) != 0 {
			t.Fatalf("found by submitted md5: %+v %v", f, err)
		}
		if f := clienttest.Find(t, c, p.MD5, 5); len(f) != 1 || f[0].ID != p.ID {
			t.Fatalf("not found by stored md5: %+v", f)
		}
		rc, err := c.OpenOriginal(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || clienttest.MD5(b) != p.MD5 || int64(len(b)) != p.FileSize {
			t.Fatalf("served %d bytes md5 %s, reported %s / %d (%v)", len(b), clienttest.MD5(b), p.MD5, p.FileSize, err)
		}
		// The same submitted bytes again: duplicate of the stored post.
		res2, err := c.Upload(ctx, clienttest.Request(data, "exif.jpg"))
		if err != nil || !res2.Duplicate || res2.PostID != p.ID {
			t.Fatalf("re-upload = %+v %v", res2, err)
		}
	})

	t.Run("source_url_with_file_is_not_fetched", func(t *testing.T) {
		data := clienttest.PNG(t, 8, 8)
		req := clienttest.Request(data, "s.png")
		req.Source = "http://192.0.2.1/never-fetched.png"
		start := time.Now()
		res, err := c.Upload(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		posts, err := c.GetPosts(ctx, []int64{res.PostID})
		if err != nil || len(posts) != 1 || posts[0].Source != req.Source || posts[0].MD5 != clienttest.MD5(data) {
			t.Fatalf("%+v %v", posts, err)
		}
		if d := time.Since(start); d > 10*time.Second {
			t.Fatalf("upload took %s: source fetched?", d)
		}
	})

	t.Run("post_metadata_edits", func(t *testing.T) {
		liveMetadataEdits(t, c, cfg, prefix)
	})

	t.Run("unauthorized", func(t *testing.T) {
		for name, mutate := range map[string]func(*config.BooruConfig){
			"bad key":      func(c *config.BooruConfig) { c.Auth.APIKey = config.NewSecret("x" + key) },
			"unknown user": func(c *config.BooruConfig) { c.Auth.Username = "booeluo_no_such_user_" + hex.EncodeToString(rnd[:]) },
		} {
			bad := cfg
			mutate(&bad)
			bc := liveClient(t, bad)
			liveExpect(t, bc.Probe(ctx), booru.ErrUnauthorized, key)
			_, err := bc.FindByMD5(ctx, strings.Repeat("0", 32))
			liveExpect(t, err, booru.ErrUnauthorized, key)
			_, _, err = bc.GetPostMetadata(ctx, []int64{1})
			liveExpect(t, err, booru.ErrUnauthorized, key)
			data := clienttest.PNG(t, 8, 8)
			_, err = bc.Upload(ctx, clienttest.Request(data, "u.png", prefix+"unauth"))
			liveExpect(t, err, booru.ErrUnauthorized, key)
			if p, err := c.FindByMD5(ctx, clienttest.MD5(data)); err != nil || len(p) != 0 {
				t.Fatalf("%s: rejected upload created a post: %+v %v", name, p, err)
			}
		}
	})

	t.Run("timeout_after_body_sent_is_uncertain", func(t *testing.T) {
		if testing.Short() {
			t.Skip("short")
		}
		data := clienttest.PNG(t, 1600, 1600)
		short := cfg
		short.HTTP.UploadTimeout = 250 * time.Millisecond
		sc := liveClient(t, short)
		_, err := sc.Upload(ctx, clienttest.Request(data, "big.png", prefix+"timeout"))
		liveExpect(t, err, booru.ErrUncertain, key)
		// Upstream keeps processing: the post appears later.
		if p := clienttest.Find(t, c, clienttest.MD5(data), 60); len(p) != 1 {
			t.Fatal("post of the uncertain upload never appeared")
		} else {
			t.Logf("uncertain upload became post %d", p[0].ID)
		}
	})
}

// liveEdit POSTs an authenticated form to a Moebooru JSON endpoint (test
// edits only; the adapter never edits posts or tags).
func liveEdit(t *testing.T, cfg config.BooruConfig, path string, form url.Values) {
	t.Helper()
	form.Set("username", cfg.Auth.Username)
	form.Set("api_key", cfg.Auth.APIKey.Reveal())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.Endpoint, "/")+path, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, errors.Unwrap(err))
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s: %d %.200s", path, resp.StatusCode, body)
	}
}

// liveMetadataEdits verifies against the real Moebooru what the metadata
// worker relies on: tag types as reported (a type set with a type prefix
// on upload and one changed with tag/update), a source-only edit that does
// not advance the change sequence, and tag and rating edits that do.
func liveMetadataEdits(t *testing.T, c *moebooru.Client, cfg config.BooruConfig, prefix string) {
	ctx := context.Background()
	plain, artist, char := prefix+"meta_plain", prefix+"meta_artist", prefix+"meta_char"
	data := clienttest.PNG(t, 20, 10)
	// "artist:<name>" on upload creates the tag with the artist type
	// (Tag.find_or_create_by_name); the post's tag is the bare name.
	res, err := c.Upload(ctx, clienttest.Request(data, "meta.png", plain, "artist:"+artist, char))
	if err != nil || res.Duplicate {
		t.Fatalf("%+v %v", res, err)
	}
	get := func() (booru.Post, booru.TagTypes) {
		t.Helper()
		ps, types, err := c.GetPostMetadata(ctx, []int64{res.PostID})
		if err != nil || len(ps) != 1 || ps[0].ID != res.PostID {
			t.Fatalf("GetPostMetadata = %+v, %v", ps, err)
		}
		return ps[0], types
	}
	p0, types := get()
	if !slices.Contains(p0.Tags, artist) || slices.Contains(p0.Tags, "artist:"+artist) || types[artist] != "artist" ||
		types[plain] != "general" || types[char] != "general" {
		t.Fatalf("tags %q types %v", p0.Tags, types)
	}
	for name := range types {
		if !slices.Contains(p0.Tags, name) {
			t.Fatalf("type for %q, which is not a tag of the post", name)
		}
	}
	t.Logf("initial: change=%d updated_at=%s types=%v", p0.Change, p0.UpdatedAt, types)

	// A type changed with tag/update.json is reported (upstream writes its
	// cache on save; a cache that missed the write may lag up to a day).
	liveEdit(t, cfg, "/tag/update.json", url.Values{"tag[name]": {char}, "tag[tag_type]": {"4"}})
	if _, types := get(); types[char] != "character" {
		t.Errorf("type of %q after tag/update = %q, want character (types %v)", char, types[char], types)
	}

	// Source-only edit: the source changes, the change sequence does not.
	// (A second passes first so an updated_at bump, at 1 s resolution,
	// would be visible in the log.)
	time.Sleep(1100 * time.Millisecond)
	liveEdit(t, cfg, "/post/update.json", url.Values{"id": {strconv.FormatInt(res.PostID, 10)},
		"post[source]": {"booeluo live source-only edit"}})
	p1, _ := get()
	if p1.Source != "booeluo live source-only edit" || p1.Change != p0.Change {
		t.Fatalf("source-only edit: source %q change %d (before %d)", p1.Source, p1.Change, p0.Change)
	}
	t.Logf("source-only edit: change %d -> %d, updated_at %s -> %s", p0.Change, p1.Change, p0.UpdatedAt, p1.UpdatedAt)

	// Tag edit: the change sequence advances.
	time.Sleep(1100 * time.Millisecond)
	liveEdit(t, cfg, "/post/update.json", url.Values{"id": {strconv.FormatInt(res.PostID, 10)},
		"post[tags]": {strings.Join([]string{plain, artist, char, prefix + "meta_added"}, " ")}})
	p2, types := get()
	if !slices.Contains(p2.Tags, prefix+"meta_added") || p2.Change <= p1.Change || types[artist] != "artist" ||
		types[prefix+"meta_added"] != "general" {
		t.Fatalf("tag edit: tags %q change %d (before %d) types %v", p2.Tags, p2.Change, p1.Change, types)
	}
	t.Logf("tag edit: change %d -> %d, updated_at %s -> %s", p1.Change, p2.Change, p1.UpdatedAt, p2.UpdatedAt)

	// Rating edit: the change sequence advances.
	liveEdit(t, cfg, "/post/update.json", url.Values{"id": {strconv.FormatInt(res.PostID, 10)}, "post[rating]": {"q"}})
	p3, _ := get()
	if p3.Rating != booru.RatingQuestionable || p3.Change <= p2.Change {
		t.Fatalf("rating edit: rating %q change %d (before %d)", p3.Rating, p3.Change, p2.Change)
	}
	t.Logf("rating edit: change %d -> %d, updated_at %s -> %s", p2.Change, p3.Change, p2.UpdatedAt, p3.UpdatedAt)

	// Zero tags are not possible upstream (an empty tag list becomes
	// tagme); a post's type map then only holds that tag.
	liveEdit(t, cfg, "/post/update.json", url.Values{"id": {strconv.FormatInt(res.PostID, 10)}, "post[tags]": {""}})
	p4, types := get()
	t.Logf("empty tag edit: tags %q types %v change %d", p4.Tags, types, p4.Change)
	for name := range types {
		if !slices.Contains(p4.Tags, name) {
			t.Fatalf("type for %q, which is not a tag of the post", name)
		}
	}
}
