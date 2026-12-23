package mock_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/clienttest"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/mock"
)

func TestContract(t *testing.T) {
	clienttest.Run(t, clienttest.Harness{Client: mock.New(mock.Options{MaxUploadBytes: 1 << 20}), MaxUploadBytes: 1 << 20, FindAttempts: 1})
}

var ctx = context.Background()

func TestDeterministic(t *testing.T) {
	data := clienttest.PNG(t, 4, 4)
	run := func() booru.Post {
		m := mock.New(mock.Options{StartID: 7})
		res, err := m.Upload(ctx, clienttest.Request(data, "a.png", "b", "a"))
		if err != nil || res.PostID != 7 {
			t.Fatalf("%+v %v", res, err)
		}
		p, _ := m.GetPosts(ctx, []int64{7})
		return p[0]
	}
	a, b := run(), run()
	if !slices.Equal(a.Tags, []string{"a", "b"}) || a.CreatedAt != mock.Epoch.Add(7e9) {
		t.Fatalf("post = %+v", a)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("not deterministic: %+v vs %+v", a, b)
	}
}

func TestDelayedVisibility(t *testing.T) {
	m := mock.New(mock.Options{VisibilityDelay: 2})
	data := clienttest.PNG(t, 4, 4)
	res, err := m.Upload(ctx, clienttest.Request(data, "a.png"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if p, err := m.FindByMD5(ctx, clienttest.MD5(data)); err != nil || len(p) != 0 {
			t.Fatalf("lookup %d: %+v %v", i, p, err)
		}
	}
	if p, err := m.FindByMD5(ctx, clienttest.MD5(data)); err != nil || len(p) != 1 || p[0].ID != res.PostID {
		t.Fatalf("third lookup: %+v %v", p, err)
	}
	// GetPosts is not delayed.
	if p, _ := m.GetPosts(ctx, []int64{res.PostID}); len(p) != 1 {
		t.Fatal("GetPosts delayed")
	}
}

func TestUncertainCreates(t *testing.T) {
	m := mock.New(mock.Options{})
	data := clienttest.PNG(t, 4, 4)
	m.FailNext(mock.OpUpload, mock.FaultUncertain)
	if _, err := m.Upload(ctx, clienttest.Request(data, "a.png", "t1")); !errors.Is(err, booru.ErrUncertain) {
		t.Fatalf("err = %v", err)
	}
	p, err := m.FindByMD5(ctx, clienttest.MD5(data))
	if err != nil || len(p) != 1 {
		t.Fatalf("post not created: %+v %v", p, err)
	}
	// A retry without tags is answered as duplicate and merges nothing.
	res, err := m.Upload(ctx, clienttest.Request(data, "a.png"))
	if err != nil || !res.Duplicate || res.PostID != p[0].ID || len(m.TagMerges()) != 0 {
		t.Fatalf("retry = %+v %v merges %v", res, err, m.TagMerges())
	}
	// FaultUncertainNoEffect creates nothing.
	other := clienttest.PNG(t, 4, 4)
	m.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	if _, err := m.Upload(ctx, clienttest.Request(other, "b.png")); !errors.Is(err, booru.ErrUncertain) {
		t.Fatal(err)
	}
	if p, _ := m.FindByMD5(ctx, clienttest.MD5(other)); len(p) != 0 {
		t.Fatal("no-effect fault created a post")
	}
}

func TestFaultsHaveNoEffect(t *testing.T) {
	for f, want := range map[mock.Fault]error{
		mock.FaultThrottled: booru.ErrThrottled, mock.FaultUnauthorized: booru.ErrUnauthorized,
		mock.FaultUnavailable: booru.ErrUnavailable, mock.FaultInvalidInput: booru.ErrInvalidInput,
		mock.FaultUnsupported: booru.ErrUnsupported,
	} {
		m := mock.New(mock.Options{})
		data := clienttest.PNG(t, 4, 4)
		m.FailNext(mock.OpUpload, f)
		if _, err := m.Upload(ctx, clienttest.Request(data, "a.png")); !errors.Is(err, want) || mock.ErrClass(err) != want {
			t.Errorf("fault %d: %v", f, err)
		}
		if p, _ := m.FindByMD5(ctx, clienttest.MD5(data)); len(p) != 0 {
			t.Errorf("fault %d created a post", f)
		}
		for _, op := range []mock.Op{mock.OpProbe, mock.OpFindByMD5, mock.OpGetPosts, mock.OpOpenOriginal} {
			m.FailNext(op, f)
		}
		if err := m.Probe(ctx); !errors.Is(err, want) {
			t.Errorf("probe %d: %v", f, err)
		}
		if _, err := m.FindByMD5(ctx, clienttest.MD5(data)); !errors.Is(err, want) {
			t.Errorf("find %d: %v", f, err)
		}
		if _, err := m.GetPosts(ctx, []int64{1}); !errors.Is(err, want) {
			t.Errorf("get %d: %v", f, err)
		}
		if _, err := m.OpenOriginal(ctx, booru.Post{FileURL: "/x"}); !errors.Is(err, want) {
			t.Errorf("open %d: %v", f, err)
		}
		// One fault per call: the next call succeeds.
		if err := m.Probe(ctx); err != nil {
			t.Errorf("after fault %d: %v", f, err)
		}
	}
}

func TestUnauthorized(t *testing.T) {
	m := mock.New(mock.Options{})
	m.SetAuthorized(false)
	data := clienttest.PNG(t, 4, 4)
	if err := m.Probe(ctx); !errors.Is(err, booru.ErrUnauthorized) {
		t.Fatal(err)
	}
	if _, err := m.Upload(ctx, clienttest.Request(data, "a.png")); !errors.Is(err, booru.ErrUnauthorized) {
		t.Fatal(err)
	}
	m.SetAuthorized(true)
	if p, _ := m.FindByMD5(ctx, clienttest.MD5(data)); len(p) != 0 {
		t.Fatal("unauthorized upload created a post")
	}
}

// Transform emulates JPEG metadata stripping: stored MD5 differs from the
// submitted bytes, FindByMD5 of the submitted MD5 is empty, and duplicate
// detection uses the stored content.
func TestStoredTransform(t *testing.T) {
	marker := []byte("COMMENT-SEGMENT")
	m := mock.New(mock.Options{Transform: func(b []byte) []byte { return bytes.ReplaceAll(b, marker, nil) }})
	data := append(clienttest.PNG(t, 4, 4), marker...)
	res, err := m.Upload(ctx, clienttest.Request(data, "a.jpg", "x"))
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := m.FindByMD5(ctx, clienttest.MD5(data)); len(p) != 0 {
		t.Fatal("found by submitted md5")
	}
	stored, _ := m.Stored(res.PostID)
	p, _ := m.FindByMD5(ctx, clienttest.MD5(stored))
	if len(p) != 1 || p[0].MD5 == clienttest.MD5(data) || p[0].FileSize != int64(len(stored)) {
		t.Fatalf("post = %+v", p)
	}
	rc, err := m.OpenOriginal(ctx, p[0])
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	if clienttest.MD5(b) != p[0].MD5 {
		t.Fatal("served bytes do not match reported md5")
	}
	// Re-upload of the same submitted bytes is a duplicate, tags merged.
	res2, err := m.Upload(ctx, clienttest.Request(data, "a.jpg", "y"))
	if err != nil || !res2.Duplicate || res2.PostID != res.PostID {
		t.Fatalf("dup = %+v %v", res2, err)
	}
	if tm := m.TagMerges(); len(tm) != 1 || tm[0].PostID != res.PostID || !slices.Equal(tm[0].Tags, []string{"y"}) {
		t.Fatalf("merges = %+v", tm)
	}
}

func TestDeletedPost(t *testing.T) {
	m := mock.New(mock.Options{})
	data := clienttest.PNG(t, 4, 4)
	res, _ := m.Upload(ctx, clienttest.Request(data, "a.png"))
	before, _ := m.GetPosts(ctx, []int64{res.PostID})
	if !m.Delete(res.PostID) {
		t.Fatal("delete")
	}
	p, _ := m.GetPosts(ctx, []int64{res.PostID})
	if len(p) != 1 || p[0].Status != booru.PostDeleted || p[0].FileURL != "" || p[0].Change <= before[0].Change {
		t.Fatalf("deleted = %+v", p)
	}
	if f, _ := m.FindByMD5(ctx, clienttest.MD5(data)); len(f) != 1 {
		t.Fatal("deleted post not found by md5")
	}
	if _, err := m.OpenOriginal(ctx, p[0]); !errors.Is(err, booru.ErrNotFound) {
		t.Fatal(err)
	}
	// Duplicate of a deleted post merges tags into it (upstream behavior).
	res2, err := m.Upload(ctx, clienttest.Request(data, "a.png", "z"))
	if err != nil || !res2.Duplicate || res2.PostID != res.PostID {
		t.Fatalf("%+v %v", res2, err)
	}
	if !m.SetTags(res.PostID, []string{"q1"}) || m.SetTags(999, nil) || m.Delete(999) {
		t.Fatal("SetTags/Delete")
	}
	if n := len(m.Calls()); n == 0 {
		t.Fatal("no calls recorded")
	}
}

func TestSizeMismatch(t *testing.T) {
	m := mock.New(mock.Options{})
	data := clienttest.PNG(t, 4, 4)
	req := clienttest.Request(data, "a.png")
	req.Size++
	if _, err := m.Upload(ctx, req); !errors.Is(err, booru.ErrInvalidInput) {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.Upload(canceled, clienttest.Request(data, "a.png")); !errors.Is(err, booru.ErrUnavailable) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func metadataOf(t *testing.T, m *mock.Mock, id int64) (booru.Post, booru.TagTypes) {
	t.Helper()
	ps, types, err := m.GetPostMetadata(ctx, []int64{id})
	if err != nil || len(ps) != 1 {
		t.Fatalf("GetPostMetadata = %+v, %v", ps, err)
	}
	return ps[0], types
}

func TestPostMetadataTypes(t *testing.T) {
	m := mock.New(mock.Options{})
	res, err := m.Upload(ctx, clienttest.Request(clienttest.PNG(t, 4, 4), "a.png", "an_artist", "plain", "untyped"))
	if err != nil {
		t.Fatal(err)
	}
	m.SetTagType("an_artist", "artist")
	m.SetTagType("untyped", "")
	m.SetTagType("not_on_post", "character")
	before, _ := m.GetPosts(ctx, []int64{res.PostID})
	p, types := metadataOf(t, m, res.PostID)
	if !reflect.DeepEqual(p, before[0]) {
		t.Fatalf("metadata post %+v differs from GetPosts %+v", p, before[0])
	}
	want := booru.TagTypes{"an_artist": "artist", "plain": mock.DefaultTagType}
	if !reflect.DeepEqual(types, want) {
		t.Fatalf("types = %v, want %v", types, want)
	}
	// Setting a type changes no post (types are not post data upstream).
	if p2, _ := metadataOf(t, m, res.PostID); p2.Change != p.Change {
		t.Fatal("SetTagType bumped the change sequence")
	}
	// Faults have their own queue and no effect.
	m.FailNext(mock.OpGetPostMetadata, mock.FaultUnavailable, mock.FaultThrottled, mock.FaultUnsupported)
	for _, want := range []error{booru.ErrUnavailable, booru.ErrThrottled, booru.ErrUnsupported} {
		if _, _, err := m.GetPostMetadata(ctx, []int64{res.PostID}); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	}
	if _, err := m.GetPosts(ctx, []int64{res.PostID}); err != nil {
		t.Fatal(err)
	}
	m.SetAuthorized(false)
	if _, _, err := m.GetPostMetadata(ctx, []int64{res.PostID}); !errors.Is(err, booru.ErrUnauthorized) {
		t.Fatal(err)
	}
	m.SetAuthorized(true)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := m.GetPostMetadata(cctx, []int64{res.PostID}); !errors.Is(err, booru.ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestPostEdits(t *testing.T) {
	m := mock.New(mock.Options{})
	data := clienttest.PNG(t, 4, 4)
	res, _ := m.Upload(ctx, clienttest.Request(data, "a.png", "x"))
	id := res.PostID
	p0, _ := metadataOf(t, m, id)

	// Source-only edit: no change bump; UpdatedAt advances (verified live).
	if !m.SetSource(id, "new source") {
		t.Fatal("SetSource")
	}
	p1, _ := metadataOf(t, m, id)
	if p1.Source != "new source" || p1.Change != p0.Change || !p1.UpdatedAt.After(p0.UpdatedAt) {
		t.Fatalf("source edit: %+v (before %+v)", p1, p0)
	}
	// Rating, status and tags bump it.
	if !m.SetRating(id, booru.RatingExplicit) {
		t.Fatal("SetRating")
	}
	p2, _ := metadataOf(t, m, id)
	if p2.Rating != booru.RatingExplicit || p2.Change <= p1.Change || !p2.UpdatedAt.After(p1.UpdatedAt) {
		t.Fatalf("rating edit: %+v", p2)
	}
	if !m.SetStatus(id, booru.PostFlagged) {
		t.Fatal("SetStatus")
	}
	p3, _ := metadataOf(t, m, id)
	if p3.Status != booru.PostFlagged || p3.Change <= p2.Change || p3.FileURL == "" {
		t.Fatalf("status edit: %+v", p3)
	}
	if !m.SetTags(id, nil) {
		t.Fatal("SetTags")
	}
	p4, types := metadataOf(t, m, id)
	// A tag edit advances Change but not UpdatedAt (verified live).
	if len(p4.Tags) != 0 || len(types) != 0 || p4.Change <= p3.Change || !p4.UpdatedAt.Equal(p3.UpdatedAt) {
		t.Fatalf("empty tags: %+v %v", p4, types)
	}
	// Content replacement: new MD5/size/URL, old MD5 no longer found.
	other := clienttest.PNG(t, 6, 6)
	if !m.ReplaceContent(id, other) {
		t.Fatal("ReplaceContent")
	}
	p5, _ := metadataOf(t, m, id)
	if p5.MD5 != clienttest.MD5(other) || p5.FileSize != int64(len(other)) || p5.Change <= p4.Change {
		t.Fatalf("replaced: %+v", p5)
	}
	if f, _ := m.FindByMD5(ctx, clienttest.MD5(data)); len(f) != 0 {
		t.Fatal("old content still found")
	}
	if b, _ := m.Stored(id); !bytes.Equal(b, other) {
		t.Fatal("stored bytes not replaced")
	}
	// Replacing with bytes another post stores is refused.
	res2, _ := m.Upload(ctx, clienttest.Request(data, "b.png"))
	if m.ReplaceContent(id, data) {
		t.Fatal("replaced with another post's content")
	}
	// Remove: the post is missing from every read.
	if !m.Remove(res2.PostID) || m.Remove(res2.PostID) {
		t.Fatal("Remove")
	}
	if ps, types, err := m.GetPostMetadata(ctx, []int64{res2.PostID}); err != nil || len(ps) != 0 || len(types) != 0 {
		t.Fatalf("removed post: %+v %v %v", ps, types, err)
	}
	if ps, _ := m.GetPosts(ctx, []int64{res2.PostID}); len(ps) != 0 {
		t.Fatal("removed post still read")
	}
	if m.SetSource(999, "x") || m.SetRating(999, booru.RatingSafe) || m.SetStatus(999, booru.PostActive) || m.ReplaceContent(999, other) {
		t.Fatal("edit of an unknown post succeeded")
	}
	// Deterministic: the same edits on a fresh mock give the same post.
	m2 := mock.New(mock.Options{})
	r2, _ := m2.Upload(ctx, clienttest.Request(data, "a.png", "x"))
	m2.SetSource(r2.PostID, "new source")
	q, _ := metadataOf(t, m2, r2.PostID)
	if !reflect.DeepEqual(q, p1) {
		t.Fatalf("not deterministic: %+v vs %+v", q, p1)
	}
}
