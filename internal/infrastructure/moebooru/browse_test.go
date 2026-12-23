package moebooru_test

// Browse/edit request shapes and outcome classification against a fake
// upstream that answers like Moebooru fc5b4e2.

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
)

const browsePost = `{"id":%d,"tags":"blue_sky cloud","created_at":1700000000,"updated_at":1700000100,"change":5,
"source":"","md5":"0123456789abcdef0123456789abcdef","file_size":10,"file_ext":"jpg","file_url":"/image/x.jpg",
"rating":"s","status":"%s","width":10,"height":8,"score":3,"parent_id":null,"has_children":false,"is_held":false,
"is_rating_locked":false,"sample_url":"/sample/x.jpg","preview_url":"/preview/x.jpg","sample_width":5,
"sample_height":4,"preview_width":3,"preview_height":2}`

func post(id int, status string) string {
	return strings.Replace(strings.Replace(browsePost, "%d", strconv.Itoa(id), 1), "%s", status, 1)
}

type browseUpstream struct {
	mu    sync.Mutex
	forms []url.Values
	gets  []url.Values
	paths []string
	total int // posts matching any search
	reply map[string]func(w http.ResponseWriter, r *http.Request)
}

func newBrowse(t *testing.T) (*browseUpstream, *moebooru.Client) {
	t.Helper()
	u := &browseUpstream{total: 5, reply: map[string]func(http.ResponseWriter, *http.Request){}}
	srv := httptest.NewServer(http.HandlerFunc(u.serve))
	t.Cleanup(srv.Close)
	return u, newClient(t, srv.URL)
}

func (u *browseUpstream) serve(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	u.mu.Lock()
	u.paths = append(u.paths, r.URL.Path)
	if r.Method == http.MethodPost {
		u.forms = append(u.forms, r.PostForm)
	} else {
		u.gets = append(u.gets, r.URL.Query())
	}
	total := u.total
	f := u.reply[r.URL.Path]
	u.mu.Unlock()
	if f != nil {
		f(w, r)
		return
	}
	q := r.URL.Query()
	switch r.URL.Path {
	case "/post.json":
		if q.Get("api_version") == "2" {
			_, _ = io.WriteString(w, `{"posts":[`+post(7, "active")+`],"tags":{"blue_sky":"general","cloud":null}}`)
			return
		}
		limit, _ := strconv.Atoi(q.Get("limit"))
		page, _ := strconv.Atoi(q.Get("page"))
		var items []string
		for i := (page - 1) * limit; i < page*limit && i < total; i++ {
			items = append(items, post(100-i, "active"))
		}
		_, _ = io.WriteString(w, "["+strings.Join(items, ",")+"]")
	case "/tag/index.json":
		_, _ = io.WriteString(w, `[{"id":1,"name":"blue_sky","count":4,"type":0,"ambiguous":false},
			{"id":2,"name":"blue_artist","count":1,"type":1,"ambiguous":true},{"id":3,"name":"blue_x","count":1,"type":9,"ambiguous":false}]`)
	case "/pool/index.json":
		_, _ = io.WriteString(w, `[{"id":4,"name":"trip","description":null,"post_count":2,"is_public":true,
			"created_at":"2026-01-02T03:04:05Z","updated_at":1700000000}]`)
	case "/pool/show.json":
		if q.Get("id") != "4" {
			http.Redirect(w, r, "/pool", http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, `{"id":4,"name":"trip","description":"d","post_count":2,"is_public":true,"posts":[]}`)
	case "/favorite/list_users.json":
		_, _ = io.WriteString(w, `{"favorited_users":"alice, bob,"}`)
	case "/post/update.json", "/post/destroy.json":
		_, _ = io.WriteString(w, `{"success":true}`)
	case "/preview/x.jpg":
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write([]byte{0xFF, 0xD8, 0xFF, 0xE0})
	default:
		http.NotFound(w, r)
	}
}

func TestBrowseSearchAndHasMore(t *testing.T) {
	u, c := newBrowse(t)
	page, err := c.SearchPosts(ctx, booru.PostQuery{Tags: "cloud -rain order:score", Page: 1, Limit: 2})
	if err != nil || len(page.Posts) != 2 || !page.HasMore || page.Posts[0].ID != 100 || page.Posts[0].PreviewURL != "/preview/x.jpg" {
		t.Fatalf("%+v %v", page, err)
	}
	// The has_more probe reads one post at offset page*limit.
	if g := u.gets[1]; g.Get("limit") != "1" || g.Get("page") != "3" || g.Get("tags") != "cloud -rain order:score" {
		t.Fatalf("probe %v", g)
	}
	for _, g := range u.gets {
		if g.Get("api_key") == "" || g.Get("username") != "bot" {
			t.Fatalf("credentials missing on GET: %v", g)
		}
	}
	page, err = c.SearchPosts(ctx, booru.PostQuery{Page: 3, Limit: 2})
	if err != nil || len(page.Posts) != 1 || page.HasMore {
		t.Fatalf("last page %+v %v", page, err)
	}
	u.total = 4
	if page, _ = c.SearchPosts(ctx, booru.PostQuery{Page: 2, Limit: 2}); page.HasMore {
		t.Fatal("exactly full last page reported more")
	}
	n := len(u.gets)
	if _, err := c.SearchPosts(ctx, booru.PostQuery{Tags: "order:random", Page: 1, Limit: 2}); err != nil || len(u.gets) != n+1 {
		t.Fatalf("random probes: %d %v", len(u.gets)-n, err)
	}
	for _, q := range []booru.PostQuery{{Page: 0, Limit: 1}, {Page: 1, Limit: 0}, {Page: 1001, Limit: 1}, {Page: 1, Limit: 101}} {
		_, err := c.SearchPosts(ctx, q)
		expect(t, err, booru.ErrInvalidInput)
	}
}

func TestBrowseGetPostTagsPoolsFavorites(t *testing.T) {
	_, c := newBrowse(t)
	p, types, err := c.GetPost(ctx, 7)
	if err != nil || p.ID != 7 || types["blue_sky"] != "general" || len(types) != 1 || p.SampleWidth != 5 {
		t.Fatalf("%+v %v %v", p, types, err)
	}
	_, _, err = c.GetPost(ctx, 8)
	expect(t, err, booru.ErrNotFound)

	tags, err := c.Tags(ctx, booru.TagQuery{Prefix: "blue", Limit: 2})
	if err != nil || len(tags) != 2 || tags[0].Type != "general" || tags[1].Type != "artist" || !tags[1].Ambiguous {
		t.Fatalf("%+v %v", tags, err)
	}
	_, err = c.Tags(ctx, booru.TagQuery{Prefix: "a b", Limit: 2})
	expect(t, err, booru.ErrInvalidInput)
	_, err = c.Tags(ctx, booru.TagQuery{Prefix: "a", Order: "drop", Limit: 2})
	expect(t, err, booru.ErrInvalidInput)

	pools, err := c.Pools(ctx, "", 1)
	if err != nil || len(pools) != 1 || pools[0].CreatedAt.IsZero() || pools[0].UpdatedAt.IsZero() {
		t.Fatalf("%+v %v", pools, err)
	}
	pool, posts, err := c.Pool(ctx, 4, 1, 2)
	if err != nil || pool.Description != "d" || len(posts.Posts) != 2 {
		t.Fatalf("%+v %+v %v", pool, posts, err)
	}
	_, _, err = c.Pool(ctx, 5, 1, 2)
	expect(t, err, booru.ErrNotFound)

	users, err := c.FavoritedBy(ctx, 7)
	if err != nil || !slices.Equal(users, []string{"alice", "bob"}) {
		t.Fatalf("%v %v", users, err)
	}
	rc, err := c.OpenMedia(ctx, p, booru.MediaPreview)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if len(b) != 4 {
		t.Fatalf("media %x", b)
	}
	p.Status = booru.PostDeleted
	_, err = c.OpenMedia(ctx, p, booru.MediaPreview)
	expect(t, err, booru.ErrNotFound)
}

func TestBrowseEditRequestShape(t *testing.T) {
	u, c := newBrowse(t)
	src := "https://example.com/a"
	if err := c.UpdatePost(ctx, 7, booru.PostEdit{AddTags: []string{"sunset"}, RemoveTags: []string{"cloud"},
		Rating: booru.RatingQuestionable, Source: &src}); err != nil {
		t.Fatal(err)
	}
	f := u.forms[0]
	if f.Get("id") != "7" || f.Get("post[tags]") != "sunset" || f.Get("post[old_tags]") != "cloud" ||
		f.Get("post[rating]") != "q" || f.Get("post[source]") != src || f.Has("booeluo_expected_tags") || f.Get("api_key") == "" {
		t.Fatalf("form %v", f)
	}
	// Rating only: no tag fields (the tag list is never replaced).
	if err := c.UpdatePost(ctx, 7, booru.PostEdit{Rating: booru.RatingSafe}); err != nil {
		t.Fatal(err)
	}
	if f := u.forms[1]; f.Has("post[tags]") || f.Has("post[old_tags]") {
		t.Fatalf("rating-only form %v", f)
	}
	// Guarded: sorted expected tags, tag fields present.
	if err := c.UpdatePost(ctx, 7, booru.PostEdit{AddTags: []string{"x"}, ExpectedTags: []string{"b", "a"}}); err != nil {
		t.Fatal(err)
	}
	if f := u.forms[2]; f.Get("booeluo_expected_tags") != "a b" {
		t.Fatalf("guarded form %v", f)
	}
	expect(t, c.UpdatePost(ctx, 7, booru.PostEdit{Rating: "s", ExpectedTags: []string{"a"}}), booru.ErrInvalidInput)
	expect(t, c.UpdatePost(ctx, 7, booru.PostEdit{}), booru.ErrInvalidInput)
	expect(t, c.UpdatePost(ctx, 7, booru.PostEdit{AddTags: []string{"x"}, RemoveTags: []string{"x"}}), booru.ErrInvalidInput)
	expect(t, c.UpdatePost(ctx, 7, booru.PostEdit{AddTags: []string{"rating:e"}}), booru.ErrInvalidInput)

	if err := c.DeletePost(ctx, 7, "duplicate"); err != nil {
		t.Fatal(err)
	}
	if f := u.forms[len(u.forms)-1]; f.Has("destroy") || f.Get("reason") != "duplicate" {
		t.Fatalf("delete form %v", f)
	}
	expect(t, c.DeletePost(ctx, 7, ""), booru.ErrInvalidInput)
}

func TestBrowseEditOutcomes(t *testing.T) {
	for _, c := range []struct {
		status  int
		body    string
		guarded bool
		want    error
	}{
		{200, `{"success":false}`, false, booru.ErrUncertain},
		{200, `not json`, false, booru.ErrUncertain},
		{409, `{"success":false,"reason":"booeluo_precondition_failed"}`, true, booru.ErrPreconditionFailed},
		{409, `{"success":false,"reason":"booeluo_precondition_failed"}`, false, booru.ErrUncertain},
		{403, `{"success":false,"reason":"access denied"}`, false, booru.ErrUnauthorized},
		{404, ``, false, booru.ErrNotFound},
		{422, `{"success":false}`, false, booru.ErrInvalidInput},
		{421, ``, false, booru.ErrThrottled},
		{500, ``, false, booru.ErrUncertain},
	} {
		u, cl := newBrowse(t)
		u.reply["/post/update.json"] = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(c.status)
			_, _ = io.WriteString(w, c.body)
		}
		e := booru.PostEdit{AddTags: []string{"x"}}
		if c.guarded {
			e.ExpectedTags = []string{"a"}
		}
		expect(t, cl.UpdatePost(ctx, 7, e), c.want)
	}
}
