package api

// S7a unit tests: browser sessions (cookie, CSRF, origin, throttling,
// expiry), CORS, static UI hosting, the Booru BFF (reads, edit modes,
// guard, delete gate), authorized media, asset detail, upload receipts and
// the admin system views.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// ---- fakes -------------------------------------------------------------------------

var jpegBytes = append([]byte{0xFF, 0xD8, 0xFF, 0xE0, 0, 0x10, 'J', 'F', 'I', 'F', 0}, make([]byte, 64)...)

type fakeBooru struct {
	mu        sync.Mutex
	posts     map[int64]*booru.BrowsePost
	lastQuery booru.PostQuery
	guard     int
	updates   []booru.PostEdit
	deletes   []int64
	media     []byte
	updateErr error
}

func newFakeBooru() *fakeBooru {
	f := &fakeBooru{posts: map[int64]*booru.BrowsePost{}, media: jpegBytes}
	for _, id := range []int64{1, 2, 3} {
		f.posts[id] = &booru.BrowsePost{Post: booru.Post{ID: id, MD5: strings.Repeat("a", 31) + string(rune('0'+id)),
			Rating: booru.RatingSafe, Status: booru.PostActive, Tags: []string{"blue_sky", "cloud"}, Change: 10 + id,
			Width: 100, Height: 80, FileExt: "jpg", FileURL: "/data/x.jpg"}, SampleURL: "/s.jpg", PreviewURL: "/p.jpg"}
	}
	return f
}

func (f *fakeBooru) Instance() booru.InstanceID { return "test-booru" }
func (f *fakeBooru) SearchPosts(_ context.Context, q booru.PostQuery) (booru.PostPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastQuery = q
	var out []booru.BrowsePost
	for _, id := range []int64{3, 2, 1} {
		out = append(out, *f.posts[id])
	}
	return booru.PostPage{Posts: out, HasMore: true}, nil
}
func (f *fakeBooru) GetPost(_ context.Context, id int64) (booru.BrowsePost, booru.TagTypes, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.posts[id]
	if !ok {
		return booru.BrowsePost{}, nil, booru.ErrNotFound
	}
	return *p, booru.TagTypes{"blue_sky": "general"}, nil
}
func (f *fakeBooru) Tags(_ context.Context, q booru.TagQuery) ([]booru.Tag, error) {
	return []booru.Tag{{ID: 1, Name: q.Prefix + "x", Count: 3, Type: "general"}}, nil
}
func (f *fakeBooru) Pools(context.Context, string, int) ([]booru.Pool, error) {
	return []booru.Pool{{ID: 7, Name: "p", PostCount: 2, IsPublic: true}}, nil
}
func (f *fakeBooru) Pool(_ context.Context, id int64, _, _ int) (booru.Pool, booru.PostPage, error) {
	if id != 7 {
		return booru.Pool{}, booru.PostPage{}, booru.ErrNotFound
	}
	return booru.Pool{ID: 7, Name: "p"}, booru.PostPage{Posts: []booru.BrowsePost{*f.posts[1]}}, nil
}
func (f *fakeBooru) FavoritedBy(context.Context, int64) ([]string, error) {
	return []string{"a", "b"}, nil
}
func (f *fakeBooru) OpenMedia(context.Context, booru.BrowsePost, booru.MediaVariant) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(string(f.media))), nil
}
func (f *fakeBooru) UpdatePost(_ context.Context, id int64, e booru.PostEdit) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return f.updateErr
	}
	f.updates = append(f.updates, e)
	p := f.posts[id]
	p.Tags = append(p.Tags, e.AddTags...)
	p.Change++
	return nil
}
func (f *fakeBooru) DeletePost(_ context.Context, id int64, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, id)
	f.posts[id].Status = booru.PostDeleted
	return nil
}
func (f *fakeBooru) GuardVersion(context.Context) (int, error) { return f.guard, nil }
func (f *fakeBooru) VerifyGuard(context.Context, int64) error  { return nil }

type fakeLinks struct {
	links  map[int64]PostLink
	frozen bool
	bound  bool
	intent bool
	viewer knowledge.Viewer
}

func (f *fakeLinks) Links(_ context.Context, v knowledge.Viewer, _ string, ids []int64) (map[int64]PostLink, error) {
	f.viewer = v
	out := map[int64]PostLink{}
	for _, id := range ids {
		if l, ok := f.links[id]; ok {
			out[id] = l
		}
	}
	return out, nil
}
func (f *fakeLinks) OpenIncident(context.Context, string, int64) (bool, error) { return f.frozen, nil }
func (f *fakeLinks) DeletionGate(context.Context, string, int64) (bool, bool, error) {
	return f.bound, f.intent, nil
}

type fakeViews struct {
	media     map[string]AssetMediaSource
	crop      ArtifactRef
	cropQ     bool
	detail    *views.AssetDetail
	receipts  []views.Receipt
	lastRQ    views.ReceiptQuery
	providers views.Providers
}

func (f *fakeViews) AssetMedia(_ context.Context, _ knowledge.Viewer, id string) (AssetMediaSource, error) {
	m, ok := f.media[id]
	if !ok {
		return m, jobs.ErrNotFound
	}
	return m, nil
}
func (f *fakeViews) RegionCrop(context.Context, knowledge.Viewer, string) (ArtifactRef, bool, error) {
	return f.crop, f.cropQ, nil
}
func (f *fakeViews) AssetDetail(_ context.Context, _ knowledge.Viewer, id string) (views.AssetDetail, error) {
	if f.detail == nil || f.detail.ID != id {
		return views.AssetDetail{}, jobs.ErrNotFound
	}
	return *f.detail, nil
}
func (f *fakeViews) Receipts(_ context.Context, q views.ReceiptQuery) ([]views.Receipt, error) {
	f.lastRQ = q
	var out []views.Receipt
	for _, r := range f.receipts {
		if q.AfterID != "" && !r.CreatedAt.Before(q.AfterAt) {
			continue
		}
		out = append(out, r)
		if len(out) == q.Limit {
			break
		}
	}
	return out, nil
}
func (f *fakeViews) Providers(context.Context, time.Time) (views.Providers, error) {
	return f.providers, nil
}
func (f *fakeViews) Messaging(context.Context) ([]views.BackendDB, error) {
	return []views.BackendDB{{Name: "default"}}, nil
}
func (f *fakeViews) Storage(context.Context) (views.StorageView, error) {
	return views.StorageView{}, nil
}
func (f *fakeViews) Events(context.Context, int) (views.Events, error) { return views.Events{}, nil }

type fakeArtifacts struct{ data map[string][]byte }

func (f fakeArtifacts) Read(ref string, _ int64) ([]byte, error) {
	b, ok := f.data[ref]
	if !ok {
		return nil, errors.New("missing")
	}
	return b, nil
}

type fakeMonitor struct{ err error }

func (f fakeMonitor) Streams(context.Context) ([]BrokerStream, bool, error) {
	if f.err != nil {
		return nil, false, f.err
	}
	return []BrokerStream{{Name: "BOOELUO_JOBS", Messages: 3, Consumers: []BrokerConsumer{{Name: "w", NumPending: 1}}}}, false, nil
}

// ---- harness -------------------------------------------------------------------------

type s7a struct {
	*harness
	booru *fakeBooru
	links *fakeLinks
	views *fakeViews
}

const (
	assetA    = "0b0e5c0e-0000-4000-8000-00000000000a"
	assetQ    = "0b0e5c0e-0000-4000-8000-00000000000b"
	testJobID = "0b0e5c0e-0000-4000-8000-0000000000cc"
)

func newS7a(t *testing.T, mut func(*Options), stores func(*Stores)) *s7a {
	t.Helper()
	fb, fl := newFakeBooru(), &fakeLinks{links: map[int64]PostLink{}}
	fv := &fakeViews{media: map[string]AssetMediaSource{}}
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		tickers: make(chan *fakeTicker, 16)}
	opts := testOptions()
	opts.Now = h.clock.Now
	opts.MaxBodyBytes = 4096
	if mut != nil {
		mut(&opts)
	}
	st := Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store, Heartbeats: h.store,
		Booru: fb, BooruEditor: fb, BooruLinks: fl, Media: fv, AssetDetails: fv, Receipts: fv, System: fv,
		Artifacts: fakeArtifacts{data: map[string][]byte{"ab/cd.jpg": jpegBytes, "ab/txt.jpg": []byte("hello world, not an image")}}}
	if stores != nil {
		stores(&st)
	}
	srv, err := New(st, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return &s7a{harness: h, booru: fb, links: fl, views: fv}
}

func sessionOpts(o *Options) {
	o.Session = SessionOptions{Enabled: true, TTL: 12 * time.Hour, IdleTimeout: 2 * time.Hour, AdminTTL: time.Hour,
		Secure: true, MaxSessions: 4, MaxLoginFailures: 3}
}

// login performs POST /v1/session and returns the cookie and CSRF token.
func (h *s7a) login(token string) (*http.Cookie, string) {
	h.t.Helper()
	rec := h.do("POST", "/v1/session", "", `{"token":"`+token+`"}`, nil)
	if rec.Code != http.StatusOK {
		h.t.Fatalf("login = %d %s", rec.Code, rec.Body)
	}
	var b sessionBody
	decode(h.t, rec, &b)
	cs := rec.Result().Cookies()
	if len(cs) != 1 || b.CSRFToken == "" {
		h.t.Fatalf("cookies %v body %+v", cs, b)
	}
	return cs[0], b.CSRFToken
}

func (h *s7a) withCookie(method, target string, c *http.Cookie, body string, hdr map[string]string) *httptest.ResponseRecorder {
	h.t.Helper()
	if hdr == nil {
		hdr = map[string]string{}
	}
	hdr["Cookie"] = c.Name + "=" + c.Value
	return h.do(method, target, "", body, hdr)
}

// ---- sessions -----------------------------------------------------------------------

func TestSessionDisabledByDefault(t *testing.T) {
	h := newS7a(t, nil, nil)
	if rec := h.do("POST", "/v1/session", "", `{"token":"`+clientToken+`"}`, nil); rec.Code != 404 || errCode(t, rec) != "sessions_disabled" {
		t.Fatalf("login = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/session", clientToken, "", nil); rec.Code != 200 {
		t.Fatalf("bearer session view = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/session", "", "", map[string]string{"Cookie": "booeluo_session=x"}); rec.Code != 401 {
		t.Fatalf("cookie without sessions = %d", rec.Code)
	}
}

func TestSessionLoginCookieAndCSRF(t *testing.T) {
	h := newS7a(t, sessionOpts, nil)
	c, csrf := h.login(clientToken)
	if c.Name != "__Host-booeluo_session" || !c.HttpOnly || !c.Secure || c.SameSite != http.SameSiteStrictMode ||
		c.Path != "/" || c.Domain != "" || strings.Contains(c.Value, clientToken) {
		t.Fatalf("cookie %+v", c)
	}
	rec := h.withCookie("GET", "/v1/session", c, "", nil)
	var b sessionBody
	decode(t, rec, &b)
	if rec.Code != 200 || b.Principal != "client" || b.Role != "client" || b.Auth != "session" || b.CSRFToken != csrf ||
		b.ExpiresAt == nil || !b.Features.Booru {
		t.Fatalf("session = %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), clientToken) {
		t.Fatal("token echoed")
	}
	// Unsafe method without / with a wrong CSRF token.
	if rec := h.withCookie("DELETE", "/v1/session", c, "", nil); rec.Code != 403 || errCode(t, rec) != "csrf_failed" {
		t.Fatalf("no csrf = %d %s", rec.Code, rec.Body)
	}
	if rec := h.withCookie("DELETE", "/v1/session", c, "", map[string]string{"X-CSRF-Token": csrf + "x"}); rec.Code != 403 {
		t.Fatalf("bad csrf = %d", rec.Code)
	}
	// Cross-site origin with a correct token is refused too.
	if rec := h.withCookie("DELETE", "/v1/session", c, "", map[string]string{"X-CSRF-Token": csrf,
		"Origin": "https://evil.example"}); rec.Code != 403 || errCode(t, rec) != "origin_not_allowed" {
		t.Fatalf("cross origin = %d %s", rec.Code, rec.Body)
	}
	rec = h.withCookie("DELETE", "/v1/session", c, "", map[string]string{"X-CSRF-Token": csrf, "Origin": "http://example.com"})
	if rec.Code != 204 || len(rec.Result().Cookies()) != 1 || rec.Result().Cookies()[0].MaxAge >= 0 {
		t.Fatalf("logout = %d %v", rec.Code, rec.Result().Cookies())
	}
	if rec := h.withCookie("GET", "/v1/session", c, "", nil); rec.Code != 401 {
		t.Fatalf("after logout = %d", rec.Code)
	}
}

func TestSessionAdminAndOriginAndThrottle(t *testing.T) {
	h := newS7a(t, sessionOpts, nil)
	if rec := h.do("POST", "/v1/session", "", `{"token":"`+adminToken+`"}`, nil); rec.Code != 403 || errCode(t, rec) != "admin_session_disabled" {
		t.Fatalf("admin login = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", "/v1/session", "", `{"token":"`+clientToken+`"}`, map[string]string{"Origin": "https://evil.example"}); rec.Code != 403 {
		t.Fatalf("cross-site login = %d", rec.Code)
	}
	for i := 0; i < 3; i++ {
		if rec := h.do("POST", "/v1/session", "", `{"token":"wrong-token-wrong-token-wrong-token"}`, nil); rec.Code != 401 {
			t.Fatalf("bad login = %d", rec.Code)
		}
	}
	rec := h.do("POST", "/v1/session", "", `{"token":"`+clientToken+`"}`, nil)
	if rec.Code != 429 || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("throttled = %d %v", rec.Code, rec.Header())
	}
	h.clock.Advance(61 * time.Second)
	h.login(clientToken)

	ha := newS7a(t, func(o *Options) { sessionOpts(o); o.Session.AllowAdmin = true }, nil)
	c, _ := ha.login(adminToken)
	rec = ha.withCookie("GET", "/v1/session", c, "", nil)
	var b sessionBody
	decode(t, rec, &b)
	if b.Role != "admin" {
		t.Fatalf("admin session %s", rec.Body)
	}
	// Admin sessions use the shorter TTL.
	ha.clock.Advance(61 * time.Minute)
	if rec := ha.withCookie("GET", "/v1/session", c, "", nil); rec.Code != 401 {
		t.Fatalf("admin session after ttl = %d", rec.Code)
	}
}

func TestSessionIdleExpiryAndEviction(t *testing.T) {
	h := newS7a(t, sessionOpts, nil)
	c, _ := h.login(clientToken)
	h.clock.Advance(119 * time.Minute)
	if rec := h.withCookie("GET", "/v1/session", c, "", nil); rec.Code != 200 {
		t.Fatalf("within idle = %d", rec.Code)
	}
	h.clock.Advance(121 * time.Minute)
	if rec := h.withCookie("GET", "/v1/session", c, "", nil); rec.Code != 401 {
		t.Fatalf("after idle = %d", rec.Code)
	}
	// MaxSessions 4: the oldest is evicted.
	first, _ := h.login(clientToken)
	for i := 0; i < 4; i++ {
		h.clock.Advance(time.Second)
		h.login(client2Token)
	}
	if rec := h.withCookie("GET", "/v1/session", first, "", nil); rec.Code != 401 {
		t.Fatalf("evicted session = %d", rec.Code)
	}
}

func TestBearerStillWorksWithSessions(t *testing.T) {
	h := newS7a(t, sessionOpts, nil)
	rec := h.do("GET", "/v1/session", adminToken, "", nil)
	var b sessionBody
	decode(t, rec, &b)
	if rec.Code != 200 || b.Auth != "bearer" || b.Role != "admin" || b.CSRFToken != "" {
		t.Fatalf("bearer = %d %s", rec.Code, rec.Body)
	}
	// Bearer requests need no CSRF token.
	if rec := h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`,
		map[string]string{"Idempotency-Key": "k1"}); rec.Code != 202 {
		t.Fatalf("bearer unsafe = %d %s", rec.Code, rec.Body)
	}
}

// ---- CORS and security headers ---------------------------------------------------------

func TestCORS(t *testing.T) {
	h := newS7a(t, func(o *Options) { sessionOpts(o); o.CORSOrigins = []string{"http://127.0.0.1:5173"} }, nil)
	rec := h.do("OPTIONS", "/v1/booru/posts", "", "", map[string]string{"Origin": "http://127.0.0.1:5173",
		"Access-Control-Request-Method": "PATCH"})
	if rec.Code != 204 || rec.Header().Get("Access-Control-Allow-Origin") != "http://127.0.0.1:5173" ||
		rec.Header().Get("Access-Control-Allow-Credentials") != "true" ||
		!strings.Contains(rec.Header().Get("Access-Control-Allow-Headers"), "X-CSRF-Token") {
		t.Fatalf("preflight = %d %v", rec.Code, rec.Header())
	}
	if rec := h.do("OPTIONS", "/v1/booru/posts", "", "", map[string]string{"Origin": "http://evil.example",
		"Access-Control-Request-Method": "PATCH"}); rec.Code != 403 || rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("evil preflight = %d", rec.Code)
	}
	rec = h.do("GET", "/v1/booru", clientToken, "", map[string]string{"Origin": "http://evil.example"})
	if rec.Header().Get("Access-Control-Allow-Origin") != "" || rec.Header().Get("Content-Security-Policy") != apiCSP ||
		rec.Header().Get("X-Frame-Options") != "DENY" || rec.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("headers %v", rec.Header())
	}
	// The allowed origin may log in cross-origin (dev server without proxy).
	rec = h.do("POST", "/v1/session", "", `{"token":"`+clientToken+`"}`, map[string]string{"Origin": "http://127.0.0.1:5173"})
	if rec.Code != 200 || rec.Header().Get("Access-Control-Allow-Origin") != "http://127.0.0.1:5173" {
		t.Fatalf("cors login = %d", rec.Code)
	}
}

// ---- static UI -----------------------------------------------------------------------------

func TestStaticUI(t *testing.T) {
	dir := t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := OpenUI(dir); err == nil {
		t.Fatal("OpenUI without index.html")
	}
	must(os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html><title>ui</title>"), 0o644))
	must(os.MkdirAll(filepath.Join(dir, "assets"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "assets", "app-1.js"), []byte("console.log(1)"), 0o644))
	must(os.WriteFile(filepath.Join(dir, ".env"), []byte("SECRET=1"), 0o644))
	outside := filepath.Join(t.TempDir(), "secret.txt")
	must(os.WriteFile(outside, []byte("outside"), 0o644))
	must(os.Symlink(outside, filepath.Join(dir, "link.txt")))
	root, err := OpenUI(dir)
	must(err)
	defer root.Close()
	h := newS7a(t, func(o *Options) { o.UI = root }, nil)
	for _, c := range []struct {
		path, want string
		code       int
	}{
		{"/", "<title>ui</title>", 200},
		{"/booru/posts/12", "<title>ui</title>", 200},
		{"/assets/app-1.js", "console.log", 200},
		{"/assets/missing.js", "", 404},
		{"/.env", "", 404},
		{"/link.txt", "", 404},
		{"/../../etc/passwd", "<title>ui</title>", 200},
		{"/../../etc/host.conf", "", 404},
	} {
		rec := h.do("GET", c.path, "", "", nil)
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s = %d %q", c.path, rec.Code, rec.Body)
		}
		if c.code == 200 && rec.Header().Get("Content-Security-Policy") != uiCSP {
			t.Errorf("%s csp %q", c.path, rec.Header().Get("Content-Security-Policy"))
		}
		if strings.Contains(rec.Body.String(), "outside") || strings.Contains(rec.Body.String(), "SECRET") {
			t.Errorf("%s leaked", c.path)
		}
	}
	// API paths are never shadowed by the UI.
	if rec := h.do("GET", "/v1/nope", clientToken, "", nil); rec.Code != 404 || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("api 404 = %d %v", rec.Code, rec.Header())
	}
	if rec := h.do("GET", "/health/live", "", "", nil); rec.Code != 200 {
		t.Fatalf("health = %d", rec.Code)
	}
	if rec := h.do("POST", "/", "", "", nil); rec.Code == 200 {
		t.Fatal("POST served the UI")
	}
}

// ---- Booru BFF -----------------------------------------------------------------------------

func TestBooruReads(t *testing.T) {
	h := newS7a(t, nil, nil)
	h.links.links[3] = PostLink{AssetID: assetA, Revision: 1, StorageState: "stored", Visible: true}
	h.links.links[2] = PostLink{AssetID: assetQ, Revision: 1, StorageState: "stored", Visible: true, Quarantined: true}
	h.links.links[1] = PostLink{AssetID: assetID, Revision: 1, StorageState: "stored"}
	rec := h.do("GET", "/v1/booru/posts?tags=cloud+-rain&sort=score&page=2&limit=3", clientToken, "", nil)
	var page booruPageBody
	decode(t, rec, &page)
	if rec.Code != 200 || len(page.Posts) != 3 || !page.HasMore || page.Page != 2 || page.Limit != 3 {
		t.Fatalf("posts = %d %s", rec.Code, rec.Body)
	}
	if q := h.booru.lastQuery; q.Tags != "cloud -rain order:score" || q.Page != 2 || q.Limit != 3 {
		t.Fatalf("query %+v", q)
	}
	if h.links.viewer.Principal != "client" || h.links.viewer.Admin {
		t.Fatalf("viewer %+v", h.links.viewer)
	}
	p3, p2, p1 := page.Posts[0], page.Posts[1], page.Posts[2]
	if p3.Processing == nil || p3.Processing.AssetID != assetA || p3.Media.Original == "" || p3.MediaRestricted != "" {
		t.Fatalf("post 3 %+v", p3)
	}
	if p2.Processing != nil || p2.MediaRestricted != "quarantined" || p2.Media.Original != "" {
		t.Fatalf("quarantined post %+v", p2)
	}
	if p1.Processing != nil || p1.Media.Preview == "" {
		t.Fatalf("other owner's post %+v", p1)
	}
	for _, bad := range []string{"tags=limit:500", "tags=order:id&sort=score", "sort=nope", "limit=101", "page=0",
		"tags=" + strings.Repeat("a+", 33), "x=1", "tags=md5:0123", "tags=-md5:0123"} {
		if rec := h.do("GET", "/v1/booru/posts?"+bad, clientToken, "", nil); rec.Code != 400 {
			t.Errorf("%s = %d", bad, rec.Code)
		}
	}
	if rec := h.do("GET", "/v1/booru/posts?tags=md5:0123", adminToken, "", nil); rec.Code != 200 {
		t.Fatalf("admin md5 = %d", rec.Code)
	}
	rec = h.do("GET", "/v1/booru/posts/3", clientToken, "", nil)
	var d booruPostDetailView
	decode(t, rec, &d)
	if rec.Code != 200 || d.TagTypes["blue_sky"] != "general" || d.Edit["edit_tags"].Supported {
		t.Fatalf("detail = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/booru/posts/99", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("missing = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/booru/posts/abc", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("bad id = %d", rec.Code)
	}
	for _, path := range []string{"/v1/booru", "/v1/booru/tags?q=blu", "/v1/booru/pools", "/v1/booru/pools/7",
		"/v1/booru/posts/1/favorites"} {
		if rec := h.do("GET", path, clientToken, "", nil); rec.Code != 200 {
			t.Errorf("%s = %d %s", path, rec.Code, rec.Body)
		}
	}
	if rec := h.do("GET", "/v1/booru/pools/8", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("missing pool = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/booru/posts", "", "", nil); rec.Code != 401 {
		t.Fatalf("anonymous = %d", rec.Code)
	}
	hn := newS7a(t, nil, func(s *Stores) { s.Booru, s.BooruEditor = nil, nil })
	if rec := hn.do("GET", "/v1/booru/posts", clientToken, "", nil); rec.Code != 503 || errCode(t, rec) != "not_enabled" {
		t.Fatalf("disabled = %d %s", rec.Code, rec.Body)
	}
}

func TestBooruEdits(t *testing.T) {
	edit := func(change int64, extra string) string {
		return `{"expected_change":` + itoa(change) + `,"add_tags":["sunset"]` + extra + `}`
	}
	// Off (default): edits unsupported.
	h := newS7a(t, nil, nil)
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(11, ""), nil); rec.Code != 409 || errCode(t, rec) != "edit_unsupported" {
		t.Fatalf("off = %d %s", rec.Code, rec.Body)
	}
	// Unguarded.
	h = newS7a(t, func(o *Options) { o.Booru.EditMode = BooruEditsUnguarded }, nil)
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(10, ""), nil); rec.Code != 409 || errCode(t, rec) != "stale" {
		t.Fatalf("stale = %d %s", rec.Code, rec.Body)
	}
	for _, bad := range []string{`{"add_tags":["x"]}`, `{"expected_change":11}`, `{"expected_change":11,"add_tags":["a b"]}`,
		`{"expected_change":11,"add_tags":["rating:e"]}`, `{"expected_change":11,"add_tags":["x"],"remove_tags":["x"]}`,
		`{"expected_change":11,"rating":"z"}`, `{"expected_change":11,"source":"a\nb"}`} {
		if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, bad, nil); rec.Code != 400 {
			t.Errorf("%s = %d %s", bad, rec.Code, rec.Body)
		}
	}
	rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(11, `,"rating":"q","source":"https://x.example/a"`), nil)
	if rec.Code != 200 || len(h.booru.updates) != 1 {
		t.Fatalf("edit = %d %s", rec.Code, rec.Body)
	}
	if u := h.booru.updates[0]; !slices.Equal(u.AddTags, []string{"sunset"}) || u.Rating != booru.RatingQuestionable ||
		u.Source == nil || u.ExpectedTags != nil {
		t.Fatalf("update %+v", u)
	}
	h.links.frozen = true
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(12, ""), nil); rec.Code != 409 || errCode(t, rec) != "post_frozen" {
		t.Fatalf("frozen = %d %s", rec.Code, rec.Body)
	}
	h.links.frozen = false
	h.booru.updateErr = booru.ErrUncertain
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(12, ""), nil); rec.Code != 502 || errCode(t, rec) != "outcome_uncertain" {
		t.Fatalf("uncertain = %d %s", rec.Code, rec.Body)
	}
	// Guarded without a guard: unsupported; with a guard: precondition sent.
	h = newS7a(t, func(o *Options) { o.Booru.EditMode = BooruEditsGuarded }, nil)
	if rec := h.do("GET", "/v1/booru", clientToken, "", nil); !strings.Contains(rec.Body.String(), "guard_unavailable") {
		t.Fatalf("caps %s", rec.Body)
	}
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(11, ""), nil); rec.Code != 409 || errCode(t, rec) != "edit_unsupported" {
		t.Fatalf("no guard = %d %s", rec.Code, rec.Body)
	}
	h = newS7a(t, func(o *Options) { o.Booru.EditMode = BooruEditsGuarded }, nil)
	h.booru.guard = 1
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(11, ""), nil); rec.Code != 200 {
		t.Fatalf("guarded = %d %s", rec.Code, rec.Body)
	}
	if u := h.booru.updates[0]; !slices.Equal(u.ExpectedTags, []string{"blue_sky", "cloud"}) || !u.TouchTags {
		t.Fatalf("guarded update %+v", u)
	}
	h.booru.updateErr = booru.ErrPreconditionFailed
	if rec := h.do("PATCH", "/v1/booru/posts/1", clientToken, edit(12, ""), nil); rec.Code != 409 || errCode(t, rec) != "stale" {
		t.Fatalf("guard conflict = %d %s", rec.Code, rec.Body)
	}
}

func TestBooruDelete(t *testing.T) {
	h := newS7a(t, func(o *Options) { o.Booru.EditMode = BooruEditsUnguarded }, nil)
	if rec := h.do("DELETE", "/v1/booru/posts/1?reason=dup", clientToken, "", nil); rec.Code != 403 {
		t.Fatalf("client delete = %d", rec.Code)
	}
	if rec := h.do("DELETE", "/v1/booru/posts/1", adminToken, "", nil); rec.Code != 400 {
		t.Fatalf("no reason = %d", rec.Code)
	}
	h.links.bound = true
	if rec := h.do("DELETE", "/v1/booru/posts/1?reason=dup", adminToken, "", nil); rec.Code != 409 || errCode(t, rec) != "deletion_intent_required" {
		t.Fatalf("bound = %d %s", rec.Code, rec.Body)
	}
	h.links.intent = true
	rec := h.do("DELETE", "/v1/booru/posts/1?reason=dup", adminToken, "", nil)
	var d booruPostDetailView
	decode(t, rec, &d)
	if rec.Code != 200 || d.Status != "deleted" || len(h.booru.deletes) != 1 {
		t.Fatalf("delete = %d %s", rec.Code, rec.Body)
	}
	// Idempotent: an already deleted post is not deleted again.
	if rec := h.do("DELETE", "/v1/booru/posts/1?reason=dup", adminToken, "", nil); rec.Code != 200 || len(h.booru.deletes) != 1 {
		t.Fatalf("again = %d", rec.Code)
	}
	if rec := h.do("PATCH", "/v1/booru/posts/1", adminToken, `{"expected_change":11,"add_tags":["x"]}`, nil); rec.Code != 409 ||
		errCode(t, rec) != "post_deleted" {
		t.Fatalf("edit deleted = %d %s", rec.Code, rec.Body)
	}
}

// ---- media -----------------------------------------------------------------------------------

func TestBooruPostMedia(t *testing.T) {
	h := newS7a(t, nil, nil)
	rec := h.do("GET", "/v1/booru/posts/1/media/preview", clientToken, "", nil)
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "image/jpeg" || rec.Header().Get("Cache-Control") != "private, no-cache" ||
		!strings.Contains(rec.Header().Get("Vary"), "Cookie") || rec.Header().Get("ETag") == "" ||
		!strings.HasPrefix(rec.Header().Get("Content-Disposition"), "inline") {
		t.Fatalf("media = %d %v", rec.Code, rec.Header())
	}
	etag := rec.Header().Get("ETag")
	if rec := h.do("GET", "/v1/booru/posts/1/media/preview", clientToken, "", map[string]string{"If-None-Match": etag}); rec.Code != 304 {
		t.Fatalf("revalidate = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/booru/posts/1/media/preview", "", "", map[string]string{"If-None-Match": etag}); rec.Code != 401 {
		t.Fatalf("anonymous revalidate = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/booru/posts/1/media/huge", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("bad variant = %d", rec.Code)
	}
	h.links.links[2] = PostLink{AssetID: assetQ, Visible: true, Quarantined: true}
	if rec := h.do("GET", "/v1/booru/posts/2/media/original", adminToken, "", nil); rec.Code != 409 || errCode(t, rec) != "asset_quarantined" {
		t.Fatalf("quarantined = %d %s", rec.Code, rec.Body)
	}
	h.booru.media = []byte("<html><script>alert(1)</script></html>")
	if rec := h.do("GET", "/v1/booru/posts/1/media/sample", clientToken, "", nil); rec.Code != 502 || errCode(t, rec) != "media_unsupported_type" {
		t.Fatalf("html media = %d %s", rec.Code, rec.Body)
	}
}

func TestAssetMediaAndCrop(t *testing.T) {
	h := newS7a(t, nil, nil)
	md5 := h.booru.posts[1].MD5
	h.views.media[assetA] = AssetMediaSource{AssetID: assetA, Revision: 1, StorageState: "stored", Instance: "test-booru",
		PostID: 1, BooruMD5: md5, StoredSHA256: strings.Repeat("b", 64),
		Sample: &ArtifactRef{StorageRef: "ab/cd.jpg", SHA256: strings.Repeat("c", 64), MediaType: "image/jpeg", Size: int64(len(jpegBytes))}}
	h.views.media[assetQ] = AssetMediaSource{AssetID: assetQ, Revision: 1, Quarantined: true}
	for _, v := range []string{"original", "sample", "preview"} {
		if rec := h.do("GET", "/v1/assets/"+assetA+"/media/"+v, clientToken, "", nil); rec.Code != 200 || rec.Body.Len() != len(jpegBytes) {
			t.Errorf("%s = %d %s", v, rec.Code, rec.Body)
		}
	}
	if rec := h.do("GET", "/v1/assets/"+assetQ+"/media/sample", adminToken, "", nil); rec.Code != 409 {
		t.Fatalf("quarantined = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/assets/"+assetID+"/media/sample", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("not visible = %d", rec.Code)
	}
	h.booru.posts[1].MD5 = strings.Repeat("f", 32)
	if rec := h.do("GET", "/v1/assets/"+assetA+"/media/original", clientToken, "", nil); rec.Code != 409 || errCode(t, rec) != "content_changed" {
		t.Fatalf("changed = %d %s", rec.Code, rec.Body)
	}
	src := h.views.media[assetA]
	src.StorageState, src.Sample = "uploading", nil
	h.views.media[assetA] = src
	if rec := h.do("GET", "/v1/assets/"+assetA+"/media/original", clientToken, "", nil); rec.Code != 404 || errCode(t, rec) != "media_unavailable" {
		t.Fatalf("unstored = %d %s", rec.Code, rec.Body)
	}
	h.views.crop = ArtifactRef{StorageRef: "ab/cd.jpg", SHA256: strings.Repeat("d", 64)}
	if rec := h.do("GET", "/v1/regions/"+assetA+"/crop", clientToken, "", nil); rec.Code != 200 {
		t.Fatalf("crop = %d %s", rec.Code, rec.Body)
	}
	h.views.cropQ = true
	if rec := h.do("GET", "/v1/regions/"+assetA+"/crop", clientToken, "", nil); rec.Code != 409 {
		t.Fatalf("crop quarantined = %d", rec.Code)
	}
	h.views.crop, h.views.cropQ = ArtifactRef{StorageRef: "ab/txt.jpg", SHA256: strings.Repeat("e", 64)}, false
	if rec := h.do("GET", "/v1/regions/"+assetA+"/crop", clientToken, "", nil); rec.Code != 502 {
		t.Fatalf("non-image artifact = %d", rec.Code)
	}
	if strings.Contains(h.do("GET", "/v1/regions/"+assetA+"/crop", clientToken, "", nil).Body.String(), "ab/") {
		t.Fatal("storage ref leaked")
	}
}

// ---- asset detail and receipts ------------------------------------------------------------------

func TestAssetDetailLinks(t *testing.T) {
	h := newS7a(t, nil, nil)
	post := int64(3)
	h.views.detail = &views.AssetDetail{ID: assetA, CurrentRevision: 1, Revisions: []views.Revision{{Revision: 1,
		Storage: &views.Storage{State: "stored", BooruInstance: "test-booru", ExternalPostID: &post}}},
		Jobs: []views.JobRef{{ID: testJobID}}}
	rec := h.do("GET", "/v1/assets/"+assetA, clientToken, "", nil)
	var d views.AssetDetail
	decode(t, rec, &d)
	if rec.Code != 200 || d.Links["booru_post"] != "/v1/booru/posts/3" || d.Links["media_sample"] == "" ||
		d.Links["lifecycle"] != "" || d.Jobs[0].Path != "/v1/jobs/"+testJobID {
		t.Fatalf("detail = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/assets/"+assetA, adminToken, "", nil); !strings.Contains(rec.Body.String(), "/lifecycle") {
		t.Fatalf("admin links %s", rec.Body)
	}
	if rec := h.do("GET", "/v1/assets/"+assetQ, clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("missing = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/assets/not-a-uuid", clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("bad id = %d", rec.Code)
	}
}

func TestUploadReceipts(t *testing.T) {
	h := newS7a(t, nil, nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		h.views.receipts = append(h.views.receipts, views.Receipt{IdempotencyKey: "k" + itoa(int64(i)),
			JobID: "00000000-0000-4000-8000-00000000000" + itoa(int64(i)), AssetID: assetA, CreatedAt: base.Add(-time.Duration(i) * time.Minute)})
	}
	rec := h.do("GET", "/v1/uploads?batch=b-1&limit=2", clientToken, "", nil)
	var b receiptListBody
	decode(t, rec, &b)
	if rec.Code != 200 || len(b.Receipts) != 2 || b.NextCursor == "" || b.Receipts[0].Links["job"] == "" {
		t.Fatalf("receipts = %d %s", rec.Code, rec.Body)
	}
	if q := h.views.lastRQ; q.Principal != "client" || q.Scope != ScopeUpload || q.Batch != "b-1" || q.Limit != 3 {
		t.Fatalf("query %+v", q)
	}
	rec = h.do("GET", "/v1/uploads?limit=2&after="+b.NextCursor, clientToken, "", nil)
	var b2 receiptListBody
	decode(t, rec, &b2)
	if len(b2.Receipts) != 2 || b2.Receipts[0].IdempotencyKey != "k2" {
		t.Fatalf("page 2 %s", rec.Body)
	}
	for _, bad := range []string{"batch=-x", "batch=" + strings.Repeat("a", 65), "after=zzz", "limit=0", "idempotency_key=a%20b", "x=1"} {
		if rec := h.do("GET", "/v1/uploads?"+bad, clientToken, "", nil); rec.Code != 400 {
			t.Errorf("%s = %d", bad, rec.Code)
		}
	}
	if rec := h.do("GET", "/v1/uploads", adminToken, "", nil); rec.Code != 200 || h.views.lastRQ.Principal != "admin" {
		t.Fatalf("admin receipts are its own = %d %+v", rec.Code, h.views.lastRQ)
	}
}

// ---- system views ------------------------------------------------------------------------------

func TestSystemViews(t *testing.T) {
	h := newS7a(t, func(o *Options) {
		o.BrokerMonitors = map[string]BrokerMonitor{"default": fakeMonitor{}, "b": fakeMonitor{err: errors.New("down 10.0.0.1")}}
		o.ArtifactCapacity = func() (uint64, uint64, error) { return 100, 40, nil }
	}, nil)
	h.views.providers = views.Providers{Profiles: []views.ProviderProfile{{ID: "p1", Config: map[string]any{"connection": "openrouter"}}}}
	for _, path := range []string{"/v1/system/providers", "/v1/system/messaging", "/v1/system/storage", "/v1/system/events"} {
		if rec := h.do("GET", path, clientToken, "", nil); rec.Code != 403 {
			t.Errorf("client %s = %d", path, rec.Code)
		}
		if rec := h.do("GET", path, adminToken, "", nil); rec.Code != 200 {
			t.Errorf("admin %s = %d %s", path, rec.Code, rec.Body)
		}
	}
	rec := h.do("GET", "/v1/system/messaging", adminToken, "", nil)
	body := rec.Body.String()
	if !strings.Contains(body, `"BOOELUO_JOBS"`) || !strings.Contains(body, "monitor_unreachable") || strings.Contains(body, "10.0.0.1") {
		t.Fatalf("messaging %s", body)
	}
	if rec := h.do("GET", "/v1/system/storage", adminToken, "", nil); !strings.Contains(rec.Body.String(), `"free_bytes":40`) {
		t.Fatalf("storage %s", rec.Body)
	}
	if rec := h.do("GET", "/v1/system/providers?window=2d", adminToken, "", nil); rec.Code != 400 {
		t.Fatalf("bad window = %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/system/events?limit=101", adminToken, "", nil); rec.Code != 400 {
		t.Fatalf("bad limit = %d", rec.Code)
	}
}

func itoa(i int64) string { return strconv.FormatInt(i, 10) }
