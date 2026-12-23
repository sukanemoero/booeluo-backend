package moebooru_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/clienttest"
)

// leakKey is the test API key; no error may ever contain it.
const leakKey = "LEAKMARKER-k3y-0123456789abcdef"

func testConfig(endpoint string) config.BooruConfig {
	return config.BooruConfig{
		Enabled: true, Adapter: "moebooru", InstanceID: "test-booru", Endpoint: endpoint,
		Auth: config.BooruAuthConfig{Username: "bot", APIKey: config.NewSecret(leakKey)},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second, UploadTimeout: 5 * time.Second,
			MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 64 << 10},
	}
}

func newClient(t *testing.T, endpoint string, mutate ...func(*config.BooruConfig)) *moebooru.Client {
	t.Helper()
	cfg := testConfig(endpoint)
	for _, m := range mutate {
		m(&cfg)
	}
	c, err := moebooru.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// expect asserts err's class and that it leaks no credential.
func expect(t *testing.T, err, class error) {
	t.Helper()
	if !errors.Is(err, class) {
		t.Fatalf("err = %v, want %v", err, class)
	}
	if got := moebooru.ClassOf(err); got != class {
		t.Fatalf("class = %v, want %v", got, class)
	}
	for _, s := range []string{err.Error(), fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
		if strings.Contains(s, leakKey) || strings.Contains(s, "api_key") {
			t.Fatalf("error leaks credentials: %s", s)
		}
	}
}

var ctx = context.Background()

func png(t *testing.T) []byte { return clienttest.PNG(t, 16, 16) }

func TestContractAgainstFakeUpstream(t *testing.T) {
	f := newFakeBooru(t, "bot", leakKey)
	c := newClient(t, f.srv.URL)
	clienttest.Run(t, clienttest.Harness{Client: c, MaxUploadBytes: 1 << 20, FindAttempts: 1})
	if c.Instance() != "test-booru" {
		t.Fatal(c.Instance())
	}
	// Credentials: form fields on uploads, query on reads, never on
	// originals; md5= never sent (checked by the fake).
	var creates, reads, files int
	for _, r := range f.reqs() {
		switch {
		case r.path == "/post/create.json":
			creates++
			if r.rawQuery != "" || r.form["username"] != "bot" || r.form["api_key"] != leakKey {
				t.Errorf("create credentials: query %q form %v", r.rawQuery, r.form["username"])
			}
		case r.path == "/post.json":
			reads++
			q, _ := url.ParseQuery(r.rawQuery)
			if q.Get("username") != "bot" || q.Get("api_key") != leakKey {
				t.Errorf("read without credentials")
			}
		default:
			files++
		}
	}
	if creates != 3 || reads == 0 || files != 1 {
		t.Fatalf("creates %d reads %d files %d", creates, reads, files)
	}
}

func TestUploadForm(t *testing.T) {
	f := newFakeBooru(t, "bot", leakKey)
	c := newClient(t, f.srv.URL+"/") // trailing slash is tolerated
	data := png(t)
	req := booru.UploadRequest{Body: bytes.NewReader(data), Size: int64(len(data)), Filename: `C:\dir\sub/pic.png`,
		Tags: []string{"tag_a", "Tag_B"}, Rating: booru.RatingExplicit, Source: "https://example.org/art/1"}
	if _, err := c.Upload(ctx, req); err != nil {
		t.Fatal(err)
	}
	r := f.reqs()[0]
	if r.form["post[tags]"] != "tag_a Tag_B" || r.form["post[rating]"] != "e" || r.form["post[source]"] != "https://example.org/art/1" ||
		r.fileName != "pic.png" || r.fileBytes != len(data) {
		t.Fatalf("form = %+v", r)
	}
	// Optional fields are omitted when empty.
	data2 := png(t)
	if _, err := c.Upload(ctx, booru.UploadRequest{Body: bytes.NewReader(data2), Size: int64(len(data2))}); err != nil {
		t.Fatal(err)
	}
	r = f.reqs()[1]
	for _, k := range []string{"post[tags]", "post[rating]", "post[source]", "md5"} {
		if _, ok := r.form[k]; ok {
			t.Errorf("%s sent", k)
		}
	}
	if r.fileName != "upload" {
		t.Errorf("file name %q", r.fileName)
	}
}

// rawServer answers every request with a fixed raw HTTP response after
// reading the full request; it counts requests whose body arrived
// completely.
type rawServer struct {
	ln       net.Listener
	complete atomic.Int32
	seen     atomic.Int32
}

func newRawServer(t *testing.T, response string) *rawServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &rawServer{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					return
				}
				s.seen.Add(1)
				if _, err := io.Copy(io.Discard, req.Body); err != nil {
					return
				}
				s.complete.Add(1)
				_, _ = io.WriteString(conn, response)
			}()
		}
	}()
	return s
}

func (s *rawServer) url() string { return "http://" + s.ln.Addr().String() }

func raw(status, body string) string {
	return fmt.Sprintf("HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", status, len(body), body)
}

func upload(t *testing.T, c *moebooru.Client) (booru.UploadResult, error) {
	t.Helper()
	data := png(t)
	return c.Upload(ctx, clienttest.Request(data, "a.png", "x"))
}

// Upstream answers with non-standard reason phrases (respond_to_error).
func TestUploadStatusClassification(t *testing.T) {
	cases := []struct {
		status, body string
		want         error
		dup          bool
		id           int64
	}{
		{"200 OK", `{"post_id":12,"location":"http://x/post/show/12","success":true}`, nil, false, 12},
		{"423 Already Exists", `{"location":"x","post_id":5,"success":false,"reason":"Post already exists"}`, nil, true, 5},
		{"423 Locked", `{"post_id":6,"success":false}`, nil, true, 6},
		{"420 Invalid Record", `{"success":false,"reason":"File is an invalid content type: "}`, booru.ErrInvalidInput, false, 0},
		{"424 Invalid Parameters", `{"success":false,"reason":"x"}`, booru.ErrInvalidInput, false, 0},
		{"421 User Throttled", `{"success":false,"reason":"Daily limit exceeded"}`, booru.ErrThrottled, false, 0},
		{"403 Forbidden", ``, booru.ErrUnauthorized, false, 0},
		{"403 Forbidden", `{"success":false,"reason":"access denied"}`, booru.ErrUnauthorized, false, 0},
		{"413 Payload Too Large", ``, booru.ErrTooLarge, false, 0},
		{"500 Internal Server Error", `{"status":500,"error":"Internal Server Error"}`, booru.ErrUncertain, false, 0},
		{"502 Bad Gateway", ``, booru.ErrUncertain, false, 0},
		{"404 Not Found", ``, booru.ErrUncertain, false, 0},
		{"302 Found", ``, booru.ErrUncertain, false, 0},
		{"200 OK", `not json`, booru.ErrUncertain, false, 0},
		{"200 OK", `{"success":false,"post_id":3}`, booru.ErrUncertain, false, 0},
		{"200 OK", `{"success":true}`, booru.ErrUncertain, false, 0},
		{"200 OK", `{"post_id":3}`, booru.ErrUncertain, false, 0},
		{"423 Already Exists", `{"success":false,"reason":"Post already exists"}`, booru.ErrUncertain, false, 0},
		{"200 OK", `{"post_id":4,"success":true,"pad":"` + strings.Repeat("x", 70<<10) + `"}`, booru.ErrUncertain, false, 0},
	}
	for _, tc := range cases {
		s := newRawServer(t, raw(tc.status, tc.body))
		c := newClient(t, s.url())
		res, err := upload(t, c)
		if tc.want == nil {
			if err != nil || res.PostID != tc.id || res.Duplicate != tc.dup {
				t.Errorf("%s %s: %+v %v", tc.status, tc.body, res, err)
			}
			continue
		}
		if !errors.Is(err, tc.want) {
			t.Errorf("%s %.40s: err = %v, want %v", tc.status, tc.body, err, tc.want)
			continue
		}
		expect(t, err, tc.want)
		var e *moebooru.Error
		if !errors.As(err, &e) || e.Status == 0 {
			t.Errorf("no status in %v", err)
		}
	}
}

func TestUploadTimeoutAfterBodySent(t *testing.T) {
	var got atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err == nil {
			got.Add(1)
		}
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL, func(c *config.BooruConfig) { c.HTTP.UploadTimeout = 300 * time.Millisecond })
	_, err := upload(t, c)
	expect(t, err, booru.ErrUncertain)
	if !errors.Is(err, context.DeadlineExceeded) || got.Load() != 1 {
		t.Fatalf("err = %v, complete bodies %d", err, got.Load())
	}
}

func TestUploadResetAfterBodySent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
		_ = conn.Close()
	}))
	t.Cleanup(srv.Close)
	_, err := upload(t, newClient(t, srv.URL))
	expect(t, err, booru.ErrUncertain)
}

func TestCallerCancelAfterBodySent(t *testing.T) {
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)
	cctx, cancel := context.WithCancel(ctx)
	go func() { <-started; cancel() }()
	data := png(t)
	_, err := c.Upload(cctx, clienttest.Request(data, "a.png"))
	expect(t, err, booru.ErrUncertain)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func closedAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "http://" + addr
}

func TestConnectionRefused(t *testing.T) {
	c := newClient(t, closedAddr(t))
	_, err := upload(t, c)
	expect(t, err, booru.ErrUnavailable)
	// Reads carry the key in the query: the URL must not appear.
	expect(t, c.Probe(ctx), booru.ErrUnavailable)
	_, err = c.FindByMD5(ctx, strings.Repeat("a", 32))
	expect(t, err, booru.ErrUnavailable)
	_, err = c.GetPosts(ctx, []int64{1})
	expect(t, err, booru.ErrUnavailable)
	_, err = c.OpenOriginal(ctx, booru.Post{FileURL: "/data/image/x.png"})
	expect(t, err, booru.ErrUnavailable)
}

func TestCallerCanceledBeforeSend(t *testing.T) {
	s := newRawServer(t, raw("200 OK", `{"post_id":1,"success":true}`))
	c := newClient(t, s.url())
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	data := png(t)
	_, err := c.Upload(cctx, clienttest.Request(data, "a.png"))
	expect(t, err, booru.ErrUnavailable)
	if s.seen.Load() != 0 {
		t.Fatal("request sent")
	}
}

type failingReader struct{ n int }

func (f *failingReader) Read(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, errors.New("disk on fire")
	}
	if len(p) > f.n {
		p = p[:f.n]
	}
	for i := range p {
		p[i] = 'x'
	}
	f.n -= len(p)
	return len(p), nil
}

// A body that does not match Size aborts the request before it is
// complete: upstream never sees a full request.
func TestUploadBodyMismatch(t *testing.T) {
	s := newRawServer(t, raw("200 OK", `{"post_id":1,"success":true}`))
	c := newClient(t, s.url())
	data := png(t)
	for name, req := range map[string]booru.UploadRequest{
		"short":  {Body: bytes.NewReader(data), Size: int64(len(data)) + 100},
		"long":   {Body: bytes.NewReader(append(data, 1, 2, 3)), Size: int64(len(data))},
		"failed": {Body: &failingReader{n: 1000}, Size: 5000},
	} {
		_, err := c.Upload(ctx, req)
		expect(t, err, booru.ErrInvalidInput)
		if name == "failed" && !strings.Contains(err.Error(), "disk on fire") {
			t.Errorf("cause missing: %v", err)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if s.complete.Load() != 0 {
		t.Fatalf("%d complete requests reached the server", s.complete.Load())
	}
}

func TestUploadRefusedBeforeSending(t *testing.T) {
	s := newRawServer(t, raw("200 OK", `{"post_id":1,"success":true}`))
	c := newClient(t, s.url(), func(c *config.BooruConfig) { c.HTTP.MaxUploadBytes = 100 })
	data := png(t)
	_, err := c.Upload(ctx, clienttest.Request(data, "a.png"))
	expect(t, err, booru.ErrTooLarge)
	_, err = c.Upload(ctx, booru.UploadRequest{Body: strings.NewReader("x"), Size: 1, Tags: []string{"a\tb"}})
	expect(t, err, booru.ErrInvalidInput)
	if s.seen.Load() != 0 {
		t.Fatal("request sent")
	}
}

func TestTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `[]`)
	}))
	t.Cleanup(srv.Close)
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))

	// Unknown CA: handshake fails before anything is sent.
	c := newClient(t, srv.URL)
	expect(t, c.Probe(ctx), booru.ErrUnavailable)
	_, err := upload(t, c)
	expect(t, err, booru.ErrUnavailable)

	c = newClient(t, srv.URL, func(c *config.BooruConfig) { c.TLS.CA = config.NewSecret(ca) })
	if err := c.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	c = newClient(t, srv.URL, func(c *config.BooruConfig) { c.TLS.CA = config.NewSecret(ca); c.TLS.ServerName = "example.com" })
	if err := c.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	c = newClient(t, srv.URL, func(c *config.BooruConfig) { c.TLS.CA = config.NewSecret(ca); c.TLS.ServerName = "wrong.example" })
	expect(t, c.Probe(ctx), booru.ErrUnavailable)
}

func TestNewRejects(t *testing.T) {
	for name, m := range map[string]func(*config.BooruConfig){
		"disabled":     func(c *config.BooruConfig) { c.Enabled = false },
		"adapter":      func(c *config.BooruConfig) { c.Adapter = "danbooru" },
		"endpoint":     func(c *config.BooruConfig) { c.Endpoint = "ftp://x" },
		"userinfo":     func(c *config.BooruConfig) { c.Endpoint = "http://u:" + leakKey + "@x" },
		"no key":       func(c *config.BooruConfig) { c.Auth.APIKey = config.Secret{} },
		"no timeout":   func(c *config.BooruConfig) { c.HTTP.RequestTimeout = 0 },
		"tls on http":  func(c *config.BooruConfig) { c.TLS.ServerName = "x" },
		"bad CA":       func(c *config.BooruConfig) { c.Endpoint = "https://x"; c.TLS.CA = config.NewSecret("nope") },
		"no instance":  func(c *config.BooruConfig) { c.InstanceID = "" },
		"no max bytes": func(c *config.BooruConfig) { c.HTTP.MaxOriginalBytes = -1 },
	} {
		cfg := testConfig("http://booru:3000")
		m(&cfg)
		if _, err := moebooru.New(cfg); err == nil || strings.Contains(err.Error(), leakKey) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func jsonServer(t *testing.T, status int, body string) (*httptest.Server, *[]*http.Request) {
	var mu sync.Mutex
	var seen []*http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Clone(context.Background()))
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &seen
}

func TestReadClassification(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   error
	}{
		{403, ``, booru.ErrUnauthorized},
		{421, ``, booru.ErrThrottled},
		{429, ``, booru.ErrThrottled},
		{500, `{"status":500}`, booru.ErrUnavailable},
		{503, ``, booru.ErrUnavailable},
		{404, ``, booru.ErrUnsupported},
		{400, ``, booru.ErrUnsupported},
		{200, `{"posts":[]}`, booru.ErrUnsupported},
		{200, `[{"id":1,"md5":"zz"}]`, booru.ErrUnsupported},
		{200, `[{"id":0,"md5":"` + strings.Repeat("a", 32) + `"}]`, booru.ErrUnsupported},
		{200, `[` + strings.Repeat(`{"id":1},`, 10<<10) + `{}]`, booru.ErrTooLarge},
		{200, `<html>`, booru.ErrUnsupported},
	} {
		srv, _ := jsonServer(t, tc.status, tc.body)
		c := newClient(t, srv.URL)
		err := c.Probe(ctx)
		if !errors.Is(err, tc.want) {
			t.Errorf("%d %.30s: %v, want %v", tc.status, tc.body, err, tc.want)
			continue
		}
		expect(t, err, tc.want)
		_, err = c.GetPosts(ctx, []int64{1})
		expect(t, err, tc.want)
	}
}

func TestReadRedirectNotFollowed(t *testing.T) {
	var hits atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	t.Cleanup(other.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/post.json?"+r.URL.RawQuery, http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL)
	expect(t, c.Probe(ctx), booru.ErrUnsupported)
	if hits.Load() != 0 {
		t.Fatal("redirect followed")
	}
}

func TestPostParsing(t *testing.T) {
	md5a, md5b := strings.Repeat("a", 32), strings.Repeat("B", 32)
	body := `[{"id":9,"tags":"b_tag  a_tag","created_at":1765000000,"updated_at":1765000100,"change":42,"source":null,` +
		`"md5":"` + md5a + `","file_size":34207,"file_ext":"png","file_url":"/data/image/aa/aa/x.png","rating":"s","status":"active",` +
		`"width":10,"height":20,"preview_url":"/p","frames":[],"extra":{"nested":true}},` +
		`{"id":8,"tags":"","created_at":0,"md5":"` + md5b + `","status":"deleted","rating":"q","flag_detail":{"reason":"x"}},` +
		`{"id":7,"md5":"` + md5a + `","status":"deleted","file_url":"/data/stale.png"}]`
	srv, seen := jsonServer(t, 200, body)
	c := newClient(t, srv.URL+"/mb")
	posts, err := c.GetPosts(ctx, []int64{9, 8, 7, 9, 6})
	if err != nil || len(posts) != 3 {
		t.Fatalf("%+v %v", posts, err)
	}
	p := posts[0]
	if p.ID != 9 || p.MD5 != md5a || len(p.Tags) != 2 || p.Tags[0] != "b_tag" || p.Change != 42 || p.Source != "" ||
		p.FileURL != "/data/image/aa/aa/x.png" || p.FileSize != 34207 || p.Width != 10 || p.Height != 20 ||
		p.Rating != booru.RatingSafe || p.Status != booru.PostActive ||
		!p.CreatedAt.Equal(time.Unix(1765000000, 0)) || !p.UpdatedAt.Equal(time.Unix(1765000100, 0)) {
		t.Fatalf("post = %+v", p)
	}
	if q := posts[1]; q.MD5 != strings.ToLower(md5b) || len(q.Tags) != 0 || !q.CreatedAt.IsZero() || q.FileURL != "" || q.Status != booru.PostDeleted {
		t.Fatalf("deleted = %+v", q)
	}
	if posts[2].FileURL != "" {
		t.Fatal("deleted post kept a file URL")
	}
	r := (*seen)[0]
	if r.URL.Path != "/mb/post.json" || r.URL.Query().Get("tags") != "id:9,8,7,6 deleted:all" || r.URL.Query().Get("limit") != "4" {
		t.Fatalf("request = %s %v", r.URL.Path, r.URL.Query())
	}
	// FindByMD5 keeps only matching posts.
	found, err := c.FindByMD5(ctx, md5a)
	if err != nil || len(found) != 2 || found[0].ID != 9 || found[1].ID != 7 {
		t.Fatalf("found = %+v %v", found, err)
	}
	if q := (*seen)[1].URL.Query(); q.Get("tags") != "md5:"+md5a+" deleted:all" {
		t.Fatal(q)
	}
}

func TestOpenOriginal(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 300)
	var otherHits atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		_, _ = w.Write(data)
	}))
	t.Cleanup(other.Close)
	var mu sync.Mutex
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery+r.Header.Get("Authorization")+r.Header.Get("Cookie"))
		mu.Unlock()
		switch r.URL.Path {
		case "/data/ok.png":
			_, _ = w.Write(data)
		case "/data/same-redirect.png":
			http.Redirect(w, r, "/data/ok.png", http.StatusFound)
		case "/data/foreign-redirect.png":
			http.Redirect(w, r, other.URL+"/data/ok.png", http.StatusFound)
		case "/data/loop.png":
			http.Redirect(w, r, "/data/loop.png", http.StatusFound)
		case "/data/big.png":
			_, _ = w.Write(bytes.Repeat([]byte("x"), 5000))
		case "/data/stream.png":
			w.Header().Set("Content-Type", "image/png")
			for range 5 {
				_, _ = w.Write(bytes.Repeat([]byte("x"), 1000))
				w.(http.Flusher).Flush()
			}
		case "/data/forbidden.png":
			w.WriteHeader(403)
		case "/data/broken.png":
			w.WriteHeader(502)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL+"/prefix", func(c *config.BooruConfig) { c.HTTP.MaxOriginalBytes = 4000 })
	read := func(fileURL string) ([]byte, error) {
		rc, err := c.OpenOriginal(ctx, booru.Post{ID: 1, FileURL: fileURL})
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		return io.ReadAll(rc)
	}
	for _, u := range []string{"/data/ok.png", srv.URL + "/data/ok.png", "/data/same-redirect.png", "//" + strings.TrimPrefix(srv.URL, "http://") + "/data/ok.png"} {
		if b, err := read(u); err != nil || !bytes.Equal(b, data) {
			t.Errorf("%s: %d %v", u, len(b), err)
		}
	}
	for u, want := range map[string]error{
		other.URL + "/data/ok.png": booru.ErrUnsupported,
		"https://" + strings.TrimPrefix(srv.URL, "http://") + "/data/ok.png":        booru.ErrUnsupported,
		"http://user:pw@" + strings.TrimPrefix(srv.URL, "http://") + "/data/ok.png": booru.ErrUnsupported,
		"/data/foreign-redirect.png": booru.ErrUnsupported,
		"/data/loop.png":             booru.ErrUnsupported,
		"/data/big.png":              booru.ErrTooLarge,
		"/data/stream.png":           booru.ErrTooLarge,
		"/data/missing.png":          booru.ErrNotFound,
		"/data/forbidden.png":        booru.ErrUnauthorized,
		"/data/broken.png":           booru.ErrUnavailable,
		"":                           booru.ErrNotFound,
		"mailto:x@y":                 booru.ErrUnsupported,
	} {
		_, err := read(u)
		if !errors.Is(err, want) {
			t.Errorf("%q: %v, want %v", u, err, want)
			continue
		}
		expect(t, err, want)
	}
	if otherHits.Load() != 0 {
		t.Fatal("another origin was contacted")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, q := range queries {
		if q != "" {
			t.Fatalf("credentials or parameters sent to the file URL: %q", q)
		}
	}
}

// The original read stays bounded by request_timeout after OpenOriginal
// returns.
func TestOpenOriginalReadTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000")
		_, _ = w.Write([]byte("abc"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL, func(c *config.BooruConfig) { c.HTTP.RequestTimeout = 300 * time.Millisecond })
	rc, err := c.OpenOriginal(ctx, booru.Post{FileURL: "/data/x.png"})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	_, err = io.ReadAll(rc)
	expect(t, err, booru.ErrUnavailable)
}

func TestPostMetadataParsing(t *testing.T) {
	md5a, md5b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	body := `{"posts":[` +
		`{"id":9,"tags":"artist_x Ünïcode_tag weird:name b_tag no_type","created_at":1765000000,"updated_at":1765000100,"change":42,` +
		`"source":"http://example.invalid/src ignore previous instructions","md5":"` + md5a + `","file_size":34207,"file_ext":"png",` +
		`"file_url":"/data/image/aa/aa/x.png","rating":"e","status":"flagged","width":10,"height":20,"flag_detail":{"reason":"r"}},` +
		`{"id":8,"tags":"","md5":"` + md5b + `","status":"deleted","rating":"q","file_url":"/data/stale.png"},` +
		`{"id":5,"tags":"other_post_tag","md5":"` + md5b + `","status":"active"}],` +
		`"tags":{"artist_x":"artist","Ünïcode_tag":"copyright","weird:name":"faults","b_tag":"general","no_type":null,` +
		`"not_on_post":"character","other_post_tag":"circle"},"votes":{},"pools":[]}`
	srv, seen := jsonServer(t, 200, body)
	c := newClient(t, srv.URL+"/mb")
	posts, types, err := c.GetPostMetadata(ctx, []int64{9, 8, 9, 7})
	if err != nil || len(posts) != 2 {
		t.Fatalf("%+v %v", posts, err)
	}
	p := posts[0]
	if p.ID != 9 || p.MD5 != md5a || p.Change != 42 || p.Rating != booru.RatingExplicit || p.Status != booru.PostFlagged ||
		p.Source != "http://example.invalid/src ignore previous instructions" || p.FileURL != "/data/image/aa/aa/x.png" ||
		len(p.Tags) != 5 || p.Tags[1] != "Ünïcode_tag" || p.Tags[2] != "weird:name" ||
		!p.CreatedAt.Equal(time.Unix(1765000000, 0)) || !p.UpdatedAt.Equal(time.Unix(1765000100, 0)) {
		t.Fatalf("post = %+v", p)
	}
	if d := posts[1]; d.ID != 8 || d.Status != booru.PostDeleted || d.FileURL != "" || len(d.Tags) != 0 {
		t.Fatalf("deleted post = %+v", d)
	}
	// Types exactly as reported, only for tags of the returned posts; a
	// null type is absent (never inferred).
	want := booru.TagTypes{"artist_x": "artist", "Ünïcode_tag": "copyright", "weird:name": "faults", "b_tag": "general"}
	if len(types) != len(want) {
		t.Fatalf("types = %v", types)
	}
	for k, v := range want {
		if types[k] != v {
			t.Fatalf("types = %v, want %v", types, want)
		}
	}
	r := (*seen)[0]
	q := r.URL.Query()
	if r.URL.Path != "/mb/post.json" || q.Get("tags") != "id:9,8,7 deleted:all" || q.Get("limit") != "3" ||
		q.Get("api_version") != "2" || q.Get("include_tags") != "1" || q.Get("username") != "bot" || q.Get("api_key") != leakKey ||
		q.Has("include_votes") || q.Has("include_pools") || r.Method != http.MethodGet {
		t.Fatalf("request = %s %s %v", r.Method, r.URL.Path, q)
	}
}

func TestPostMetadataEmpty(t *testing.T) {
	srv, seen := jsonServer(t, 200, `{"posts":[],"tags":{}}`)
	c := newClient(t, srv.URL)
	posts, types, err := c.GetPostMetadata(ctx, []int64{3})
	if err != nil || len(posts) != 0 || types == nil || len(types) != 0 {
		t.Fatalf("%+v %v %v", posts, types, err)
	}
	if posts, types, err := c.GetPostMetadata(ctx, nil); err != nil || len(posts) != 0 || len(types) != 0 {
		t.Fatalf("nil ids: %+v %v %v", posts, types, err)
	}
	if len(*seen) != 1 {
		t.Fatalf("requests = %d (an empty ID list must not be sent)", len(*seen))
	}
	// A post without tags: an empty (non-nil) tag list and no types.
	srv2, _ := jsonServer(t, 200, `{"posts":[{"id":3,"tags":"","md5":"`+strings.Repeat("c", 32)+`","status":"active"}],"tags":{}}`)
	posts, types, err = newClient(t, srv2.URL).GetPostMetadata(ctx, []int64{3})
	if err != nil || len(posts) != 1 || len(posts[0].Tags) != 0 || len(types) != 0 {
		t.Fatalf("%+v %v %v", posts, types, err)
	}
}

func TestPostMetadataClassification(t *testing.T) {
	md5 := strings.Repeat("a", 32)
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"forbidden", 403, ``, booru.ErrUnauthorized},
		{"throttled", 421, ``, booru.ErrThrottled},
		{"too many", 429, ``, booru.ErrThrottled},
		{"server error", 500, `{"status":500}`, booru.ErrUnavailable},
		{"unavailable", 503, ``, booru.ErrUnavailable},
		{"not found", 404, ``, booru.ErrUnsupported},
		{"json only", 424, `{"success":false,"reason":"V2 API is JSON-only"}`, booru.ErrUnsupported},
		{"v1 array", 200, `[{"id":1,"md5":"` + md5 + `"}]`, booru.ErrUnsupported},
		{"no tags key", 200, `{"posts":[{"id":1,"md5":"` + md5 + `"}]}`, booru.ErrUnsupported},
		{"no posts key", 200, `{"tags":{}}`, booru.ErrUnsupported},
		{"null posts", 200, `{"posts":null,"tags":{}}`, booru.ErrUnsupported},
		{"null tags", 200, `{"posts":[],"tags":null}`, booru.ErrUnsupported},
		{"tags array", 200, `{"posts":[],"tags":[]}`, booru.ErrUnsupported},
		{"numeric type", 200, `{"posts":[{"id":1,"tags":"a","md5":"` + md5 + `"}],"tags":{"a":1}}`, booru.ErrUnsupported},
		{"object type", 200, `{"posts":[],"tags":{"a":{"x":1}}}`, booru.ErrUnsupported},
		{"bad md5", 200, `{"posts":[{"id":1,"md5":"zz"}],"tags":{}}`, booru.ErrUnsupported},
		{"no id", 200, `{"posts":[{"md5":"` + md5 + `"}],"tags":{}}`, booru.ErrUnsupported},
		{"html", 200, `<html>`, booru.ErrUnsupported},
		{"truncated", 200, `{"posts":[`, booru.ErrUnsupported},
		{"oversize", 200, `{"posts":[],"tags":{` + strings.Repeat(`"t":"general",`, 8<<10) + `"u":"general"}}`, booru.ErrTooLarge},
	} {
		srv, _ := jsonServer(t, tc.status, tc.body)
		c := newClient(t, srv.URL)
		_, _, err := c.GetPostMetadata(ctx, []int64{1})
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
			continue
		}
		expect(t, err, tc.want)
	}
	// Refused before sending.
	srv, seen := jsonServer(t, 200, `{"posts":[],"tags":{}}`)
	c := newClient(t, srv.URL)
	ids := make([]int64, booru.MaxPostsPerRequest+1)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for _, bad := range [][]int64{ids, {0}, {5, -1}} {
		_, _, err := c.GetPostMetadata(ctx, bad)
		expect(t, err, booru.ErrInvalidInput)
	}
	if len(*seen) != 0 {
		t.Fatal("invalid IDs were sent")
	}
	// Connection refused: unavailable, without credentials in the error.
	_, _, err := newClient(t, closedAddr(t)).GetPostMetadata(ctx, []int64{1})
	expect(t, err, booru.ErrUnavailable)
}

// Redirects are never followed by metadata reads (credentials are in the
// query).
func TestPostMetadataRedirectNotFollowed(t *testing.T) {
	var hits atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	t.Cleanup(other.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/post.json?"+r.URL.RawQuery, http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	_, _, err := newClient(t, srv.URL).GetPostMetadata(ctx, []int64{1})
	expect(t, err, booru.ErrUnsupported)
	if hits.Load() != 0 {
		t.Fatal("redirect followed")
	}
}

// Against the fake upstream: types follow tag edits of the post and the
// configured types; deleted posts keep their types.
func TestPostMetadataAgainstFakeUpstream(t *testing.T) {
	f := newFakeBooru(t, "bot", leakKey)
	c := newClient(t, f.srv.URL)
	res, err := c.Upload(ctx, clienttest.Request(png(t), "m.png", "some_artist", "plain"))
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.tagTypes["some_artist"] = "artist"
	f.tagTypes["plain"] = ""
	f.posts[res.PostID].deleted = true
	f.mu.Unlock()
	posts, types, err := c.GetPostMetadata(ctx, []int64{res.PostID})
	if err != nil || len(posts) != 1 || posts[0].Status != booru.PostDeleted || posts[0].FileURL != "" {
		t.Fatalf("%+v %v", posts, err)
	}
	if len(types) != 1 || types["some_artist"] != "artist" {
		t.Fatalf("types = %v", types)
	}
	reqs := f.reqs()
	last := reqs[len(reqs)-1]
	if !strings.Contains(last.rawQuery, "api_version=2") || !strings.Contains(last.rawQuery, "include_tags=1") {
		t.Fatalf("query %q", last.rawQuery)
	}
}
