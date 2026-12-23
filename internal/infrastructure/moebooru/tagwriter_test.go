package moebooru_test

import (
	"context"
	"errors"
	"io"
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
)

func tagWriter(t *testing.T, h http.HandlerFunc) *moebooru.TagWriter {
	return testTagWriter(t, h, false)
}

func testTagWriter(t *testing.T, h http.HandlerFunc, automatic bool) *moebooru.TagWriter {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := moebooru.New(config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "tw", Endpoint: srv.URL,
		Auth: config.BooruAuthConfig{Username: "svc", APIKey: config.NewSecret("sekrit-key-123")},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: time.Second, RequestTimeout: 2 * time.Second, UploadTimeout: 2 * time.Second,
			MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if automatic {
		return moebooru.NewAutomaticTagWriter(c)
	}
	return moebooru.NewTagWriter(c)
}

func TestTagWriterRequestShapeAndOutcomes(t *testing.T) {
	var mu sync.Mutex
	var forms []url.Values
	status, body := 200, `{"success":true}`
	w := tagWriter(t, func(rw http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f, _ := url.ParseQuery(string(b))
		mu.Lock()
		forms = append(forms, f)
		st, bd := status, body
		mu.Unlock()
		if r.URL.Path != "/post/update.json" || r.Method != http.MethodPost || r.URL.RawQuery != "" {
			t.Errorf("request %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		rw.WriteHeader(st)
		_, _ = io.WriteString(rw, bd)
	})
	ctx := context.Background()
	if err := w.AddTags(ctx, 5, []string{"a", "b"}, nil); err != nil {
		t.Fatal(err)
	}
	f := forms[0]
	if _, ok := f["post[old_tags]"]; !ok || f.Get("post[old_tags]") != "" || f.Get("post[tags]") != "a b" || f.Has("booeluo_expected_tags") ||
		f.Has("post[rating]") || f.Has("post[source]") || f.Get("id") != "5" {
		t.Fatalf("additive form %v", f)
	}
	if err := w.RemoveTags(ctx, 5, []string{"a"}, []string{"z", "a"}); err != nil {
		t.Fatal(err)
	}
	f = forms[1]
	if f.Get("post[old_tags]") != "a" || f.Get("post[tags]") != "" || f.Get("booeluo_expected_tags") != "a z" {
		t.Fatalf("removal form %v", f)
	}
	for _, bad := range [][]string{{"rating:e"}, {"-x"}, {"hold"}, {"a b"}, {}} {
		if err := w.AddTags(ctx, 5, bad, nil); !errors.Is(err, booru.ErrInvalidInput) {
			t.Fatalf("%v accepted: %v", bad, err)
		}
	}
	if len(forms) != 2 {
		t.Fatal("refused tags were sent")
	}
	cases := []struct {
		st       int
		body     string
		expected []string
		class    error
	}{
		{409, `{"success":false,"reason":"booeluo_precondition_failed"}`, []string{"a"}, moebooru.ErrPreconditionFailed},
		{409, `{"success":false,"reason":"booeluo_precondition_failed"}`, nil, booru.ErrUncertain},
		{409, `{}`, []string{"a"}, booru.ErrUncertain},
		{500, `oops`, nil, booru.ErrUncertain},
		{200, `{"success":false}`, nil, booru.ErrUncertain},
		{200, `garbage`, nil, booru.ErrUncertain},
		{403, `{"success":false}`, nil, booru.ErrUnauthorized},
		{404, ``, nil, booru.ErrNotFound},
		{422, `{"success":false}`, nil, booru.ErrInvalidInput},
	}
	for _, c := range cases {
		mu.Lock()
		status, body = c.st, c.body
		mu.Unlock()
		err := w.AddTags(ctx, 5, []string{"x"}, c.expected)
		if !errors.Is(err, c.class) {
			t.Errorf("%d %s: %v, want %v", c.st, c.body, err, c.class)
		}
		if err != nil && strings.Contains(err.Error(), "sekrit") {
			t.Fatal("key leaked")
		}
	}
}

func TestTagWriterGuardVersion(t *testing.T) {
	resp := `{"booeluo_writeback_guard":1,"post_row_lock":true,"expected_tags_precondition":"booeluo_expected_tags","precondition_status":409}`
	code := 200
	w := tagWriter(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("api_key") {
			t.Error("credentials sent to the capability endpoint")
		}
		rw.WriteHeader(code)
		_, _ = io.WriteString(rw, resp)
	})
	if v, err := w.GuardVersion(context.Background()); err != nil || v != 1 {
		t.Fatalf("%d %v", v, err)
	}
	code = 404
	if v, err := w.GuardVersion(context.Background()); err != nil || v != 0 {
		t.Fatalf("stock: %d %v", v, err)
	}
	code, resp = 200, `{"booeluo_writeback_guard":1,"post_row_lock":false}`
	if v, _ := w.GuardVersion(context.Background()); v != 0 {
		t.Fatal("incomplete capability accepted")
	}
}

func TestAutomaticTagWriterRequiresGuardOnlyRoute(t *testing.T) {
	var writes, version atomic.Int32
	version.Store(1)
	w := testTagWriter(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/booeluo/writeback_capabilities.json" {
			if version.Load() == 1 {
				io.WriteString(rw, `{"booeluo_writeback_guard":1,"post_row_lock":true,"expected_tags_precondition":"booeluo_expected_tags","precondition_status":409}`)
			} else {
				io.WriteString(rw, `{"booeluo_writeback_guard":2,"post_row_lock":true,"expected_tags_precondition":"booeluo_expected_tags","precondition_status":409,"additive_path":"/booeluo/writeback_tags.json"}`)
			}
			return
		}
		writes.Add(1)
		if r.URL.Path != "/booeluo/writeback_tags.json" || r.Method != http.MethodPost {
			t.Errorf("unsafe route %s %s", r.Method, r.URL.Path)
		}
		if err := r.ParseForm(); err != nil || r.Form.Get("post[old_tags]") != "" || !r.Form.Has("post[old_tags]") || r.Form.Get("post[tags]") != "new_tag" || r.Form.Get("booeluo_expected_tags") != "manual" {
			t.Errorf("invalid additive body: %v", err)
		}
		rw.WriteHeader(404)
	}, true)
	ctx := context.Background()
	if err := w.AddTags(ctx, 5, []string{"new_tag"}, []string{"manual"}); err == nil || writes.Load() != 0 {
		t.Fatalf("v1 send: %v", err)
	}
	version.Store(2)
	if err := w.RemoveTags(ctx, 5, []string{"manual"}, []string{"manual"}); err == nil || writes.Load() != 0 {
		t.Fatalf("remove: %v", err)
	}
	if err := w.AddTags(ctx, 5, []string{"new_tag"}, nil); err == nil || writes.Load() != 0 {
		t.Fatalf("missing expectation: %v", err)
	}
	if err := w.AddTags(ctx, 5, []string{"new_tag"}, []string{"manual"}); !errors.Is(err, booru.ErrNotFound) || writes.Load() != 1 {
		t.Fatalf("downgrade: %v writes=%d", err, writes.Load())
	}
}
