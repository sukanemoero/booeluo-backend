package moebooru

import (
	"net/http"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// Environment proxy variables are ignored; uploads never reuse a pooled
// connection; TLS verification stays on.
func TestTransportSettings(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://proxy.invalid:3128")
	t.Setenv("HTTPS_PROXY", "http://proxy.invalid:3128")
	c, err := New(config.BooruConfig{Enabled: true, Adapter: "moebooru", InstanceID: "x", Endpoint: "https://booru.internal",
		Auth: config.BooruAuthConfig{Username: "u", APIKey: config.NewSecret("k")},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: time.Second, RequestTimeout: time.Second, UploadTimeout: time.Second,
			MaxUploadBytes: 1, MaxOriginalBytes: 1, MaxResponseBytes: 1}})
	if err != nil {
		t.Fatal(err)
	}
	for name, h := range map[string]*http.Client{"api": c.api, "upload": c.upload, "files": c.files} {
		tr := h.Transport.(*http.Transport)
		if tr.Proxy != nil || tr.TLSClientConfig == nil || tr.TLSClientConfig.InsecureSkipVerify || !tr.DisableCompression {
			t.Errorf("%s transport: %+v", name, tr)
		}
		if tr.TLSHandshakeTimeout != time.Second {
			t.Errorf("%s handshake timeout %s", name, tr.TLSHandshakeTimeout)
		}
	}
	if !c.upload.Transport.(*http.Transport).DisableKeepAlives || c.api.Transport.(*http.Transport).DisableKeepAlives {
		t.Error("keep-alive settings")
	}
	if c.api.CheckRedirect == nil || c.upload.CheckRedirect == nil {
		t.Error("redirects not disabled")
	}
}

// Tags are split on ASCII whitespace only, like Moebooru: Unicode spaces
// (NEL, NBSP) stay inside the tag (verified live: Moebooru accepts them).
func TestSplitTagsASCIIWhitespaceOnly(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"  a  b\tc\nd\re\vf\fg ", []string{"a", "b", "c", "d", "e", "f", "g"}},
		{"nel\u0085x ok", []string{"nel\u0085x", "ok"}},
		{"nb sp ok", []string{"nb sp", "ok"}},
		{"ideo　space", []string{"ideo　space"}},
	}
	for _, c := range cases {
		got := splitTags(c.in)
		if len(got) != len(c.want) {
			t.Fatalf("splitTags(%q) = %q, want %q", c.in, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("splitTags(%q) = %q, want %q", c.in, got, c.want)
			}
		}
	}
	p, err := apiPost{ID: 1, MD5: "0123456789abcdef0123456789abcdef", Tags: "nel\u0085x ok"}.post()
	if err != nil || len(p.Tags) != 2 || p.Tags[0] != "nel\u0085x" {
		t.Fatalf("post() tags = %q, %v", p.Tags, err)
	}
}
