package providers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func TestAPIKeyHeaderWireContractAndDenylist(t *testing.T) {
	var gotAuth, gotAPIKey string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("X-API-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[0.1,0.2]}]}`))
	}))
	defer srv.Close()

	// 1. Valid api_key_header sends ONLY X-API-Key and NEVER Authorization (no double auth).
	conn := Connection{
		Name:           "core-conn-1",
		Dialect:        DialectOpenAICompatible,
		Target:         "custom",
		BaseURL:        srv.URL + "/v1",
		AuthMode:       "api_key_header",
		AuthHeaderName: "X-API-Key",
		Capabilities:   []Capability{CapEmbeddingText},
	}
	cl, err := NewGatedCoreClient(conn, secrets.New("sk-header-secret"), srv.Client())
	if err != nil {
		t.Fatalf("NewGatedCoreClient(api_key_header): %v", err)
	}
	if _, err := cl.postJSON(context.Background(), conn.withDefaults().Paths.Embeddings, map[string]any{"model": "m", "input": []string{"hi"}}); err != nil {
		t.Fatalf("postJSON(api_key_header): %v", err)
	}
	if gotAPIKey != "sk-header-secret" {
		t.Fatalf("expected X-API-Key header to match secret, got %q", gotAPIKey)
	}
	if gotAuth != "" {
		t.Fatalf("expected no Authorization header in api_key_header mode, got %q", gotAuth)
	}

	// 2. Bearer mode sends ONLY Authorization: Bearer and NEVER X-API-Key.
	gotAuth, gotAPIKey = "", ""
	bearerConn := Connection{
		Name:         "core-conn-2",
		Dialect:      DialectOpenAICompatible,
		Target:       "custom",
		BaseURL:      srv.URL + "/v1",
		AuthMode:     "bearer",
		Capabilities: []Capability{CapEmbeddingText},
	}
	bearerCl, err := NewGatedCoreClient(bearerConn, secrets.New("sk-bearer-secret"), srv.Client())
	if err != nil {
		t.Fatalf("NewGatedCoreClient(bearer): %v", err)
	}
	if _, err := bearerCl.postJSON(context.Background(), bearerConn.withDefaults().Paths.Embeddings, map[string]any{"model": "m", "input": []string{"hi"}}); err != nil {
		t.Fatalf("postJSON(bearer): %v", err)
	}
	if gotAuth != "Bearer sk-bearer-secret" || gotAPIKey != "" {
		t.Fatalf("unexpected bearer headers: auth=%q api_key=%q", gotAuth, gotAPIKey)
	}

	// 3. Denied headers, HTTP transport, and static header collisions fail closed.
	for _, bad := range []string{
		"", "Authorization", "Host", "Cookie", "X-Forwarded-For", "Transfer-Encoding",
		"X-Core-Delegation-Token", "Sec-Fetch-Site", "Proxy-Authorization", "X-Bad\r\nInject",
	} {
		c := conn
		c.AuthHeaderName = bad
		if _, err := NewGatedCoreClient(c, secrets.New("sk-secret"), srv.Client()); err == nil {
			t.Fatalf("expected auth_header_name %q to be rejected", bad)
		}
	}
	// Static header case-insensitive collision rejected.
	collide := conn
	collide.Headers = map[string]string{"x-api-key": "static"}
	if _, err := NewGatedCoreClient(collide, secrets.New("sk-secret"), srv.Client()); err == nil {
		t.Fatal("expected static header collision with auth_header_name to be rejected")
	}
	// Plain HTTP rejected for api_key_header even on loopback.
	httpConn := conn
	httpConn.BaseURL = "http://127.0.0.1:11434/v1"
	httpConn.AllowLoopbackHTTP = true
	if _, err := NewGatedCoreClient(httpConn, secrets.New("sk-secret"), srv.Client()); err == nil {
		t.Fatal("expected HTTP api_key_header to be rejected")
	}

	// 4. Redirect never forwards credentials.
	var leaked bool
	redirTarget := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "" || r.Header.Get("Authorization") != "" {
			leaked = true
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer redirTarget.Close()
	redirSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirTarget.URL, http.StatusFound)
	}))
	defer redirSrv.Close()
	redirHTTP := redirSrv.Client()
	redirHTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	redirConn := conn
	redirConn.BaseURL = redirSrv.URL + "/v1"
	redirCl, err := NewGatedCoreClient(redirConn, secrets.New("sk-secret"), redirHTTP)
	if err != nil {
		t.Fatalf("NewGatedCoreClient(redir): %v", err)
	}
	if _, err := redirCl.postJSON(context.Background(), redirConn.withDefaults().Paths.Embeddings, map[string]any{"model": "m", "input": []string{"hi"}}); err == nil {
		t.Fatal("expected 302 redirect to fail closed")
	}
	if leaked {
		t.Fatal("credential leaked across redirect")
	}
}
