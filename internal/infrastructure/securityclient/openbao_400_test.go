package securityclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

func TestOpenBaoHTTP400CertRoleDenialMapsToErrSecretDenied(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"errors":["invalid certificate or no client certificate supplied"]}`))
	}))
	defer srv.Close()

	c := &OpenBaoClient{
		cfg: OpenBaoConfig{
			Address:   srv.URL,
			CertMount: "cert",
			CertRole:  "backend-provider-reader",
			KVMount:   "kv",
			SecretKey: "api_key",
		},
		baseURL: srv.URL,
		client:  srv.Client(),
	}
	_, err := c.ResolvePinned(context.Background(), "security:openrouter", 1)
	if !errors.Is(err, federation.ErrSecretDenied) {
		t.Fatalf("expected ErrSecretDenied for HTTP 400 cert denial, got %v", err)
	}
}
