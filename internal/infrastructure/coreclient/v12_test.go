package coreclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func TestCoreV12OriginalAndAdditiveTags(t *testing.T) {
	sample := []byte("\x89PNG\r\n\x1a\nfixture-bytes")
	sum := sha256.Sum256(sample)
	hexSHA := hex.EncodeToString(sum[:])

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/core/v1/posts/42/original":
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("X-Booeluo-SHA256", hexSHA)
			w.Header().Set("X-Booeluo-MD5", "d41d8cd98f00b204e9800998ecf8427e")
			w.Header().Set("X-Booeluo-Post-Status", "active")
			_, _ = w.Write(sample)
		case r.Method == http.MethodPost && r.URL.Path == "/core/v1/posts/42/tags/additive":
			var req AdditiveTagRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.ExpectedTagDigest == "sha256:bad" {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":{"code":"tag_conflict"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(AdditiveTagResponse{
				PostID:    42,
				Tags:      []string{"ai_tag", "human_tag"},
				Added:     []string{"ai_tag"},
				Skipped:   []string{"human_tag"},
				TagDigest: "sha256:ok",
				Revision:  2,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := &Client{baseURL: srv.URL, client: srv.Client()}
	tok := secrets.New("test-core-api-token")

	orig, err := c.OpenOriginal(context.Background(), 42, tok, 1<<20)
	if err != nil {
		t.Fatalf("OpenOriginal failed: %v", err)
	}
	if orig.SHA256 != hexSHA || string(orig.Bytes) != string(sample) {
		t.Fatalf("unexpected OpenOriginal result: %+v", orig)
	}

	_, err = c.WriteTagsAdditive(context.Background(), 42, tok, AdditiveTagRequest{
		IdempotencyKey:    "wb-1",
		ExpectedTagDigest: "sha256:bad",
		AddTags:           []string{"ai_tag"},
	})
	if !errors.Is(err, ErrTagConflict) {
		t.Fatalf("expected ErrTagConflict on 409, got %v", err)
	}

	resp, err := c.WriteTagsAdditive(context.Background(), 42, tok, AdditiveTagRequest{
		IdempotencyKey: "wb-2",
		AddTags:        []string{"ai_tag", "human_tag"},
	})
	if err != nil || len(resp.Added) != 1 || resp.Added[0] != "ai_tag" {
		t.Fatalf("unexpected WriteTagsAdditive response: %+v err=%v", resp, err)
	}
}
