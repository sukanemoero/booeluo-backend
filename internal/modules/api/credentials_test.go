package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

type fakeCoreMediaAuth struct {
	allow bool
	calls int
	lastR int64
	lastN string
}

func (f *fakeCoreMediaAuth) OpenOriginal(context.Context, int64, secrets.Secret, int64) (coreclient.OriginalMedia, error) {
	return coreclient.OriginalMedia{}, nil
}
func (f *fakeCoreMediaAuth) WriteTagsAdditive(context.Context, int64, secrets.Secret, coreclient.AdditiveTagRequest) (coreclient.AdditiveTagResponse, error) {
	return coreclient.AdditiveTagResponse{}, nil
}
func (f *fakeCoreMediaAuth) SubmitIngestion(context.Context, secrets.Secret, string, string, []byte, string, string) (coreclient.IngestionResponse, error) {
	return coreclient.IngestionResponse{}, nil
}
func (f *fakeCoreMediaAuth) VerifyResourceEdit(context.Context, int64, secrets.Secret) (bool, error) {
	return f.allow, nil
}
func (f *fakeCoreMediaAuth) VerifyConnectionCredentialBinding(_ context.Context, resID int64, credName string, _ secrets.Secret) (bool, error) {
	f.calls++
	f.lastR = resID
	f.lastN = credName
	return f.allow, nil
}

type fakeOpenBaoBroker struct {
	writes int
	err error
}

func (b *fakeOpenBaoBroker) WriteSecret(context.Context, string, map[string]any) (int, error) {
	b.writes++
	return 1, b.err
}
func (b *fakeOpenBaoBroker) WriteSecretCAS(context.Context, string, map[string]any, *int) (int, error) {
	b.writes++
	return 1, b.err
}
func (b *fakeOpenBaoBroker) ReadMetadata(context.Context, string) (securityclient.SecretMetadata, error) {
	return securityclient.SecretMetadata{}, b.err
}
func (b *fakeOpenBaoBroker) DestroyVersion(context.Context, string, int) error { return nil }

func TestCredentialBindingRejectsUnboundAndMismatchedConnection(t *testing.T) {
	coreAuth := &fakeCoreMediaAuth{allow: false}
	bao := &fakeOpenBaoBroker{}
	srv := &Server{st: Stores{CoreMedia: coreAuth, OpenBaoCredentials: bao}}

	// 1. Missing X-Core-Resource-Id / X-Core-Bearer-Token -> 403, 0 OpenBao writes (even for admin!).
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/conn-a", bytes.NewBufferString(`{"api_key":"sk-123"}`))
	req.SetPathValue("name", "conn-a")
	rec := httptest.NewRecorder()
	srv.uploadCredential(rec, req, &principal{name: "admin", admin: true})
	if rec.Code != http.StatusForbidden || bao.writes != 0 {
		t.Fatalf("expected 403 and 0 writes when binding headers missing, got code=%d writes=%d", rec.Code, bao.writes)
	}

	// 2. Mismatched Connection / credential_ref -> 403, 0 OpenBao writes.
	req = httptest.NewRequest(http.MethodPost, "/v1/credentials/conn-b", bytes.NewBufferString(`{"api_key":"sk-123"}`))
	req.SetPathValue("name", "conn-b")
	req.Header.Set("X-Core-Resource-Id", "42")
	req.Header.Set("X-Core-Bearer-Token", "tok-user")
	rec = httptest.NewRecorder()
	srv.uploadCredential(rec, req, &principal{name: "editor", admin: false})
	if rec.Code != http.StatusForbidden || bao.writes != 0 || coreAuth.lastR != 42 || coreAuth.lastN != "conn-b" {
		t.Fatalf("expected 403 denied binding for (42, conn-b), got code=%d writes=%d last=(%d,%s)", rec.Code, bao.writes, coreAuth.lastR, coreAuth.lastN)
	}

	// 3. Exact authorized Connection + credential_ref -> 201 Created, 1 write.
	coreAuth.allow = true
	req = httptest.NewRequest(http.MethodPost, "/v1/credentials/conn-a", bytes.NewBufferString(`{"api_key":"sk-123","expected_version":0}`))
	req.SetPathValue("name", "conn-a")
	req.Header.Set("X-Core-Resource-Id", "42")
	req.Header.Set("X-Core-Bearer-Token", "tok-user")
	rec = httptest.NewRecorder()
	srv.uploadCredential(rec, req, &principal{name: "editor", admin: false})
	if rec.Code != http.StatusCreated || bao.writes != 1 {
		t.Fatalf("expected 201 and 1 write for authorized binding, got code=%d writes=%d", rec.Code, bao.writes)
	}
}

func TestCredentialBrokerDistinguishesDeniedMissingAndUnavailable(t *testing.T) {
	for _, tc := range []struct {
		method string
		err error
		status int
		code string
	}{
		{"GET", federation.ErrSecretDenied, 403, "credential_policy_denied"},
		{"GET", federation.ErrSecretVersionMissing, 404, "credential_not_found"},
		{"GET", federation.ErrSecurityUnavailable, 502, "credential_metadata_unavailable"},
		{"POST", federation.ErrSecretDenied, 403, "credential_policy_denied"},
		{"POST", federation.ErrSecurityUnavailable, 502, "credential_write_failed"},
	} {
		broker := &fakeOpenBaoBroker{err: fmt.Errorf("private diagnostic: %w", tc.err)}
		srv := &Server{st: Stores{CoreMedia: &fakeCoreMediaAuth{allow: true}, OpenBaoCredentials: broker}}
		req := httptest.NewRequest(tc.method, "/v1/credentials/conn-a", bytes.NewBufferString(`{"api_key":"fixture","expected_version":0}`))
		req.SetPathValue("name", "conn-a")
		req.Header.Set("X-Core-Resource-Id", "42")
		req.Header.Set("X-Core-Bearer-Token", "fixture")
		rec := httptest.NewRecorder()
		if tc.method == "GET" {
			srv.credentialMetadata(rec, req, &principal{name: "editor"})
		} else {
			srv.uploadCredential(rec, req, &principal{name: "editor"})
		}
		var out struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if rec.Code != tc.status || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Error.Code != tc.code || bytes.Contains(rec.Body.Bytes(), []byte("private diagnostic")) {
			t.Fatalf("%+v: %d %s", tc, rec.Code, rec.Body.String())
		}
	}
}
