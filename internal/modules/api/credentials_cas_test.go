package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

type stubCoreMediaAuthz struct {
	CoreMediaClient
	allow bool
}

func (s stubCoreMediaAuthz) VerifyConnectionCredentialBinding(_ context.Context, _ int64, _ string, _ secrets.Secret) (bool, error) {
	return s.allow, nil
}

type stubCASBroker struct {
	writeCalls int
	version    int
	nextErr    error
}

func (b *stubCASBroker) WriteSecret(_ context.Context, _ string, _ map[string]any) (int, error) {
	b.writeCalls++
	if b.nextErr != nil {
		return 0, b.nextErr
	}
	b.version++
	return b.version, nil
}

func (b *stubCASBroker) WriteSecretCAS(_ context.Context, _ string, _ map[string]any, cas *int) (int, error) {
	b.writeCalls++
	if b.nextErr != nil {
		return 0, b.nextErr
	}
	if cas != nil && *cas != b.version {
		return 0, federation.ErrCredentialVersionConflict
	}
	b.version++
	return b.version, nil
}

func (b *stubCASBroker) ReadMetadata(_ context.Context, name string) (securityclient.SecretMetadata, error) {
	return securityclient.SecretMetadata{Ref: "security:" + name, CurrentVersion: b.version}, nil
}

func (b *stubCASBroker) DestroyVersion(_ context.Context, _ string, _ int) error {
	return nil
}

type stubNoCASBroker struct {
	writeCalls int
}

func (b *stubNoCASBroker) WriteSecret(_ context.Context, _ string, _ map[string]any) (int, error) {
	b.writeCalls++
	return 1, nil
}
func (b *stubNoCASBroker) ReadMetadata(_ context.Context, name string) (securityclient.SecretMetadata, error) {
	return securityclient.SecretMetadata{Ref: "security:" + name}, nil
}
func (b *stubNoCASBroker) DestroyVersion(_ context.Context, _ string, _ int) error {
	return nil
}

func TestCredentialCASIdempotencyAndAmbiguousReconciliation(t *testing.T) {
	claims := federation.VerifiedToken{
		Issuer:  "https://sec.example",
		Subject: "alice",
		Scopes:  []string{"core.registry.write"},
	}
	owner, err := claims.PrincipalKey()
	if err != nil {
		t.Fatal(err)
	}
	broker := &stubCASBroker{}
	opStore := newMemoryCredentialOpStore()
	srv := &Server{
		opts: Options{
			AuthMode:     federation.AuthModeIntegrated,
			MaxBodyBytes: 64 << 10,
			CoreTokenVerifier: stubTokenVerifier{fn: func(_ context.Context, _ string) (federation.VerifiedToken, error) {
				return claims, nil
			}},
		},
		st: Stores{
			CoreMedia:          stubCoreMediaAuthz{allow: true},
			OpenBaoCredentials: broker,
			CredentialOps:      opStore,
		},
	}
	p := &principal{name: owner}

	postCred := func(body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/credentials/conn_7", bytes.NewReader(body))
		req.SetPathValue("name", "conn_7")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Core-Resource-Id", "7")
		req.Header.Set("X-Core-Bearer-Token", "core-tok")
		rec := httptest.NewRecorder()
		srv.uploadCredential(rec, req, p)
		return rec
	}

	// 1. Missing expected_version in integrated mode is rejected BEFORE write.
	rec := postCred([]byte(`{"api_key":"synthetic-key-no-cas"}`))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("missing CAS in integrated mode: got %d (%s), want 422", rec.Code, rec.Body.String())
	}
	if broker.writeCalls != 0 {
		t.Fatalf("broker must not be called when CAS missing, got %d calls", broker.writeCalls)
	}

	// 2. Initial create with fixture (CAS=0) succeeds -> version 1.
	createFixture := apiHandoffFixture(t, "credential-create.request.synthetic.json")
	rec = postCred(createFixture)
	if rec.Code != http.StatusCreated {
		t.Fatalf("initial create CAS=0: got %d (%s), want 201", rec.Code, rec.Body.String())
	}
	if broker.writeCalls != 1 || broker.version != 1 {
		t.Fatalf("expected 1 write and version 1, got calls=%d ver=%d", broker.writeCalls, broker.version)
	}

	// 3. Replaying exact same operation_id + intent returns stored receipt with ZERO extra OpenBao writes.
	rec = postCred(createFixture)
	if rec.Code != http.StatusOK {
		t.Fatalf("idempotent replay: got %d (%s), want 200", rec.Code, rec.Body.String())
	}
	if broker.writeCalls != 1 {
		t.Fatalf("idempotent replay must not re-write OpenBao, got %d calls", broker.writeCalls)
	}

	// 4. Reusing same operation_id with DIFFERENT intent returns 409 conflict.
	changedIntent := []byte(`{"api_key":"different-key","expected_version":0,"operation_id":"fixture-operation-0001"}`)
	rec = postCred(changedIntent)
	if rec.Code != http.StatusConflict {
		t.Fatalf("changed intent with same operation_id: got %d (%s), want 409", rec.Code, rec.Body.String())
	}

	// 5. Updating version > 0 without replace_bundle=true fails closed 422.
	rec = postCred([]byte(`{"api_key":"synthetic-v2","expected_version":1,"operation_id":"op-no-replace"}`))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("missing replace_bundle: got %d (%s), want 422", rec.Code, rec.Body.String())
	}

	// 6. Replacement with canonical fixture (CAS=1, replace_bundle=true) succeeds -> version 2.
	replaceFixture := apiHandoffFixture(t, "credential-replacement.request.synthetic.json")
	rec = postCred(replaceFixture)
	if rec.Code != http.StatusCreated {
		t.Fatalf("replacement CAS=1: got %d (%s), want 201", rec.Code, rec.Body.String())
	}
	if broker.version != 2 {
		t.Fatalf("expected version 2, got %d", broker.version)
	}

	// 7. CAS race (stale expected_version=1 when current is 2) returns 409.
	rec = postCred([]byte(`{"api_key":"stale-race","expected_version":1,"replace_bundle":true,"operation_id":"op-cas-race"}`))
	if rec.Code != http.StatusConflict {
		t.Fatalf("CAS race: got %d (%s), want 409", rec.Code, rec.Body.String())
	}

	// 8. Ambiguous write marks operation ambiguous and blocks blind replay.
	broker.nextErr = federation.ErrSecurityUnavailable
	ambigPayload := []byte(`{"api_key":"ambig-key","expected_version":2,"replace_bundle":true,"operation_id":"op-ambig-1"}`)
	rec = postCred(ambigPayload)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("ambiguous write: got %d (%s), want 502", rec.Code, rec.Body.String())
	}
	callsBeforeReplay := broker.writeCalls
	broker.nextErr = nil
	rec = postCred(ambigPayload)
	if rec.Code != http.StatusConflict {
		t.Fatalf("replay of ambiguous operation must block with 409, got %d (%s)", rec.Code, rec.Body.String())
	}
	if broker.writeCalls != callsBeforeReplay {
		t.Fatalf("ambiguous operation replay must NOT blindly call broker")
	}

	// 9. Policy denied matches credential-denied.response.json.
	broker.nextErr = federation.ErrSecretDenied
	rec = postCred([]byte(`{"api_key":"denied-key","expected_version":2,"replace_bundle":true,"operation_id":"op-denied-1"}`))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied write: got %d (%s), want 403", rec.Code, rec.Body.String())
	}
	var gotDenied, wantDenied any
	_ = json.Unmarshal(rec.Body.Bytes(), &gotDenied)
	_ = json.Unmarshal(apiHandoffFixture(t, "credential-denied.response.json"), &wantDenied)
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "credential-denied.response.json")

	// 10. Broker without CAS support fails closed 501 BEFORE calling WriteSecret.
	noCAS := &stubNoCASBroker{}
	srv.st.OpenBaoCredentials = noCAS
	rec = postCred([]byte(`{"api_key":"no-cas-broker","expected_version":0,"operation_id":"op-nocas"}`))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("non-CAS broker: got %d (%s), want 501", rec.Code, rec.Body.String())
	}
	if noCAS.writeCalls != 0 {
		t.Fatalf("non-CAS broker must never be called, got %d calls", noCAS.writeCalls)
	}
}

type durableKeyOpStore struct {
	*memoryCredentialOpStore
	key         []byte
	failComplete bool
	failFail     bool
}

func (d *durableKeyOpStore) FingerprintKey(_ context.Context) ([]byte, error) {
	return d.key, nil
}
func (d *durableKeyOpStore) CompleteOperation(ctx context.Context, principal, credName, opID string, version int) error {
	if d.failComplete {
		return federation.ErrCoreUnavailable
	}
	return d.memoryCredentialOpStore.CompleteOperation(ctx, principal, credName, opID, version)
}
func (d *durableKeyOpStore) FailOperation(ctx context.Context, principal, credName, opID string) error {
	if d.failFail {
		return federation.ErrCoreUnavailable
	}
	return d.memoryCredentialOpStore.FailOperation(ctx, principal, credName, opID)
}

func TestCredentialIdempotencyAcrossRestartAndPersistenceFailures(t *testing.T) {
	claims := federation.VerifiedToken{
		Issuer:  "https://sec.example",
		Subject: "alice",
		Scopes:  []string{"core.registry.write"},
	}
	owner, err := claims.PrincipalKey()
	if err != nil {
		t.Fatal(err)
	}
	sharedKey := []byte("0123456789abcdef0123456789abcdef")
	opStore := &durableKeyOpStore{
		memoryCredentialOpStore: newMemoryCredentialOpStore(),
		key:                     sharedKey,
	}
	broker := &stubCASBroker{}
	makeSrv := func() *Server {
		return &Server{
			opts: Options{
				AuthMode:     federation.AuthModeIntegrated,
				MaxBodyBytes: 64 << 10,
				CoreTokenVerifier: stubTokenVerifier{fn: func(_ context.Context, _ string) (federation.VerifiedToken, error) {
					return claims, nil
				}},
			},
			st: Stores{
				CoreMedia:          stubCoreMediaAuthz{allow: true},
				OpenBaoCredentials: broker,
				CredentialOps:      opStore,
			},
		}
	}
	p := &principal{name: owner}
	post := func(srv *Server, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/credentials/conn_9", bytes.NewReader(body))
		req.SetPathValue("name", "conn_9")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Core-Resource-Id", "9")
		req.Header.Set("X-Core-Bearer-Token", "core-tok")
		rec := httptest.NewRecorder()
		srv.uploadCredential(rec, req, p)
		return rec
	}

	// 1. Server instance 1 commits op-restart-1.
	payload := []byte(`{"api_key":"restart-proof-key","expected_version":0,"operation_id":"op-restart-1"}`)
	rec := post(makeSrv(), payload)
	if rec.Code != http.StatusCreated || broker.writeCalls != 1 {
		t.Fatalf("initial write: code=%d writes=%d", rec.Code, broker.writeCalls)
	}

	// 2. Simulate Backend restart by mutating process-ephemeral credHMACKey and constructing a new Server.
	credHMACKey[0] ^= 0xff
	rec = post(makeSrv(), payload)
	if rec.Code != http.StatusOK || broker.writeCalls != 1 {
		t.Fatalf("replay after restart must return 200 without re-writing OpenBao: code=%d writes=%d body=%s", rec.Code, broker.writeCalls, rec.Body.String())
	}

	// 3. CompleteOperation persistence failure returns confirmed version with receipt_persisted=false
	// and marks operation ambiguous so replay blocks with 409 (never duplicate write).
	opStore.failComplete = true
	payload2 := []byte(`{"api_key":"persist-fail-key","expected_version":1,"replace_bundle":true,"operation_id":"op-persist-fail"}`)
	rec = post(makeSrv(), payload2)
	if rec.Code != http.StatusCreated || broker.writeCalls != 2 {
		t.Fatalf("write with CompleteOperation failure: code=%d writes=%d body=%s", rec.Code, broker.writeCalls, rec.Body.String())
	}
	var bodyMap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &bodyMap); err != nil || bodyMap["receipt_persisted"] != false {
		t.Fatalf("expected receipt_persisted=false in response, got %s", rec.Body.String())
	}
	opStore.failComplete = false
	rec = post(makeSrv(), payload2)
	if rec.Code != http.StatusConflict || broker.writeCalls != 2 {
		t.Fatalf("replay after CompleteOperation failure must block 409 without duplicate write: code=%d writes=%d", rec.Code, broker.writeCalls)
	}

	// 4. FailOperation persistence failure on ErrSecretDenied returns 502 credential_write_ambiguous.
	opStore.failFail = true
	broker.nextErr = federation.ErrSecretDenied
	rec = post(makeSrv(), []byte(`{"api_key":"denied-persist-fail","expected_version":2,"replace_bundle":true,"operation_id":"op-fail-persist"}`))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("FailOperation persistence failure must return 502 ambiguous, got %d (%s)", rec.Code, rec.Body.String())
	}
}
