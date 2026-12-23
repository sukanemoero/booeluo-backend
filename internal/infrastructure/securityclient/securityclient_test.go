package securityclient

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

type testFixturePKI struct {
	caFile   string
	certFile string
	keyFile  string
	srvCert  tls.Certificate
	clientCA *x509.CertPool
	spiffeID string
}

func makeTestPKI(t *testing.T, spiffeID string) testFixturePKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(caFile, caPEM, 0o600)

	// Server cert
	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, _ := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyDER, _ := x509.MarshalECPrivateKey(srvKey)
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})
	srvCert, _ := tls.X509KeyPair(srvCertPEM, srvKeyPEM)

	// Client cert with SPIFFE SAN
	cliKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	spiffeURL, _ := url.Parse(spiffeID)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "core-backend-execution"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{spiffeURL},
	}
	cliDER, _ := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	cliCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER})
	cliKeyDER, _ := x509.MarshalECPrivateKey(cliKey)
	cliKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: cliKeyDER})
	certFile := filepath.Join(dir, "client.pem")
	keyFile := filepath.Join(dir, "client.key")
	_ = os.WriteFile(certFile, cliCertPEM, 0o600)
	_ = os.WriteFile(keyFile, cliKeyPEM, 0o600)

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	return testFixturePKI{
		caFile:   caFile,
		certFile: certFile,
		keyFile:  keyFile,
		srvCert:  srvCert,
		clientCA: pool,
		spiffeID: spiffeID,
	}
}

func makeRSAJWK(kid string, key *rsa.PrivateKey) jwkEntry {
	eBuf := big.NewInt(int64(key.PublicKey.E)).Bytes()
	return jwkEntry{
		Kty: "RSA",
		Use: "sig",
		Alg: "RS256",
		Kid: kid,
		N:   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(eBuf),
	}
}

func signJWT(t *testing.T, key *rsa.PrivateKey, header, payload map[string]any) string {
	t.Helper()
	hb, _ := json.Marshal(header)
	pb, _ := json.Marshal(payload)
	input := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
	h := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
	if err != nil {
		t.Fatal(err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestOIDCVerifierSecurityAndKeyRotation(t *testing.T) {
	pki := makeTestPKI(t, "spiffe://security.example.internal/workload/backend")
	key1, _ := rsa.GenerateKey(rand.Reader, 2048)
	key2, _ := rsa.GenerateKey(rand.Reader, 2048)

	var mu sync.Mutex
	activeJWKs := []jwkEntry{makeRSAJWK("kid-1", key1)}
	var jwksHits atomic.Int64
	var down atomic.Bool

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwksHits.Add(1)
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		doc := jwksDocument{Keys: append([]jwkEntry(nil), activeJWKs...)}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(doc)
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pki.srvCert}}
	srv.StartTLS()
	defer srv.Close()

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	issuer := srv.URL + "/realms/booeluo"
	verifier, err := NewOIDCVerifier(OIDCConfig{
		Issuer:           issuer,
		JWKSURL:          srv.URL + "/jwks",
		ExpectedAudience: "backend-api",
		AllowedClients:   []string{"backend-bff"},
		RequiredScopes:   []string{"backend.jobs.write"},
		MaxTokenLifetime: 5 * time.Minute,
		JWKSCacheTTL:     60 * time.Second,
		RefreshBackoff:   5 * time.Second,
		Transport:        peertls.Config{CAFile: pki.caFile},
		Now:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewOIDCVerifier: %v", err)
	}

	makeClaims := func() map[string]any {
		return map[string]any{
			"iss":       issuer,
			"sub":       "user-uuid-123",
			"aud":       "backend-api",
			"client_id": "backend-bff",
			"jti":       "jti-1",
			"scope":     "backend.jobs.read backend.jobs.write",
			"acr":       "aal2",
			"iat":       now.Unix(),
			"exp":       now.Add(120 * time.Second).Unix(),
		}
	}

	// 1. Valid RFC 9068 token succeeds.
	tok := signJWT(t, key1, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kid-1"}, makeClaims())
	vt, err := verifier.VerifyAccessToken(context.Background(), tok)
	if err != nil || vt.Subject != "user-uuid-123" || vt.Audience != "backend-api" {
		t.Fatalf("valid token rejected: %+v %v", vt, err)
	}

	// 2. Core-only token (aud=core-api) MUST be rejected!
	coreClaims := makeClaims()
	coreClaims["aud"] = "core-api"
	coreTok := signJWT(t, key1, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kid-1"}, coreClaims)
	if _, err := verifier.VerifyAccessToken(context.Background(), coreTok); !errors.Is(err, federation.ErrWrongAudience) {
		t.Fatalf("core-only token accepted: %v", err)
	}

	// 3. Browser ID token (typ=JWT) MUST be rejected!
	idTok := signJWT(t, key1, map[string]any{"alg": "RS256", "typ": "JWT", "kid": "kid-1"}, makeClaims())
	if _, err := verifier.VerifyAccessToken(context.Background(), idTok); !errors.Is(err, federation.ErrInvalidToken) {
		t.Fatalf("typ=JWT accepted: %v", err)
	}

	// 4. Forbidden JOSE crit/jku header rejected!
	critTok := signJWT(t, key1, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kid-1", "jku": "https://evil.example/jwks"}, makeClaims())
	if _, err := verifier.VerifyAccessToken(context.Background(), critTok); !errors.Is(err, federation.ErrInvalidToken) {
		t.Fatalf("jku header accepted: %v", err)
	}

	// 5. Missing required scope rejected!
	lowScope := makeClaims()
	lowScope["scope"] = "backend.jobs.read"
	lowTok := signJWT(t, key1, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kid-1"}, lowScope)
	if _, err := verifier.VerifyAccessToken(context.Background(), lowTok); !errors.Is(err, federation.ErrInsufficientScope) {
		t.Fatalf("missing scope accepted: %v", err)
	}

	// 6. Security outage: cached key still verifies within TTL, unknown kid fails closed!
	down.Store(true)
	if _, err := verifier.VerifyAccessToken(context.Background(), tok); err != nil {
		t.Fatalf("cached key failed during outage: %v", err)
	}
	now = now.Add(6 * time.Second)
	tok2 := signJWT(t, key2, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kid-2"}, makeClaims())
	if _, err := verifier.VerifyAccessToken(context.Background(), tok2); !errors.Is(err, federation.ErrSecurityUnavailable) {
		t.Fatalf("unknown kid during outage should fail closed, got: %v", err)
	}

	// 7. Security recovers with rotated kid-2 -> bounded refresh picks up kid-2!
	down.Store(false)
	mu.Lock()
	activeJWKs = []jwkEntry{makeRSAJWK("kid-1", key1), makeRSAJWK("kid-2", key2)}
	mu.Unlock()
	now = now.Add(6 * time.Second)
	if _, err := verifier.VerifyAccessToken(context.Background(), tok2); err != nil {
		t.Fatalf("rotated kid-2 failed after recovery: %v", err)
	}
}

func TestDelegationClientContractAndValidation(t *testing.T) {
	spiffeID := "spiffe://security.example.internal/workload/backend"
	pki := makeTestPKI(t, spiffeID)
	realmKey, _ := rsa.GenerateKey(rand.Reader, 2048)

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	var mode atomic.Int32 // 0=ok, 1=aal1_denied, 2=bad_revision_claim, 3=too_long_ttl

	var srvURL string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/jwks" {
			_ = json.NewEncoder(w).Encode(jwksDocument{Keys: []jwkEntry{makeRSAJWK("kc-1", realmKey)}})
			return
		}
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.PeerCertificates[0].URIs) != 1 || r.TLS.PeerCertificates[0].URIs[0].String() != spiffeID {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = r.ParseForm()
		if r.Form.Get("grant_type") != federation.GrantTypeExecutionDelegation ||
			r.Form.Get("client_id") != federation.DefaultExecutionClientID ||
			r.Form.Get("subject_token_type") != federation.SubjectTokenTypeAccessToken {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Reject unexpected parameters per SPI contract.
		for k := range r.Form {
			switch k {
			case "grant_type", "client_id", "subject_token", "subject_token_type", "core_resource_id", "core_revision_id", "core_job_id":
			default:
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}

		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(tokenEndpointError{Error: "insufficient_user_authentication"})
			return
		}
		revID := int64(42)
		ttl := 60 * time.Second
		if mode.Load() == 2 {
			revID = 999
		}
		if mode.Load() == 3 {
			ttl = 120 * time.Second
		}
		claims := map[string]any{
			"iss":              srvURL + "/realms/booeluo",
			"sub":              "human-sub-7",
			"aud":              "core-execution",
			"client_id":        "core-backend-execution",
			"scope":            "core.registry.execute",
			"jti":              "grant-jti-1",
			"acr":              "aal2",
			"act":              map[string]any{"sub": spiffeID},
			"core_resource_id": 7,
			"core_revision_id": revID,
			"core_job_id":      "job-abc-1",
			"iat":              now.Unix(),
			"exp":              now.Add(ttl).Unix(),
		}
		grantJWT := signJWT(t, realmKey, map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "kc-1"}, claims)
		_ = json.NewEncoder(w).Encode(tokenEndpointSuccess{AccessToken: grantJWT, TokenType: "Bearer", ExpiresIn: int64(ttl.Seconds()), Scope: "core.registry.execute"})
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.clientCA,
	}
	srv.StartTLS()
	defer srv.Close()
	srvURL = srv.URL

	dc, err := NewDelegationClient(DelegationConfig{
		Issuer:   srv.URL + "/realms/booeluo",
		TokenURL: srv.URL + "/protocol/openid-connect/token",
		JWKSURL:  srv.URL + "/jwks",
		Transport: peertls.Config{
			CAFile:            pki.caFile,
			CertFile:          pki.certFile,
			KeyFile:           pki.keyFile,
			RequiredSPIFFESAN: spiffeID,
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDelegationClient: %v", err)
	}

	req := federation.DelegationRequest{
		SubjectToken:   secrets.New("super-secret-human-subject-token"),
		CoreResourceID: 7,
		CoreRevisionID: 42,
		CoreJobID:      "job-abc-1",
	}
	grant, err := dc.RequestExecutionGrant(context.Background(), req)
	if err != nil {
		t.Fatalf("RequestExecutionGrant failed: %v", err)
	}
	if grant.JTI != "grant-jti-1" || grant.Subject != "human-sub-7" || grant.ActorSub != spiffeID {
		t.Fatalf("unexpected grant: %+v", grant)
	}

	// aal1 subject token denied with ErrInsufficientAssurance, never leaks subject token.
	mode.Store(1)
	_, err = dc.RequestExecutionGrant(context.Background(), req)
	if !errors.Is(err, federation.ErrInsufficientAssurance) {
		t.Fatalf("expected ErrInsufficientAssurance, got %v", err)
	}
	if strings.Contains(err.Error(), "super-secret-human-subject-token") {
		t.Fatal("subject token leaked in error message")
	}

	// Mismatched signed core_revision_id rejected locally before touching Core.
	mode.Store(2)
	if _, err := dc.RequestExecutionGrant(context.Background(), req); !errors.Is(err, federation.ErrInvalidToken) {
		t.Fatalf("mismatched revision grant accepted: %v", err)
	}

	// Grant exceeding 60s max lifetime rejected locally.
	mode.Store(3)
	if _, err := dc.RequestExecutionGrant(context.Background(), req); !errors.Is(err, federation.ErrInvalidToken) {
		t.Fatalf(">60s execution grant accepted: %v", err)
	}
}

func TestOpenBaoNativeCertAuthAndPinnedKVv2(t *testing.T) {
	spiffeID := "spiffe://security.example.internal/workload/backend"
	pki := makeTestPKI(t, spiffeID)

	var logins atomic.Int64
	var sealed atomic.Bool
	var activeToken atomic.Value
	activeToken.Store("vault-tok-1")

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/sys/health" {
			if sealed.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/v1/auth/cert/login" {
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["name"] != "backend-provider-reader" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			n := logins.Add(1)
			tok := "vault-tok-1"
			if n > 1 {
				tok = "vault-tok-2"
			}
			activeToken.Store(tok)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"auth": map[string]any{"client_token": tok, "lease_duration": 120, "renewable": true},
			})
			return
		}
		if sealed.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("X-Vault-Token") != activeToken.Load().(string) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/v1/secret/data/providers/openai_main":
			ver := r.URL.Query().Get("version")
			switch ver {
			case "2":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"data":     map[string]any{"api_key": "sk-live-secret-v2"},
						"metadata": map[string]any{"version": 2, "destroyed": false, "deletion_time": ""},
					},
				})
			case "1":
				// Soft-deleted version must fail closed!
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"data":     nil,
						"metadata": map[string]any{"version": 1, "destroyed": false, "deletion_time": "2026-12-22T00:00:00Z"},
					},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		case "/v1/secret/data/providers/denied_key":
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.clientCA,
	}
	srv.StartTLS()
	defer srv.Close()

	bao, err := NewOpenBaoClient(OpenBaoConfig{
		Address:     srv.URL,
		CertRole:    "backend-provider-reader",
		KVMount:     "secret",
		KVPrefix:    "providers",
		AllowedRefs: []string{"security:openai_main", "security:denied_key"},
		PinnedVersions: map[string]int{
			"security:openai_main": 2,
		},
		Transport: peertls.Config{
			CAFile:            pki.caFile,
			CertFile:          pki.certFile,
			KeyFile:           pki.keyFile,
			RequiredSPIFFESAN: spiffeID,
		},
	})
	if err != nil {
		t.Fatalf("NewOpenBaoClient: %v", err)
	}

	if err := bao.CheckReadiness(context.Background()); err != nil {
		t.Fatalf("CheckReadiness: %v", err)
	}

	// 1. Resolve pinned version via mapped default version 2.
	mat, err := bao.ResolvePinned(context.Background(), "security:openai_main", 0)
	if err != nil || mat.Version != 2 || mat.Value.Reveal() != "sk-live-secret-v2" {
		t.Fatalf("ResolvePinned v2: %+v %v", mat, err)
	}
	if strings.Contains(mat.Value.String(), "sk-live-secret-v2") {
		t.Fatal("secrets.Secret exposed raw value via String()")
	}

	// 2. Soft-deleted version 1 fails closed.
	if _, err := bao.ResolvePinned(context.Background(), "security:openai_main", 1); !errors.Is(err, federation.ErrSecretVersionMissing) {
		t.Fatalf("soft-deleted version accepted: %v", err)
	}

	// 3. Path denied by OpenBao policy fails closed with ErrSecretDenied.
	if _, err := bao.ResolvePinned(context.Background(), "security:denied_key", 1); !errors.Is(err, federation.ErrSecretDenied) {
		t.Fatalf("denied secret accepted: %v", err)
	}

	// 4. Unlisted ref blocked locally before touching OpenBao.
	if _, err := bao.ResolvePinned(context.Background(), "security:other_key", 1); !errors.Is(err, federation.ErrSecretDenied) {
		t.Fatalf("non-allowlisted ref accepted: %v", err)
	}

	// 5. Invalid/traversal ref rejected.
	if _, err := bao.ResolvePinned(context.Background(), "security:../root", 1); !errors.Is(err, federation.ErrInvalidCredentialRef) {
		t.Fatalf("traversal ref accepted: %v", err)
	}

	// 6. Token revocation triggers one re-login via cert auth and succeeds.
	activeToken.Store("revoked-token")
	mat, err = bao.ResolvePinned(context.Background(), "security:openai_main", 2)
	if err != nil || mat.Value.Reveal() != "sk-live-secret-v2" {
		t.Fatalf("re-auth after token expiry failed: %v", err)
	}

	// 7. Sealed OpenBao fails closed with ErrSecurityUnavailable.
	sealed.Store(true)
	if err := bao.CheckReadiness(context.Background()); !errors.Is(err, federation.ErrSecurityUnavailable) {
		t.Fatalf("sealed readiness passed: %v", err)
	}
	if _, err := bao.ResolvePinned(context.Background(), "security:openai_main", 2); !errors.Is(err, federation.ErrSecurityUnavailable) {
		t.Fatalf("sealed secret read succeeded: %v", err)
	}
}
