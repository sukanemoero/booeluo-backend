package execution_test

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
	"fmt"
	"io"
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
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type fixtureMesh struct {
	caFile      string
	certFile    string
	keyFile     string
	spiffeID    string
	realmKey    *rsa.PrivateKey
	kcServer    *httptest.Server
	coreServer  *httptest.Server
	baoServer   *httptest.Server
	proxyServer *httptest.Server
	proxyHits   atomic.Int64
	proxyMu     sync.Mutex
	proxyConns  []net.Conn
	coreDown    atomic.Bool
	baoDown     atomic.Bool
	usedJTIs    sync.Map
	jtiSeq      atomic.Int64
}

func startFixtureMesh(t testing.TB) *fixtureMesh {
	t.Helper()
	dir := t.TempDir()
	spiffeID := "spiffe://security.example.internal/workload/backend"

	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mesh-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(caFile, caPEM, 0o600)
	clientCA := x509.NewCertPool()
	clientCA.AppendCertsFromPEM(caPEM)

	issue := func(cn string, serial int64, isClient bool) ([]byte, []byte, tls.Certificate) {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		}
		if isClient {
			u, _ := url.Parse(spiffeID)
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
			tmpl.URIs = []*url.URL{u}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			tmpl.DNSNames = []string{"localhost"}
		}
		der, _ := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kDER, _ := x509.MarshalECPrivateKey(k)
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDER})
		pair, _ := tls.X509KeyPair(cPEM, kPEM)
		return cPEM, kPEM, pair
	}

	_, _, srvCert := issue("localhost", 2, false)
	cliCertPEM, cliKeyPEM, _ := issue("core-backend-execution", 3, true)
	certFile := filepath.Join(dir, "workload.crt")
	keyFile := filepath.Join(dir, "workload.key")
	_ = os.WriteFile(certFile, cliCertPEM, 0o600)
	_ = os.WriteFile(keyFile, cliKeyPEM, 0o600)

	realmKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	fm := &fixtureMesh{
		caFile: caFile, certFile: certFile, keyFile: keyFile, spiffeID: spiffeID, realmKey: realmKey,
	}

	sign := func(claims map[string]any) string {
		hb, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": "k1"})
		pb, _ := json.Marshal(claims)
		in := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
		h := sha256.Sum256([]byte(in))
		sig, _ := rsa.SignPKCS1v15(rand.Reader, realmKey, crypto.SHA256, h[:])
		return in + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	eBuf := big.NewInt(int64(realmKey.PublicKey.E)).Bytes()
	jwksJSON, _ := json.Marshal(map[string]any{
		"keys": []map[string]any{{
			"kty": "RSA", "use": "sig", "alg": "RS256", "kid": "k1",
			"n": base64.RawURLEncoding.EncodeToString(realmKey.PublicKey.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(eBuf),
		}},
	})

	// 1. Keycloak fixture (JWKS + execution-delegation SPI)
	fm.kcServer = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/jwks" {
			_, _ = w.Write(jwksJSON)
			return
		}
		_ = r.ParseForm()
		jti := fmt.Sprintf("jti-%d", fm.jtiSeq.Add(1))
		now := time.Now().UTC()
		var rid, revID int64
		_, _ = fmt.Sscanf(r.Form.Get("core_resource_id"), "%d", &rid)
		_, _ = fmt.Sscanf(r.Form.Get("core_revision_id"), "%d", &revID)
		tok := sign(map[string]any{
			"iss":              fm.kcServer.URL + "/realms/booeluo",
			"sub":              "human-user-1",
			"aud":              "core-execution",
			"client_id":        "core-backend-execution",
			"scope":            "core.registry.execute",
			"jti":              jti,
			"acr":              "aal2",
			"act":              map[string]any{"sub": spiffeID},
			"core_resource_id": rid,
			"core_revision_id": revID,
			"core_job_id":      r.Form.Get("core_job_id"),
			"iat":              now.Unix(),
			"exp":              now.Add(60 * time.Second).Unix(),
		})
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "token_type": "Bearer", "expires_in": 60})
	}))
	fm.kcServer.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{srvCert},
		ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: clientCA,
	}
	fm.kcServer.StartTLS()
	t.Cleanup(fm.kcServer.Close)

	// 2. Core fixture (atomic single-use POST /core/v1/execution-snapshot)
	fm.coreServer = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fm.coreDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == federation.CoreReadinessPath {
			w.WriteHeader(http.StatusOK)
			return
		}
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		parts := strings.Split(tok, ".")
		if len(parts) != 3 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		pb, _ := base64.RawURLEncoding.DecodeString(parts[1])
		var claims struct {
			JTI            string `json:"jti"`
			CoreResourceID int64  `json:"core_resource_id"`
			CoreRevisionID int64  `json:"core_revision_id"`
			CoreJobID      string `json:"core_job_id"`
		}
		_ = json.Unmarshal(pb, &claims)
		if _, loaded := fm.usedJTIs.LoadOrStore(claims.JTI, true); loaded {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"code":"execution_grant_consumed"}}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{
			"schema_version":1,"strategy_resource_id":%d,"strategy_revision_id":%d,"job_id":%q,
			"snapshot_id":"sha256:%s","precedence":["connection","model","profile","binding"],
			"effective_bindings":[{"model_revision_id":20,"role":"vision","priority":0,"effective_parameters":{}}],
			"revisions":[
				{"id":10,"resource_id":1,"kind":"connection","settings":{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:vision_prod"},"dependency_id":null,"bindings":[]},
				{"id":20,"resource_id":2,"kind":"model","settings":{"model_code":"qwen4"},"dependency_id":10,"bindings":[]},
				{"id":30,"resource_id":3,"kind":"profile","settings":{},"dependency_id":null,"bindings":[{"model_revision_id":20,"role":"vision","priority":0}]},
				{"id":%d,"resource_id":%d,"kind":"strategy","settings":{"semantics_version":1,"timeout_seconds":60},"dependency_id":30,"bindings":[]}
			]}`, claims.CoreResourceID, claims.CoreRevisionID, claims.CoreJobID, strings.Repeat("f", 64), claims.CoreRevisionID, claims.CoreResourceID)
	}))
	fm.coreServer.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{srvCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCA}
	fm.coreServer.StartTLS()
	t.Cleanup(fm.coreServer.Close)

	// 3. OpenBao fixture (mTLS cert login + KV v2 version 2)
	fm.baoServer = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fm.baoDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/v1/auth/cert/login" {
			_ = json.NewEncoder(w).Encode(map[string]any{"auth": map[string]any{"client_token": "vt-1", "lease_duration": 300}})
			return
		}
		if r.URL.Path == "/v1/secret/data/providers/vision_prod" && r.URL.Query().Get("version") == "2" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data":     map[string]any{"api_key": "sk-openbao-ephemeral-secret"},
					"metadata": map[string]any{"version": 2, "destroyed": false, "deletion_time": ""},
				},
			})
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	fm.baoServer.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{srvCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCA}
	fm.baoServer.StartTLS()
	t.Cleanup(fm.baoServer.Close)

	// 4. Explicit loopback CONNECT proxy fixture
	fm.proxyServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect only", http.StatusMethodNotAllowed)
			return
		}
		fm.proxyHits.Add(1)
		up, err := net.DialTimeout("tcp", r.Host, 2*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj := w.(http.Hijacker)
		conn, _, err := hj.Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		fm.proxyMu.Lock()
		fm.proxyConns = append(fm.proxyConns, conn, up)
		fm.proxyMu.Unlock()
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		go func() { defer up.Close(); defer conn.Close(); _, _ = io.Copy(up, conn) }()
		go func() { defer up.Close(); defer conn.Close(); _, _ = io.Copy(conn, up) }()
	}))
	t.Cleanup(func() {
		fm.killProxy()
	})

	return fm
}

func (fm *fixtureMesh) killProxy() {
	fm.proxyServer.Close()
	fm.proxyMu.Lock()
	for _, c := range fm.proxyConns {
		_ = c.Close()
	}
	fm.proxyConns = nil
	fm.proxyMu.Unlock()
}

type memStore struct {
	mu    sync.Mutex
	snaps map[string]federation.StoredSnapshot
	att   []federation.RedemptionAttempt
	seq   int64
}

func (m *memStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return s, nil
}
func (m *memStore) RecordAttemptStart(_ context.Context, a federation.RedemptionAttempt) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	a.ID = m.seq
	m.att = append(m.att, a)
	return a.ID, nil
}
func (m *memStore) CommitSnapshot(_ context.Context, _ int64, s federation.StoredSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.snaps[s.JobID]; ok {
		return federation.ErrSnapshotAlreadyExists
	}
	m.snaps[s.JobID] = s
	return nil
}
func (m *memStore) RecordAttemptOutcome(_ context.Context, _ int64, _ federation.RedemptionAttemptState, _ int, _, _ string) error {
	return nil
}
func (m *memStore) ListAttemptsByJob(_ context.Context, jobID string) ([]federation.RedemptionAttempt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []federation.RedemptionAttempt
	for _, a := range m.att {
		if a.JobID == jobID {
			out = append(out, a)
		}
	}
	return out, nil
}

func buildWiredCoordinator(t testing.TB, fm *fixtureMesh, mode federation.TransportMode) (*execution.Coordinator, *memStore) {
	t.Helper()
	tcfg := peertls.Config{
		Mode:              mode,
		CAFile:            fm.caFile,
		CertFile:          fm.certFile,
		KeyFile:           fm.keyFile,
		RequiredSPIFFESAN: fm.spiffeID,
	}
	if mode == federation.TransportModeExplicitProxy {
		tcfg.ProxyURL = fm.proxyServer.URL
	}
	del, err := securityclient.NewDelegationClient(securityclient.DelegationConfig{
		Issuer:    fm.kcServer.URL + "/realms/booeluo",
		TokenURL:  fm.kcServer.URL + "/token",
		JWKSURL:   fm.kcServer.URL + "/jwks",
		Transport: tcfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	core, err := coreclient.New(coreclient.Config{BaseURL: fm.coreServer.URL, Transport: tcfg})
	if err != nil {
		t.Fatal(err)
	}
	bao, err := securityclient.NewOpenBaoClient(securityclient.OpenBaoConfig{
		Address:        fm.baoServer.URL,
		CertRole:       "backend-provider-reader",
		KVMount:        "secret",
		KVPrefix:       "providers",
		PinnedVersions: map[string]int{"security:vision_prod": 2},
		Transport:      tcfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{snaps: make(map[string]federation.StoredSnapshot)}
	coord, err := execution.NewCoordinator(del, core, store, bao, execution.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return coord, store
}

func TestEndToEndNativeTLSAndExplicitProxyIsolation(t *testing.T) {
	fm := startFixtureMesh(t)

	// 1. Native mTLS end-to-end: delegate -> redeem -> persist -> resolve OpenBao secret.
	nativeCoord, _ := buildWiredCoordinator(t, fm, federation.TransportModeNativeTLS)
	snap, err := nativeCoord.AcquireSnapshot(context.Background(), execution.AcquireRequest{
		JobID: "e2e-native-1", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-aal2-token"),
	})
	if err != nil {
		t.Fatalf("native E2E AcquireSnapshot: %v", err)
	}
	creds, err := nativeCoord.ResolveCredentials(context.Background(), snap, nil)
	if err != nil || creds["security:vision_prod"].Value.Reveal() != "sk-openbao-ephemeral-secret" {
		t.Fatalf("native E2E ResolveCredentials: %v", err)
	}
	if strings.Contains(string(snap.RawJSON), "sk-openbao-ephemeral-secret") {
		t.Fatal("provider secret leaked into stored snapshot JSON")
	}
	if fm.proxyHits.Load() != 0 {
		t.Fatalf("native TLS mode unexpectedly touched explicit proxy (%d hits)", fm.proxyHits.Load())
	}

	// 2. Explicit proxy mode end-to-end: all peer calls go strictly via proxy.
	proxyCoord, _ := buildWiredCoordinator(t, fm, federation.TransportModeExplicitProxy)
	snap2, err := proxyCoord.AcquireSnapshot(context.Background(), execution.AcquireRequest{
		JobID: "e2e-proxy-1", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-aal2-token"),
	})
	if err != nil {
		t.Fatalf("explicit_proxy E2E AcquireSnapshot: %v", err)
	}
	if _, err := proxyCoord.ResolveCredentials(context.Background(), snap2, nil); err != nil {
		t.Fatalf("explicit_proxy E2E ResolveCredentials: %v", err)
	}
	if fm.proxyHits.Load() == 0 {
		t.Fatal("explicit_proxy mode made zero requests through proxy")
	}

	// 3. Explicit proxy crash/outage (listener + active tunnels terminated)
	// MUST fail closed with NO automatic direct bypass!
	fm.killProxy()
	if _, err := proxyCoord.AcquireSnapshot(context.Background(), execution.AcquireRequest{
		JobID: "e2e-proxy-fail-closed", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-aal2-token"),
	}); err == nil {
		t.Fatal("explicit_proxy outage bypassed directly to healthy peers")
	}
}

func TestBoundedConcurrencyAndContextCancellation(t *testing.T) {
	fm := startFixtureMesh(t)
	coord, _ := buildWiredCoordinator(t, fm, federation.TransportModeNativeTLS)

	const (
		totalJobs  = 48
		maxWorkers = 8
	)
	sem := make(chan struct{}, maxWorkers)
	var active, peak atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, totalJobs)

	for i := 0; i < totalJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			defer func() {
				active.Add(-1)
				<-sem
			}()
			ctx := context.Background()
			if idx%12 == 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			_, err := coord.AcquireSnapshot(ctx, execution.AcquireRequest{
				JobID:          fmt.Sprintf("conc-job-%d", idx),
				CoreResourceID: 4,
				CoreRevisionID: 40,
				SubjectToken:   secrets.New("human-token"),
			})
			if idx%12 == 0 {
				if !errors.Is(err, context.Canceled) {
					errs <- fmt.Errorf("job %d expected context.Canceled, got %v", idx, err)
				}
				return
			}
			if err != nil {
				errs <- fmt.Errorf("job %d failed: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if peak.Load() > maxWorkers {
		t.Fatalf("concurrency exceeded bound: peak=%d max=%d", peak.Load(), maxWorkers)
	}
}

func BenchmarkAcquireSnapshotCachedLocal(b *testing.B) {
	fm := startFixtureMesh(b)
	coord, _ := buildWiredCoordinator(b, fm, federation.TransportModeNativeTLS)
	if _, err := coord.AcquireSnapshot(context.Background(), execution.AcquireRequest{
		JobID: "bench-cached", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-tok"),
	}); err != nil {
		b.Fatal(err)
	}
	req := execution.AcquireRequest{JobID: "bench-cached", CoreResourceID: 4, CoreRevisionID: 40}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coord.AcquireSnapshot(context.Background(), req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBoundedConcurrentRedemption(b *testing.B) {
	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			fm := startFixtureMesh(b)
			coord, _ := buildWiredCoordinator(b, fm, federation.TransportModeNativeTLS)
			var seq atomic.Int64
			b.SetParallelism(workers)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					n := seq.Add(1)
					_, err := coord.AcquireSnapshot(context.Background(), execution.AcquireRequest{
						JobID:          fmt.Sprintf("bench-job-%d-%d", workers, n),
						CoreResourceID: 4,
						CoreRevisionID: 40,
						SubjectToken:   secrets.New("human-tok"),
					})
					if err != nil {
						b.Error(err)
					}
				}
			})
		})
	}
}
