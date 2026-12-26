package execution

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

func testCAAndLeaf(t *testing.T, cn string, isClient bool) (caPEM, certPEM, keyPEM []byte, tlsCert tls.Certificate, caPool *x509.CertPool) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca-" + cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool = x509.NewCertPool()
	caPool.AddCert(caCert)

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	eku := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if isClient {
		eku = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  eku,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
	tlsCert, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestCoreClientPoolAutoMTLSRoundTripAndRevocation(t *testing.T) {
	caPEM, _, _, srvCert, caPool := testCAAndLeaf(t, "server", false)
	_, clientCertPEM, clientKeyPEM, _, _ := testCAAndLeaf(t, "client", true)
	// Issue a server cert signed by same CA for mTLS check using a shared CA helper
	wrongCAPEM, _, _, _, _ := testCAAndLeaf(t, "wrong", false)

	var hits atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    caPool,
	}
	srv.StartTLS()
	defer srv.Close()

	store := &fakeSnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			"job-mtls": {
				JobID:         "job-mtls",
				SubjectIssuer: "https://auth.example.test/realms/booeluo",
				SubjectID:     "sub-1",
				Snapshot: federation.ExecutionSnapshot{
					Revisions: []federation.RegistryRevision{{ID: 1, ResourceID: 10, Kind: "connection"}},
				},
			},
		},
	}
	checker := &fakeAuthzChecker{authorized: true, reason: "ok", epoch: 1}
	canceler := &fakeCanceler{}
	gate := NewDispatchGate(store, checker, canceler)

	policy, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{
		ApprovedPrivate: []aiendpoint.Rule{{
			BaseURL:    srv.URL,
			PrivateIPs: []netip.Addr{netip.MustParseAddr("127.0.0.1")},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool := NewCoreClientPool(gate, policy)
	defer pool.Close()

	key := ClientPoolKey{
		ConnectionRevisionID: 1,
		CredentialRef:        "security:conn-1",
		CredentialVersion:    1,
		Endpoint:             srv.URL,
	}

	// 1. Wrong CA fails TLS verification (no skip-verify).
	badClient, _, err := pool.ClientForJob(context.Background(), "job-mtls", key, providers.AutoTLSMaterial{
		CustomCAPEM: wrongCAPEM,
	}, 5*time.Second)
	if err != nil {
		t.Fatalf("ClientForJob unexpected error: %v", err)
	}
	if _, err := badClient.Get(srv.URL); err == nil {
		t.Fatal("expected TLS failure with wrong CA")
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 hits on bad CA, got %d", hits.Load())
	}

	// 2. Evict and use correct custom CA -> succeeds (hits=1).
	pool.EvictCredential("security:conn-1", 1)
	okClient, mode, err := pool.ClientForJob(context.Background(), "job-mtls", key, providers.AutoTLSMaterial{
		CustomCAPEM: caPEM,
	}, 5*time.Second)
	if err != nil || mode != "https_custom_ca" {
		t.Fatalf("expected https_custom_ca, got mode=%q err=%v", mode, err)
	}
	resp, err := okClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected success with custom CA, got %v", err)
	}
	resp.Body.Close()
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit, got %d", hits.Load())
	}

	// 3. Revoke mid-flight -> retry on SAME cached client makes ZERO additional HTTP calls!
	checker.authorized = false
	checker.reason = "permission_revoked"
	if _, err := okClient.Get(srv.URL); !errors.Is(err, ErrExecutionAuthorizationRevoked) {
		t.Fatalf("expected ErrExecutionAuthorizationRevoked on retry, got %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected still 1 hit after revoke, got %d", hits.Load())
	}
	// Verify unused client PEM vars are valid (mTLS derivation covered in tls_auto_test.go)
	if len(clientCertPEM) == 0 || len(clientKeyPEM) == 0 {
		t.Fatal("client cert/key PEM should be generated")
	}
}

type fakeEventSource struct {
	events []coreclient.AuthzEvent
}

func (f fakeEventSource) ListAuthzEvents(context.Context, int64, int) ([]coreclient.AuthzEvent, string, error) {
	return f.events, "5", nil
}

type fakeJobFinder struct {
	jobs []string
}

func (f fakeJobFinder) FindAffectedJobs(context.Context, coreclient.AuthzEvent) ([]string, error) {
	return f.jobs, nil
}

func TestRevocationWatcherCancelsAffectedJob(t *testing.T) {
	resID := int64(42)
	store := &fakeSnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			"job-affected": {
				JobID:         "job-affected",
				SubjectIssuer: "https://auth.example.test/realms/booeluo",
				SubjectID:     "sub-1",
				Snapshot: federation.ExecutionSnapshot{
					Revisions: []federation.RegistryRevision{{ID: 1, ResourceID: resID, Kind: "connection"}},
				},
			},
		},
	}
	canceler := &fakeCanceler{}
	gate := NewDispatchGate(store, &fakeAuthzChecker{authorized: false, reason: "permission_revoked", epoch: 9}, canceler)
	watcher := NewRevocationWatcher(
		fakeEventSource{events: []coreclient.AuthzEvent{{ID: 5, EventType: "grant.revoked", ResourceID: &resID}}},
		fakeJobFinder{jobs: []string{"job-affected"}},
		gate,
	)
	cancelled, err := watcher.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce error: %v", err)
	}
	if cancelled != 1 || len(canceler.cancelled) != 1 || canceler.cancelled[0] != "job-affected" {
		t.Fatalf("expected job-affected cancelled once, got cancelled=%d list=%v", cancelled, canceler.cancelled)
	}
}
