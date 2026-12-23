package coreclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

func setupCoreTLS(t *testing.T) (string, tls.Certificate) {
	t.Helper()
	dir := t.TempDir()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "core-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(caFile, caPEM, 0o600)

	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{"localhost"},
	}
	srvDER, _ := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	keyDER, _ := x509.MarshalECPrivateKey(srvKey)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, _ := tls.X509KeyPair(certPEM, keyPEM)
	return caFile, pair
}

func TestCoreClientRedemptionAndStatusMapping(t *testing.T) {
	caFile, srvCert := setupCoreTLS(t)
	var mode atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case federation.CoreCapabilitiesPath:
			_ = json.NewEncoder(w).Encode(federation.CoreCapabilities{
				Version: "1", AuthenticationConfigured: true, ResourceRegistry: true,
				RegistrySnapshots: true, ServiceDelegation: true, Ingestion: true,
			})
			return
		case federation.CoreReadinessPath:
			if mode.Load() == 5 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		case federation.ExecutionSnapshotPath:
			if r.Method != http.MethodPost || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			switch mode.Load() {
			case 0: // 200 OK exact OpenAPI v1.1.0 schema
				_, _ = w.Write([]byte(`{
					"schema_version": 1,
					"strategy_resource_id": 4,
					"strategy_revision_id": 40,
					"job_id": "job-100",
					"snapshot_id": "sha256:` + strings.Repeat("b", 64) + `",
					"precedence": ["connection","model","profile","binding"],
					"effective_bindings": [
						{"model_revision_id": 20, "role": "vision", "priority": 0, "required": true, "effective_parameters": {"temperature": 0.2}}
					],
					"revisions": [
						{"id": 10, "resource_id": 1, "kind": "connection", "settings": {"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:prov_key_1"}, "dependency_id": null, "bindings": []},
						{"id": 20, "resource_id": 2, "kind": "model", "settings": {"model_code":"qwen4"}, "dependency_id": 10, "bindings": []},
						{"id": 30, "resource_id": 3, "kind": "profile", "settings": {}, "dependency_id": null, "bindings": [{"model_revision_id": 20, "role": "vision", "priority": 0}]},
						{"id": 40, "resource_id": 4, "kind": "strategy", "settings": {"semantics_version":1,"timeout_seconds":60}, "dependency_id": 30, "bindings": []}
					]
				}`))
			case 1: // 409 execution_grant_consumed
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":{"code":"execution_grant_consumed"}}`))
			case 2: // 404 revision changed or ACL denied
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":"not_found"}}`))
			case 3: // 401 unauthorized
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"code":"unauthorized"}}`))
			case 4: // 503 unavailable
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"code":"service_unavailable"}}`))
			case 6: // timeout/uncertain
				time.Sleep(150 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
			case 7: // invalid snapshot containing raw secret key
				_, _ = w.Write([]byte(`{
					"schema_version": 1,
					"strategy_resource_id": 4,
					"strategy_revision_id": 40,
					"job_id": "job-100",
					"snapshot_id": "sha256:` + strings.Repeat("b", 64) + `",
					"precedence": ["connection"],
					"effective_bindings": [],
					"revisions": [
						{"id": 10, "resource_id": 1, "kind": "connection", "settings": {"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:prov_key_1","api_key":"leaked"}, "dependency_id": null, "bindings": []},
						{"id": 40, "resource_id": 4, "kind": "strategy", "settings": {"semantics_version":1,"timeout_seconds":60}, "dependency_id": null, "bindings": []}
					]
				}`))
			}
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{srvCert}}
	srv.StartTLS()
	defer srv.Close()

	cli, err := New(Config{
		BaseURL: srv.URL,
		Transport: peertls.Config{
			CAFile:                caFile,
			ResponseHeaderTimeout: 50 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	caps, err := cli.Capabilities(context.Background())
	if err != nil || !caps.ServiceDelegation || !caps.RegistrySnapshots {
		t.Fatalf("Capabilities: %+v %v", caps, err)
	}
	if err := cli.Readiness(context.Background()); err != nil {
		t.Fatalf("Readiness: %v", err)
	}

	grant := secrets.New("signed-execution-grant")
	snap, err := cli.RedeemExecutionSnapshot(context.Background(), grant)
	if err != nil || snap.JobID != "job-100" || snap.StrategyRevisionID != 40 {
		t.Fatalf("200 redeem failed: %+v %v", snap, err)
	}

	mode.Store(1)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrGrantConsumed) {
		t.Fatalf("409 expected ErrGrantConsumed, got %v", err)
	}

	mode.Store(2)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrRevisionOrResourceNotFound) {
		t.Fatalf("404 expected ErrRevisionOrResourceNotFound, got %v", err)
	}

	mode.Store(3)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrUnauthorized) {
		t.Fatalf("401 expected ErrUnauthorized, got %v", err)
	}

	mode.Store(4)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrCoreUnavailable) {
		t.Fatalf("503 expected ErrCoreUnavailable, got %v", err)
	}

	mode.Store(5)
	if err := cli.Readiness(context.Background()); !errors.Is(err, federation.ErrCoreUnavailable) {
		t.Fatalf("503 readiness expected ErrCoreUnavailable, got %v", err)
	}

	mode.Store(6)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrRedemptionUncertain) {
		t.Fatalf("timeout expected ErrRedemptionUncertain, got %v", err)
	}

	mode.Store(7)
	if _, err := cli.RedeemExecutionSnapshot(context.Background(), grant); !errors.Is(err, federation.ErrInvalidSnapshot) {
		t.Fatalf("embedded secret key should fail validation, got %v", err)
	}

	if (UnsupportedMediaPublicationAdapter{}).ContractSupported() {
		t.Fatal("unsupported media adapter claimed support")
	}
}
