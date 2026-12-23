package peertls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

type testPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPEM  []byte
}

func newTestCA(t *testing.T, cn string) *testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testPKI{
		caCert: cert,
		caKey:  key,
		caPEM:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (p *testPKI) issue(t *testing.T, cn string, serial int64, isClient bool, spiffe string, notAfter time.Time) ([]byte, []byte, tls.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if isClient {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		if spiffe != "" {
			u, err := url.Parse(spiffe)
			if err != nil {
				t.Fatal(err)
			}
			tmpl.URIs = []*url.URL{u}
		}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		tmpl.DNSNames = []string{"localhost"}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return certPEM, keyPEM, pair
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	// Bump mtime explicitly to guarantee stat change within fast tests.
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func TestNativeMTLSAndLiveRotation(t *testing.T) {
	dir := t.TempDir()
	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	spiffeID := "spiffe://security.example.internal/workload/backend"

	_, _, srvCert1 := ca1.issue(t, "server-1", 10, false, "", time.Now().Add(time.Hour))
	_, _, srvCert2 := ca2.issue(t, "server-2", 11, false, "", time.Now().Add(time.Hour))
	cliCert1, cliKey1, _ := ca1.issue(t, "client-1", 20, true, spiffeID, time.Now().Add(time.Hour))
	cliCert2, cliKey2, _ := ca1.issue(t, "client-2", 21, true, spiffeID, time.Now().Add(time.Hour))

	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "client.pem")
	keyFile := filepath.Join(dir, "client.key")
	writeFile(t, caFile, ca1.caPEM)
	writeFile(t, certFile, cliCert1)
	writeFile(t, keyFile, cliKey1)

	var activeServer atomic.Pointer[tls.Certificate]
	activeServer.Store(&srvCert1)
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(ca1.caPEM)

	var lastSerial atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		lastSerial.Store(r.TLS.PeerCertificates[0].SerialNumber.Int64())
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientCAs,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return activeServer.Load(), nil
		},
	}
	srv.StartTLS()
	defer srv.Close()

	client, reloader, err := NewHTTPClient(srv.URL, Config{
		Mode:              federation.TransportModeNativeTLS,
		CAFile:            caFile,
		CertFile:          certFile,
		KeyFile:           keyFile,
		ServerName:        "localhost",
		RequiredSPIFFESAN: spiffeID,
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	id, err := reloader.ClientIdentity()
	if err != nil || id != spiffeID {
		t.Fatalf("ClientIdentity = %q, %v", id, err)
	}

	// 1. Initial handshake succeeds with client serial 20.
	resp, err := client.Get(srv.URL)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("initial GET: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	if lastSerial.Load() != 20 {
		t.Fatalf("expected client serial 20, got %d", lastSerial.Load())
	}

	// 2. Rotate client leaf cert on disk; fresh handshake uses serial 21.
	writeFile(t, certFile, cliCert2)
	writeFile(t, keyFile, cliKey2)
	client.CloseIdleConnections()
	resp, err = client.Get(srv.URL)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("rotated client GET: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	if lastSerial.Load() != 21 {
		t.Fatalf("expected rotated client serial 21, got %d", lastSerial.Load())
	}

	// 3. Switch server to CA2 before CA2 is trusted -> MUST fail closed.
	activeServer.Store(&srvCert2)
	client.CloseIdleConnections()
	if _, err := client.Get(srv.URL); err == nil {
		t.Fatal("accepted untrusted CA2 server certificate")
	}

	// 4. CA rotation overlap (CA1 + CA2) -> fresh handshake succeeds.
	overlap := append(append([]byte{}, ca1.caPEM...), ca2.caPEM...)
	writeFile(t, caFile, overlap)
	client.CloseIdleConnections()
	resp, err = client.Get(srv.URL)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("CA overlap GET failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// 5. Retire CA1 (trust only CA2) and switch server back to CA1 -> MUST fail closed.
	writeFile(t, caFile, ca2.caPEM)
	activeServer.Store(&srvCert1)
	client.CloseIdleConnections()
	if _, err := client.Get(srv.URL); err == nil {
		t.Fatal("accepted retired CA1 server certificate")
	}
}

func TestNegativeValidationAndExplicitProxyNoBypass(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeFile(t, caFile, ca.caPEM)

	// Plaintext http target rejected unconditionally.
	if _, _, err := NewHTTPClient("http://127.0.0.1:8443", Config{CAFile: caFile}); err == nil {
		t.Fatal("accepted plaintext http target")
	}

	// Wrong SPIFFE SAN rejected.
	badCert, badKey, _ := ca.issue(t, "bad", 30, true, "spiffe://security.example.internal/workload/other", time.Now().Add(time.Hour))
	cf, kf := filepath.Join(dir, "bad.pem"), filepath.Join(dir, "bad.key")
	writeFile(t, cf, badCert)
	writeFile(t, kf, badKey)
	if _, _, err := NewHTTPClient("https://127.0.0.1:8443", Config{
		CAFile:            caFile,
		CertFile:          cf,
		KeyFile:           kf,
		RequiredSPIFFESAN: "spiffe://security.example.internal/workload/backend",
	}); err == nil {
		t.Fatal("accepted mismatched SPIFFE SAN")
	}

	// Explicit proxy mode: verify traffic goes through proxy AND never bypasses
	// directly when proxy is unreachable.
	_, _, srvCert := ca.issue(t, "server", 40, false, "", time.Now().Add(time.Hour))
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	target.TLS = &tls.Config{Certificates: []tls.Certificate{srvCert}}
	target.StartTLS()
	defer target.Close()

	var proxyHits atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect only", http.StatusMethodNotAllowed)
			return
		}
		proxyHits.Add(1)
		up, err := net.DialTimeout("tcp", r.Host, 2*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = up.Close()
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		go func() { defer up.Close(); defer conn.Close(); _, _ = io.Copy(up, conn) }()
		go func() { defer up.Close(); defer conn.Close(); _, _ = io.Copy(conn, up) }()
	}))

	client, _, err := NewHTTPClient(target.URL, Config{
		Mode:     federation.TransportModeExplicitProxy,
		ProxyURL: proxy.URL,
		CAFile:   caFile,
	})
	if err != nil {
		t.Fatalf("explicit proxy client: %v", err)
	}
	resp, err := client.Get(target.URL)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("proxied GET failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	if proxyHits.Load() != 1 {
		t.Fatalf("expected 1 CONNECT via explicit proxy, got %d", proxyHits.Load())
	}

	// Shut down explicit proxy while target is still healthy -> MUST fail closed
	// with NO automatic direct bypass!
	proxy.Close()
	client.CloseIdleConnections()
	if _, err := client.Get(target.URL); err == nil {
		t.Fatal("explicit proxy outage bypassed directly to target!")
	}
}

func TestExpiredAndWrongHostnameRejected(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeFile(t, caFile, ca.caPEM)

	// Expired server cert MUST be rejected.
	_, _, expiredSrvCert := ca.issue(t, "expired", 50, false, "", time.Now().Add(-time.Minute))
	expSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	expSrv.TLS = &tls.Config{Certificates: []tls.Certificate{expiredSrvCert}}
	expSrv.StartTLS()
	defer expSrv.Close()

	cli, _, err := NewHTTPClient(expSrv.URL, Config{CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Get(expSrv.URL); err == nil {
		t.Fatal("accepted expired server certificate")
	}

	// Valid cert with wrong expected ServerName MUST be rejected.
	_, _, goodSrvCert := ca.issue(t, "good", 51, false, "", time.Now().Add(time.Hour))
	goodSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	goodSrv.TLS = &tls.Config{Certificates: []tls.Certificate{goodSrvCert}}
	goodSrv.StartTLS()
	defer goodSrv.Close()

	badHostCli, _, err := NewHTTPClient(goodSrv.URL, Config{CAFile: caFile, ServerName: "wrong.example.internal"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badHostCli.Get(goodSrv.URL); err == nil {
		t.Fatal("accepted mismatched ServerName certificate")
	}
}
