package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, cn string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca testCA) leaf(t *testing.T, usage x509.ExtKeyUsage, notAfter time.Time) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: notAfter, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb})
}

// require_client_cert is enforced by the handshake of the served listener:
// only a clientAuth certificate of the configured CA reaches a handler, over
// TLS 1.2 and 1.3, and the -healthcheck probe is no exception.
func TestServeRequiresClientCertificate(t *testing.T) {
	ca, rogue := newTestCA(t, "ca"), newTestCA(t, "rogue")
	valid := time.Now().Add(time.Hour)
	srvCert, srvKey := ca.leaf(t, x509.ExtKeyUsageServerAuth, valid)

	addr := freeAddr(t)
	cfg := validConfig(addr)
	cfg.API.TLS = config.APITLSConfig{RequireClientCert: true,
		Material: config.TLSMaterial{CA: ca.pem, Cert: srvCert, Key: config.NewSecret(string(srvKey))}}
	stop := startServe(t, cfg)

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.pem)
	client := func(version uint16, cert, key []byte) *http.Client {
		tc := &tls.Config{RootCAs: roots, MinVersion: version, MaxVersion: version}
		if cert != nil {
			pair, err := tls.X509KeyPair(cert, key)
			if err != nil {
				t.Fatal(err)
			}
			// Always present the certificate, also one the server's CA list
			// does not name.
			tc.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }
		}
		return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tc, DisableKeepAlives: true}}
	}
	goodCert, goodKey := ca.leaf(t, x509.ExtKeyUsageClientAuth, valid)
	url := "https://" + addr + "/health/live"
	waitGet(t, client(tls.VersionTLS13, goodCert, goodKey), url, "").Body.Close()

	rogueCert, rogueKey := rogue.leaf(t, x509.ExtKeyUsageClientAuth, valid)
	expiredCert, expiredKey := ca.leaf(t, x509.ExtKeyUsageClientAuth, time.Now().Add(-time.Minute))
	for name, tc := range map[string]struct {
		cert, key []byte
		ok        bool
	}{
		"valid":          {goodCert, goodKey, true},
		"none":           {nil, nil, false},
		"untrusted CA":   {rogueCert, rogueKey, false},
		"expired":        {expiredCert, expiredKey, false},
		"serverAuth EKU": {srvCert, srvKey, false},
	} {
		for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
			t.Run(fmt.Sprintf("%s/%s", name, tls.VersionName(version)), func(t *testing.T) {
				resp, err := client(version, tc.cert, tc.key).Get(url)
				if err == nil {
					resp.Body.Close()
				}
				if tc.ok && (err != nil || resp.StatusCode != http.StatusOK) {
					t.Fatalf("valid client certificate refused: %v", err)
				}
				if !tc.ok && err == nil {
					t.Fatalf("served status %d", resp.StatusCode)
				}
			})
		}
	}

	// The probe authenticates like any client. The database is unreachable
	// here, so an accepted handshake answers 503 rather than ready.
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	var out strings.Builder
	health.CheckMTLSCommand(&out, addr, write("ok.crt", goodCert), write("ok.key", goodKey), 5*time.Second)
	if !strings.Contains(out.String(), "returned 503") {
		t.Errorf("probe with client certificate = %q", out.String())
	}
	out.Reset()
	if rc := health.CheckMTLSCommand(&out, addr, write("bad.crt", rogueCert), write("bad.key", rogueKey), 5*time.Second); rc != 1 || !strings.Contains(out.String(), "tls:") {
		t.Errorf("probe with untrusted certificate = %d %q", rc, out.String())
	}
	out.Reset()
	if rc := health.CheckMTLSCommand(&out, addr, filepath.Join(dir, "missing"), filepath.Join(dir, "missing"), time.Second); rc != 1 || !strings.Contains(out.String(), "client certificate") {
		t.Errorf("probe with missing files = %d %q", rc, out.String())
	}
	if err := stop(); err != nil {
		t.Fatalf("serve = %v", err)
	}
}

// Settings that cannot be enforced refuse to start instead of falling back
// to plain HTTP or unauthenticated TLS.
func TestServeClientCertFailsClosed(t *testing.T) {
	ca := newTestCA(t, "ca")
	cert, key := ca.leaf(t, x509.ExtKeyUsageServerAuth, time.Now().Add(time.Hour))
	for name, m := range map[string]config.TLSMaterial{
		"no client CA":          {Cert: cert, Key: config.NewSecret(string(key))},
		"client CA not PEM":     {CA: []byte("junk"), Cert: cert, Key: config.NewSecret(string(key))},
		"no server certificate": {CA: ca.pem},
	} {
		cfg := validConfig("127.0.0.1:0")
		cfg.API.TLS = config.APITLSConfig{RequireClientCert: true, Material: m}
		if err := serve(t.Context(), cfg, quietLog()); err == nil || !strings.Contains(err.Error(), "TLS") {
			t.Errorf("%s: serve = %v", name, err)
		}
	}
}

// -healthcheck explains the missing client identity instead of reporting a
// bare handshake failure.
func TestHealthcheckNeedsClientCertificate(t *testing.T) {
	ca := newTestCA(t, "ca")
	cert, key := ca.leaf(t, x509.ExtKeyUsageServerAuth, time.Now().Add(time.Hour))
	dir := t.TempDir()
	for name, b := range map[string][]byte{"ca.crt": ca.pem, "s.crt": cert, "s.key": key, "pw": []byte("x"),
		"tok": []byte(strings.Repeat("t", 40))} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(extra string) (int, string) {
		cfg := filepath.Join(dir, "c.yaml")
		body := "postgres: {host: h, database: d, user: u, password_file: " + dir + "/pw}\n" +
			"api:\n  listen_address: 127.0.0.1:1\n  principals: [{name: a, role: admin, token_file: " + dir + "/tok}]\n" +
			"  tls: {cert_file: " + dir + "/s.crt, key_file: " + dir + "/s.key, client_ca_file: " + dir + "/ca.crt, require_client_cert: true" + extra + "}\n"
		if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		old := os.Stderr
		os.Stderr = w
		rc := run([]string{"-config", cfg, "-healthcheck"})
		os.Stderr = old
		w.Close()
		out, _ := io.ReadAll(r)
		return rc, string(out)
	}
	if rc, out := probe(""); rc != 1 || !strings.Contains(out, "api.tls.healthcheck_cert_file") {
		t.Errorf("no probe identity = %d %q", rc, out)
	}
	if rc, out := probe(", healthcheck_cert_file: /x"); rc != 1 || !strings.Contains(out, "must be set together") {
		t.Errorf("half a probe identity = %d %q", rc, out)
	}
}
