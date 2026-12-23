package postgres

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// testPKI is a generated, test-only CA with one leaf certificate.
type testPKI struct {
	caPEM, leafPEM, leafKeyPEM []byte
	leafDER, caDER             []byte
	ca                         *x509.Certificate
	caKey                      *ecdsa.PrivateKey
}

// leaf issues another leaf certificate for dnsName signed by the CA and
// returns its DER and PKCS#8 key PEM.
func (p testPKI) leaf(t *testing.T, dnsName string) (der, keyPEM []byte) {
	t.Helper()
	k := genKey(t)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: dnsName},
		DNSNames: []string{dnsName}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.ca, &k.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return der, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder})
}

func genKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// newTestPKI creates a CA and a leaf for dnsName signed by it.
func newTestPKI(t *testing.T, dnsName string) testPKI {
	t.Helper()
	caKey := genKey(t)
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	leafKey := genKey(t)
	leafTmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: dnsName},
		DNSNames: []string{dnsName}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	return testPKI{
		caPEM:      pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		leafPEM:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		leafKeyPEM: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}),
		leafDER:    leafDER, caDER: caDER, ca: ca, caKey: caKey,
	}
}

func baseTLSConfig() config.PostgresConfig {
	return config.PostgresConfig{Host: "db.example.test", Port: 5432, Database: "d", User: "u", Schema: "public",
		MaxConns: 2, Password: config.NewSecret("pw")}
}

// File-only material is handed to pgx as paths (libpq semantics).
func TestPoolConfigTLSFiles(t *testing.T) {
	off := baseTLSConfig()
	off.SSLMode = "disable"
	pc, err := PoolConfig(off, "")
	if err != nil {
		t.Fatal(err)
	}
	if pc.ConnConfig.TLSConfig != nil {
		t.Fatal("sslmode disable must not configure TLS")
	}

	pki := newTestPKI(t, "db.example.test")
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	caPath, certPath, keyPath := write("ca.pem", pki.caPEM), write("c.pem", pki.leafPEM), write("c.key", pki.leafKeyPEM)

	on := baseTLSConfig()
	on.SSLMode = "verify-full"
	on.TLS = config.TLSMaterial{CA: pki.caPEM, Cert: pki.leafPEM, Key: config.NewSecret(string(pki.leafKeyPEM)),
		CAFile: caPath, CertFile: certPath, KeyFile: keyPath}
	pc, err = PoolConfig(on, "")
	if err != nil {
		t.Fatalf("PoolConfig with TLS files: %v", err)
	}
	tc := pc.ConnConfig.TLSConfig
	if tc == nil || tc.InsecureSkipVerify || tc.ServerName != "db.example.test" || tc.RootCAs == nil {
		t.Fatalf("verify-full TLS config = %+v", tc)
	}
	// pgx reads the paths: a missing file fails.
	missing := on
	missing.TLS.CAFile = filepath.Join(dir, "does-not-exist.pem")
	if _, err := PoolConfig(missing, ""); err == nil {
		t.Fatal("missing CA file accepted")
	}
	missingKey := on
	missingKey.TLS.KeyFile = filepath.Join(dir, "does-not-exist.key")
	if _, err := PoolConfig(missingKey, ""); err == nil {
		t.Fatal("missing client key accepted")
	}
	if strings.Contains(pc.ConnString(), "pw") && strings.Contains(pc.ConnString(), "password") {
		t.Error("connection string contains the password")
	}
}

// Inline (or directory) material: the tls.Config is built by the adapter
// with libpq sslmode semantics.
func TestPoolConfigTLSInlinePerSSLMode(t *testing.T) {
	pki := newTestPKI(t, "db.example.test")
	other := newTestPKI(t, "db.example.test")

	withCA := config.TLSMaterial{CA: pki.caPEM, Cert: pki.leafPEM, Key: config.NewSecret(string(pki.leafKeyPEM))}
	noCA := config.TLSMaterial{Cert: pki.leafPEM, Key: config.NewSecret(string(pki.leafKeyPEM))}

	build := func(mode string, m config.TLSMaterial) *tls.Config {
		t.Helper()
		c := baseTLSConfig()
		c.SSLMode, c.TLS = mode, m
		pc, err := PoolConfig(c, "")
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		return pc.ConnConfig.TLSConfig
	}

	// verify-full: standard verification incl. host name.
	tc := build("verify-full", withCA)
	if tc == nil || tc.InsecureSkipVerify || tc.VerifyPeerCertificate != nil || tc.ServerName != "db.example.test" ||
		tc.RootCAs == nil || len(tc.Certificates) != 1 {
		t.Fatalf("verify-full = %+v", tc)
	}
	if _, err := x509ParseAndVerify(pki.leafDER, tc.RootCAs, "db.example.test"); err != nil {
		t.Fatalf("verify-full roots reject the right CA: %v", err)
	}
	if _, err := x509ParseAndVerify(other.leafDER, tc.RootCAs, "db.example.test"); err == nil {
		t.Fatal("verify-full roots accept a foreign CA")
	}
	if mismatch, _ := pki.leaf(t, "not-the-host.example"); true {
		if _, err := x509ParseAndVerify(mismatch, tc.RootCAs, tc.ServerName); err == nil {
			t.Fatal("verify-full accepts a certificate for another host")
		}
	}

	// verify-ca: chain verified, host name not.
	tc = build("verify-ca", withCA)
	if tc == nil || !tc.InsecureSkipVerify || tc.VerifyPeerCertificate == nil {
		t.Fatalf("verify-ca = %+v", tc)
	}
	if err := tc.VerifyPeerCertificate([][]byte{pki.leafDER}, nil); err != nil {
		t.Fatalf("verify-ca rejects a certificate of the CA: %v", err)
	}
	if err := tc.VerifyPeerCertificate([][]byte{other.leafDER}, nil); err == nil {
		t.Fatal("verify-ca accepts a certificate of another CA")
	}
	hostMismatch, _ := pki.leaf(t, "not-the-host.example")
	if err := tc.VerifyPeerCertificate([][]byte{hostMismatch}, nil); err != nil {
		t.Fatalf("verify-ca must ignore the host name: %v", err)
	}
	if err := tc.VerifyPeerCertificate(nil, nil); err == nil {
		t.Fatal("verify-ca accepts no certificate")
	}

	// require without CA: encryption only.
	tc = build("require", noCA)
	if tc == nil || !tc.InsecureSkipVerify || tc.VerifyPeerCertificate != nil || len(tc.Certificates) != 1 {
		t.Fatalf("require = %+v", tc)
	}
	// require with CA behaves as verify-ca (libpq).
	tc = build("require", withCA)
	if tc == nil || !tc.InsecureSkipVerify || tc.VerifyPeerCertificate == nil {
		t.Fatalf("require+CA = %+v", tc)
	}
	if err := tc.VerifyPeerCertificate([][]byte{other.leafDER}, nil); err == nil {
		t.Fatal("require+CA accepts a foreign certificate")
	}

	// prefer: TLS first without verification, plain fallback.
	c := baseTLSConfig()
	c.SSLMode, c.TLS = "prefer", withCA
	pc, err := PoolConfig(c, "")
	if err != nil {
		t.Fatal(err)
	}
	if pc.ConnConfig.TLSConfig == nil || !pc.ConnConfig.TLSConfig.InsecureSkipVerify || len(pc.ConnConfig.Fallbacks) != 1 ||
		pc.ConnConfig.Fallbacks[0].TLSConfig != nil {
		t.Fatalf("prefer = %+v / %+v", pc.ConnConfig.TLSConfig, pc.ConnConfig.Fallbacks)
	}
	// allow: plain first, TLS fallback built from the material.
	c.SSLMode = "allow"
	pc, err = PoolConfig(c, "")
	if err != nil {
		t.Fatal(err)
	}
	if pc.ConnConfig.TLSConfig != nil || len(pc.ConnConfig.Fallbacks) != 1 || pc.ConnConfig.Fallbacks[0].TLSConfig == nil ||
		len(pc.ConnConfig.Fallbacks[0].TLSConfig.Certificates) != 1 {
		t.Fatalf("allow = %+v / %+v", pc.ConnConfig.TLSConfig, pc.ConnConfig.Fallbacks)
	}

	// An IP host gets no SNI name except for verify-full.
	ip := baseTLSConfig()
	ip.Host, ip.SSLMode, ip.TLS = "127.0.0.1", "verify-ca", withCA
	pc, err = PoolConfig(ip, "")
	if err != nil || pc.ConnConfig.TLSConfig.ServerName != "" {
		t.Fatalf("ip host: %v %+v", err, pc.ConnConfig.TLSConfig)
	}

	// Mixed file + inline material uses the adapter path too.
	mixed := withCA
	mixed.CAFile = "/only/the/ca/is/a/file"
	tc = build("verify-full", mixed)
	if tc.RootCAs == nil || len(tc.Certificates) != 1 {
		t.Fatalf("mixed = %+v", tc)
	}

	// Invalid material fails without echoing key content.
	bad := baseTLSConfig()
	bad.SSLMode = "verify-full"
	bad.TLS = config.TLSMaterial{Cert: pki.leafPEM, Key: config.NewSecret(string(other.leafKeyPEM))}
	_, err = PoolConfig(bad, "")
	if err == nil || strings.Contains(err.Error(), "PRIVATE KEY") {
		t.Fatalf("mismatched key: %v", err)
	}
	bad.TLS = config.TLSMaterial{CA: []byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")}
	if _, err := PoolConfig(bad, ""); err == nil {
		t.Fatal("garbage CA accepted")
	}
}

func x509ParseAndVerify(der []byte, roots *x509.CertPool, host string) ([][]*x509.Certificate, error) {
	c, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return c.Verify(x509.VerifyOptions{Roots: roots, DNSName: host})
}

// Every TLS configuration offered to PostgreSQL requires TLS 1.2 or newer:
// inline material for each sslmode (primary and fallbacks) and the
// configurations pgx derives from file paths.
func TestPoolConfigTLSMinVersion(t *testing.T) {
	pki := newTestPKI(t, "db.example.test")
	inline := config.TLSMaterial{CA: pki.caPEM, Cert: pki.leafPEM, Key: config.NewSecret(string(pki.leafKeyPEM))}
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pki.caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	files := config.TLSMaterial{CA: pki.caPEM, CAFile: caPath}
	for _, m := range []struct {
		name string
		tls  config.TLSMaterial
	}{{"inline", inline}, {"files", files}} {
		for _, mode := range []string{"allow", "prefer", "require", "verify-ca", "verify-full"} {
			c := baseTLSConfig()
			c.SSLMode, c.TLS = mode, m.tls
			pc, err := PoolConfig(c, "")
			if err != nil {
				t.Fatalf("%s %s: %v", m.name, mode, err)
			}
			cfgs := []*tls.Config{pc.ConnConfig.TLSConfig}
			for _, fb := range pc.ConnConfig.Fallbacks {
				cfgs = append(cfgs, fb.TLSConfig)
			}
			seen := 0
			for _, tc := range cfgs {
				if tc == nil {
					continue
				}
				seen++
				if tc.MinVersion != tls.VersionTLS12 {
					t.Errorf("%s %s: MinVersion = %#x", m.name, mode, tc.MinVersion)
				}
			}
			if seen == 0 {
				t.Errorf("%s %s: no TLS configuration", m.name, mode)
			}
		}
	}
}
