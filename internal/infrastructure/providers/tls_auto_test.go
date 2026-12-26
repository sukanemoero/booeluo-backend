package providers

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"
)

func selfSignedCertPEM(t *testing.T, cn string) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestDeriveTLSConfig(t *testing.T) {
	certPEM, keyPEM := selfSignedCertPEM(t, "test-ca")

	cfg, mode, err := DeriveTLSConfig("https://api.example.com/v1", AutoTLSMaterial{})
	if err != nil || mode != "https_system_ca" || cfg == nil || cfg.InsecureSkipVerify {
		t.Fatalf("unexpected system CA result: mode=%q err=%v cfg=%v", mode, err, cfg)
	}

	cfg, mode, err = DeriveTLSConfig("https://api.example.com/v1", AutoTLSMaterial{CustomCAPEM: certPEM})
	if err != nil || mode != "https_custom_ca" || cfg.RootCAs == nil || cfg.InsecureSkipVerify {
		t.Fatalf("unexpected custom CA result: mode=%q err=%v", mode, err)
	}

	cfg, mode, err = DeriveTLSConfig("https://api.example.com/v1", AutoTLSMaterial{ClientCertPEM: certPEM, ClientKeyPEM: keyPEM})
	if err != nil || mode != "mtls_system_ca" || len(cfg.Certificates) != 1 || cfg.InsecureSkipVerify {
		t.Fatalf("unexpected mTLS result: mode=%q err=%v", mode, err)
	}

	cfg, mode, err = DeriveTLSConfig("https://api.example.com/v1", AutoTLSMaterial{CustomCAPEM: certPEM, ClientCertPEM: certPEM, ClientKeyPEM: keyPEM})
	if err != nil || mode != "mtls_custom_ca" || cfg.RootCAs == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("unexpected mTLS+CA result: mode=%q err=%v", mode, err)
	}

	if _, _, err := DeriveTLSConfig("https://api.example.com/v1", AutoTLSMaterial{ClientCertPEM: certPEM}); err == nil {
		t.Fatal("expected error for partial client cert/key pair")
	}

	if _, _, err := DeriveTLSConfig("http://127.0.0.1:8080/v1", AutoTLSMaterial{CustomCAPEM: certPEM}); err == nil {
		t.Fatal("expected error for TLS material on http:// endpoint")
	}

	cfg, mode, err = DeriveTLSConfig("http://127.0.0.1:8080/v1", AutoTLSMaterial{})
	if err != nil || mode != "none" || cfg != nil {
		t.Fatalf("unexpected http result: mode=%q err=%v cfg=%v", mode, err, cfg)
	}
}
