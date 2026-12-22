package providers

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestMutualTLS(t *testing.T) {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: "booeluo-client"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	kb, _ := x509.MarshalECPrivateKey(key)
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	_ = os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": []float64{1, 0}}}})
	}))
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	srv.StartTLS()
	defer srv.Close()
	ca := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600)

	conn := Connection{Name: "litellm", Dialect: DialectOpenAICompatible, Target: "litellm", BaseURL: srv.URL + "/v1",
		TLS: TLSConfig{CAFile: ca}, Capabilities: []Capability{CapEmbeddingText}}
	embed := func(c Connection) error {
		cl, err := NewClient(c)
		if err != nil {
			return err
		}
		e, err := NewEmbeddings(cl, EmbeddingConfig{Model: "proxy/embed"})
		if err != nil {
			return err
		}
		_, err = e.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
		return err
	}
	// Without a client certificate the handshake fails: not retried as transient blindly.
	if err := embed(conn); err == nil {
		t.Fatal("server accepted a client without certificate")
	} else if pe, ok := provider.AsError(err); !ok || pe.Class == "" {
		t.Fatalf("unclassified: %v", err)
	}
	conn.TLS.CertFile, conn.TLS.KeyFile = certFile, keyFile
	if err := embed(conn); err != nil {
		t.Fatal(err)
	}
}
