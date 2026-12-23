package natsjs

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// NATS TLS integration test with inline PEM material.
//
//	BOOELUO_TEST_NATS_TLS_URL       tls://<host>:<port>, <host> a DNS name in the server certificate
//	BOOELUO_TEST_NATS_TLS_USER      user
//	BOOELUO_TEST_NATS_TLS_PASSWORD  password
//	BOOELUO_TEST_NATS_TLS_CA        PEM file of the CA that signed the server certificate
//	BOOELUO_TEST_NATS_TLS_OTHER_CA  PEM file of an unrelated CA
func TestTLSIntegrationInlinePEM(t *testing.T) {
	tlsURL := os.Getenv("BOOELUO_TEST_NATS_TLS_URL")
	if tlsURL == "" {
		t.Skip("BOOELUO_TEST_NATS_TLS_URL is not set; skipping NATS TLS integration test")
	}
	read := func(env string) string {
		b, err := os.ReadFile(os.Getenv(env))
		if err != nil {
			t.Fatalf("%s: %v", env, err)
		}
		return string(b)
	}
	ca, other := read("BOOELUO_TEST_NATS_TLS_CA"), read("BOOELUO_TEST_NATS_TLS_OTHER_CA")
	path := filepath.Join(t.TempDir(), "config.yaml")
	yaml := "postgres:\n  host: unused\n  database: d\n  user: u\n  password: unused\n" +
		"nats:\n  url: " + tlsURL + "\n  user: " + os.Getenv("BOOELUO_TEST_NATS_TLS_USER") + "\n"
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	load := func(caPEM string) config.NATSConfig {
		env := map[string]string{"BOOELUO_NATS_PASSWORD": os.Getenv("BOOELUO_TEST_NATS_TLS_PASSWORD"), "BOOELUO_NATS_TLS_CA": caPEM}
		cfg, err := config.Load(config.LoadOptions{Role: config.RoleOutbox, Path: path,
			LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok }})
		if err != nil {
			t.Fatalf("config.Load: %v", err)
		}
		if cfg.NATS.TLS.Material.FilesOnly() || len(cfg.NATS.TLS.Material.CA) == 0 {
			t.Fatal("inline CA not resolved")
		}
		cfg.NATS.ConnectTimeout = 5 * time.Second
		return cfg.NATS
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := Connect(ctx, load(ca), "booeluo-tls-test", log)
	if err != nil {
		t.Fatalf("inline CA: %v", err)
	}
	if !c.Connected() {
		t.Fatal("not connected")
	}
	if _, err := c.nc.TLSConnectionState(); err != nil {
		t.Fatalf("connection is not TLS: %v", err)
	}
	c.Close()

	c, err = Connect(ctx, load(other), "booeluo-tls-test", log)
	if err == nil {
		c.Close()
		t.Fatal("wrong inline CA connected")
	}
	if !strings.Contains(err.Error(), "x509:") && !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("wrong inline CA: %v, want a certificate verification failure", err)
	}
}
