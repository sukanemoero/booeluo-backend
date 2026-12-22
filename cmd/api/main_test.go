package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/cleanup"
)

func TestRunFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want int
	}{
		"help":           {[]string{"-h"}, 0},
		"unknown flag":   {[]string{"-nope"}, 2},
		"no config":      {[]string{"-config", ""}, 2},
		"extra argument": {[]string{"-config", "x.yaml", "extra"}, 2},
		"missing file":   {[]string{"-config", "/nonexistent/booeluo.yaml"}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("BOOELUO_CONFIG", "")
			if got := run(tc.args); got != tc.want {
				t.Errorf("run(%q) = %d, want %d", tc.args, got, tc.want)
			}
		})
	}
}

const testToken = "admin-token-0123456789abcdefghijklmnopqrstuv"

func validConfig(addr string) *config.Config {
	return &config.Config{
		Role:     config.RoleAPI,
		Shutdown: config.ShutdownConfig{Timeout: 10 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		// Port 1 on loopback: nothing listens, so the database is
		// unreachable.
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 2, Password: config.NewSecret("x")},
		API: config.APIConfig{
			ListenAddress: addr,
			Principals:    []config.APIPrincipal{{Name: "admin", Role: config.APIRoleAdmin, Token: config.NewSecret(testToken)}},
			MaxBodyBytes:  16 << 10, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
			WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute, RequestTimeout: 2 * time.Second,
			DefaultPageSize: 20, MaxPageSize: 100,
			SSE: config.APISSEConfig{PollInterval: time.Second, KeepaliveInterval: 15 * time.Second,
				MaxDuration: 30 * time.Minute, MaxConnections: 4, BatchSize: 100},
		},
	}
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestOptions(t *testing.T) {
	o := options(validConfig("127.0.0.1:0").API, nil)
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(o.Principals) != 1 || !o.Principals[0].Admin || o.Principals[0].Token != testToken ||
		o.SSE.MaxConnections != 4 || o.RequestTimeout != 2*time.Second || o.WriteTimeout != 30*time.Second {
		t.Fatalf("options = %+v", o)
	}
	hs := httpServer(validConfig("x").API, http.NotFoundHandler(), quietLog())
	if hs.ReadHeaderTimeout != 5*time.Second || hs.ReadTimeout != 15*time.Second || hs.WriteTimeout != 30*time.Second ||
		hs.IdleTimeout != time.Minute {
		t.Fatalf("server timeouts = %+v", hs)
	}
}

func TestServeStartupFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serve(ctx, validConfig("127.0.0.1:0"), quietLog()); err != nil {
		t.Fatalf("canceled during startup = %v, want clean exit", err)
	}
	other := validConfig("127.0.0.1:0")
	other.Role = config.RoleCoordinator
	if err := serve(context.Background(), other, quietLog()); err == nil {
		t.Fatal("foreign role accepted")
	}
	bad := validConfig("127.0.0.1:0")
	bad.API.Principals = nil
	if err := serve(context.Background(), bad, quietLog()); err == nil {
		t.Fatal("no principals accepted")
	}
	tlsBad := validConfig("127.0.0.1:0")
	tlsBad.API.TLS = config.APITLSConfig{CertFile: "/nonexistent/c.pem", KeyFile: "/nonexistent/k.pem"}
	if err := serve(context.Background(), tlsBad, quietLog()); err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Fatalf("missing TLS files = %v", err)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// startServe runs serve until the returned stop function is called.
func startServe(t *testing.T, cfg *config.Config) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg, quietLog()) }()
	return func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(20 * time.Second):
			t.Fatal("serve did not stop")
			return nil
		}
	}
}

func waitGet(t *testing.T, client *http.Client, url, token string) *http.Response {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest("GET", url, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err == nil {
			return resp
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s: %v", url, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The role starts without a reachable database: live is 200, ready is 503,
// and a stop signal shuts it down cleanly.
func TestServeWithoutDatabase(t *testing.T) {
	addr := freeAddr(t)
	stop := startServe(t, validConfig(addr))
	resp := waitGet(t, http.DefaultClient, "http://"+addr+"/health/live", "")
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("live = %d", resp.StatusCode)
	}
	resp = waitGet(t, http.DefaultClient, "http://"+addr+"/health/ready", "")
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 503 || !strings.Contains(string(b), `"failing":["postgres","schema"]`) {
		t.Fatalf("ready = %d %s", resp.StatusCode, b)
	}
	resp = waitGet(t, http.DefaultClient, "http://"+addr+"/v1/jobs", "")
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("unauthenticated = %d", resp.StatusCode)
	}
	if err := stop(); err != nil {
		t.Fatalf("serve = %v", err)
	}
}

func TestServeTLS(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, _ := x509.MarshalECPrivateKey(key)
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600); err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	addr := freeAddr(t)
	cfg := validConfig(addr)
	// Material as config.Load resolves it (from files here; inline PEM and
	// TLS directories produce the same).
	certPEM, _ := os.ReadFile(certFile)
	keyPEM, _ := os.ReadFile(keyFile)
	cfg.API.TLS = config.APITLSConfig{CertFile: certFile, KeyFile: keyFile,
		Material: config.TLSMaterial{Cert: certPEM, Key: config.NewSecret(string(keyPEM))}}
	stop := startServe(t, cfg)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	resp := waitGet(t, client, "https://"+addr+"/health/live", "")
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.TLS == nil {
		t.Fatalf("https live = %d", resp.StatusCode)
	}
	if err := stop(); err != nil {
		t.Fatalf("serve = %v", err)
	}
}

func TestUploadWiring(t *testing.T) {
	// One batch bound across config, module and adapter.
	if config.MaxAPICleanupBatchSize != cleanup.MaxBatchSize || cleanup.MaxBatchSize != postgres.MaxStagedLookup {
		t.Fatal("cleanup batch bounds differ")
	}
	if config.MaxAPIUploadMaxBytes > config.MaxWorkerMaxInputBytes {
		t.Fatal("uploads may exceed what a worker can read")
	}
	a := validConfig("127.0.0.1:0").API
	a.Uploads = config.APIUploadsConfig{Enabled: true, StagingRoot: "/x", MaxBytes: 1000, MaxPixels: 99,
		AllowedFormats: []string{"ppm", "png"}, QuotaBytes: 5000,
		Cleanup: config.APIStagingCleanupConfig{Interval: time.Minute, OrphanGrace: time.Hour, Retention: 2 * time.Hour, FailedUnsentRetention: 72 * time.Hour, BatchSize: 7}}
	o := options(a, nil)
	if !o.Uploads.Enabled || o.Uploads.MaxBytes != 1000 || o.Uploads.MaxPixels != 99 || len(o.Uploads.AllowedFormats) != 2 ||
		o.Uploads.AllowedFormats[0] != media.PPM {
		t.Fatalf("upload options = %+v", o.Uploads)
	}
	c := cleanupOptions(a.Uploads.Cleanup, nil)
	if c.Validate() != nil || c.BatchSize != 7 || c.Retention != 2*time.Hour || c.FailedUnsentRetention != 72*time.Hour || c.OrphanGrace != time.Hour {
		t.Fatalf("cleanup options = %+v", c)
	}
	// A missing staging root fails startup.
	cfg := validConfig("127.0.0.1:0")
	cfg.API.Uploads = a.Uploads
	cfg.API.Uploads.StagingRoot = filepath.Join(t.TempDir(), "missing")
	if err := serve(context.Background(), cfg, quietLog()); err == nil || !strings.Contains(err.Error(), "staging") {
		t.Fatalf("missing staging root = %v", err)
	}
}
