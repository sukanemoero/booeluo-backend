package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"
)

// Live Rootless Podman PostgreSQL 18 mTLS certificate-auth & migration 0048
// integration tests. Driven by tests/deployment/live-mtls-integration.sh:
//
//	BOOELUO_TEST_POSTGRES_MTLS_HOST
//	BOOELUO_TEST_POSTGRES_MTLS_PORT
//	BOOELUO_TEST_POSTGRES_MTLS_DB
//	BOOELUO_TEST_POSTGRES_MTLS_USER
//	BOOELUO_TEST_POSTGRES_MTLS_CA
//	BOOELUO_TEST_POSTGRES_MTLS_CLIENT_CERT
//	BOOELUO_TEST_POSTGRES_MTLS_CLIENT_KEY
//	BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_CERT
//	BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_KEY
func mtlsTargetFromEnv(t *testing.T) (host, port, db, user, ca, cert, key, untrustedCert, untrustedKey string) {
	t.Helper()
	host = os.Getenv("BOOELUO_TEST_POSTGRES_MTLS_HOST")
	if host == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_MTLS_HOST is not set; skipping PostgreSQL mTLS cert-auth integration test")
	}
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Fatalf("%s is required when BOOELUO_TEST_POSTGRES_MTLS_HOST is set", k)
		}
		return v
	}
	return host,
		get("BOOELUO_TEST_POSTGRES_MTLS_PORT"),
		get("BOOELUO_TEST_POSTGRES_MTLS_DB"),
		get("BOOELUO_TEST_POSTGRES_MTLS_USER"),
		get("BOOELUO_TEST_POSTGRES_MTLS_CA"),
		get("BOOELUO_TEST_POSTGRES_MTLS_CLIENT_CERT"),
		get("BOOELUO_TEST_POSTGRES_MTLS_CLIENT_KEY"),
		get("BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_CERT"),
		get("BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_KEY")
}

func TestPostgresVerifyFullCertAuthAndMigrations(t *testing.T) {
	host, port, db, user, ca, cert, key, _, _ := mtlsTargetFromEnv(t)

	// Passwordless verify-full client certificate authentication through config.Load.
	yamlCfg := "postgres:\n" +
		"  host: " + host + "\n" +
		"  port: " + port + "\n" +
		"  database: " + db + "\n" +
		"  user: " + user + "\n" +
		"  sslmode: verify-full\n" +
		"  sslrootcert: " + ca + "\n" +
		"  sslcert: " + cert + "\n" +
		"  sslkey: " + key + "\n" +
		"  max_conns: 4\n"
	cfg := loadPG(t, yamlCfg, nil)
	if !cfg.Postgres.Password.Empty() {
		t.Fatal("expected passwordless client-certificate authentication")
	}

	pc, err := PoolConfig(cfg.Postgres, "booeluo-mtls-certauth-test")
	if err != nil {
		t.Fatalf("PoolConfig: %v", err)
	}
	pc.ConnConfig.ConnectTimeout = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	pool, err := Connect(ctx, pc)
	if err != nil {
		t.Fatalf("verify-full cert-auth connect failed: %v", err)
	}
	defer pool.Close()

	var ssl bool
	var tlsVer string
	if err := pool.QueryRow(ctx, `SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()`).Scan(&ssl, &tlsVer); err != nil {
		t.Fatalf("query pg_stat_ssl: %v", err)
	}
	if !ssl || (tlsVer != "TLSv1.2" && tlsVer != "TLSv1.3") {
		t.Fatalf("unexpected TLS state: ssl=%v version=%q", ssl, tlsVer)
	}

	// Verify PostgreSQL 18 + pgvector and full migrations through 0048.
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "mtls_" + hex.EncodeToString(b[:])
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	pcSchema, err := PoolConfig(cfg.Postgres, "booeluo-mtls-migrate-test")
	if err != nil {
		t.Fatalf("PoolConfig(schema): %v", err)
	}
	pcSchema.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	schemaPool, err := Connect(ctx, pcSchema)
	if err != nil {
		t.Fatalf("connect(schema): %v", err)
	}
	defer schemaPool.Close()

	migrator, err := NewMigrator(schemaPool, schema, nil)
	if err != nil {
		t.Fatalf("NewMigrator: %v", err)
	}
	applied, err := migrator.Apply(ctx)
	if err != nil {
		t.Fatalf("apply migrations through 0048: %v", err)
	}
	if len(applied) < 48 {
		t.Fatalf("applied %d migrations, want at least 48", len(applied))
	}
	if err := migrator.Verify(ctx); err != nil {
		t.Fatalf("verify migrations: %v", err)
	}

	var maxVer int
	if err := schemaPool.QueryRow(ctx, `SELECT max(version) FROM `+schema+`.schema_migrations`).Scan(&maxVer); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}
	if maxVer < 48 {
		t.Fatalf("max migration version = %d, want >= 48", maxVer)
	}
	var tableName string
	if err := schemaPool.QueryRow(ctx, `SELECT to_regclass($1)::text`, schema+".core_execution_snapshots").Scan(&tableName); err != nil {
		t.Fatalf("check 0048 table core_execution_snapshots: %v", err)
	}
	if !strings.HasSuffix(tableName, "core_execution_snapshots") {
		t.Fatalf("expected 0048 core_execution_snapshots table, got %q", tableName)
	}
}

func TestPostgresRejectsUntrustedClientCert(t *testing.T) {
	host, port, db, user, ca, _, _, untrustedCert, untrustedKey := mtlsTargetFromEnv(t)

	yamlCfg := "postgres:\n" +
		"  host: " + host + "\n" +
		"  port: " + port + "\n" +
		"  database: " + db + "\n" +
		"  user: " + user + "\n" +
		"  sslmode: verify-full\n" +
		"  sslrootcert: " + ca + "\n" +
		"  sslcert: " + untrustedCert + "\n" +
		"  sslkey: " + untrustedKey + "\n" +
		"  max_conns: 2\n"
	cfg := loadPG(t, yamlCfg, nil)

	err := pingPG(t, cfg.Postgres)
	if err == nil {
		t.Fatal("PostgreSQL accepted untrusted client certificate")
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "certificate") && !strings.Contains(msg, "bad certificate") &&
		!strings.Contains(msg, "unknown ca") && !strings.Contains(msg, "tls") &&
		!strings.Contains(msg, "28000") && !strings.Contains(msg, "eof") {
		t.Fatalf("unexpected error for untrusted client cert: %v", err)
	}
}
