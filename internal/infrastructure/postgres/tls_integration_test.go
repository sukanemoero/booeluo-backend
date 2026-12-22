package postgres

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// TLS integration tests against a PostgreSQL server with TLS enabled.
//
//	BOOELUO_TEST_POSTGRES_TLS_DSN       postgres://user:password@<host>:<port>/<db>
//	                                    where <host> is a DNS name in the
//	                                    server certificate (e.g. localhost)
//	BOOELUO_TEST_POSTGRES_TLS_CA        PEM file of the CA that signed the server certificate
//	BOOELUO_TEST_POSTGRES_TLS_OTHER_CA  PEM file of an unrelated CA
//
// The server certificate must not contain 127.0.0.1, so connecting by IP
// exercises verify-full's host name check.
const (
	tlsDSNEnv     = "BOOELUO_TEST_POSTGRES_TLS_DSN"
	tlsCAEnv      = "BOOELUO_TEST_POSTGRES_TLS_CA"
	tlsOtherCAEnv = "BOOELUO_TEST_POSTGRES_TLS_OTHER_CA"
)

type tlsTarget struct {
	host, port, user, password, database string
	caFile, otherCAFile                  string
	ca, otherCA                          string
}

func tlsTargetFromEnv(t *testing.T) tlsTarget {
	t.Helper()
	dsn := os.Getenv(tlsDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping PostgreSQL TLS integration test", tlsDSNEnv)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("%s: %v", tlsDSNEnv, err)
	}
	pw, _ := u.User.Password()
	tt := tlsTarget{host: u.Hostname(), port: u.Port(), user: u.User.Username(), password: pw,
		database: strings.TrimPrefix(u.Path, "/"), caFile: os.Getenv(tlsCAEnv), otherCAFile: os.Getenv(tlsOtherCAEnv)}
	for _, p := range []struct{ name, path string }{{tlsCAEnv, tt.caFile}, {tlsOtherCAEnv, tt.otherCAFile}} {
		if p.path == "" {
			t.Fatalf("%s is required with %s", p.name, tlsDSNEnv)
		}
	}
	ca, err := os.ReadFile(tt.caFile)
	if err != nil {
		t.Fatal(err)
	}
	other, err := os.ReadFile(tt.otherCAFile)
	if err != nil {
		t.Fatal(err)
	}
	tt.ca, tt.otherCA = string(ca), string(other)
	return tt
}

// loadPG loads a migrate configuration through config.Load (YAML + env) so
// the whole chain (secret resolution, TLS material, adapter) is exercised.
func loadPG(t *testing.T, yaml string, env map[string]string) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(config.LoadOptions{Role: config.RoleMigrate, Path: path,
		LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok }})
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	return cfg
}

func pingPG(t *testing.T, cfg config.PostgresConfig) error {
	t.Helper()
	pc, err := PoolConfig(cfg, "booeluo-tls-test")
	if err != nil {
		return err
	}
	pc.ConnConfig.ConnectTimeout = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := Connect(ctx, pc)
	if err != nil {
		return err
	}
	defer pool.Close()
	var ssl bool
	if err := pool.QueryRow(ctx, `SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()`).Scan(&ssl); err != nil {
		return err
	}
	if !ssl {
		t.Fatal("connection is not encrypted")
	}
	return nil
}

// isCertError reports whether err is a TLS certificate verification
// failure (not, e.g., a refused connection).
func isCertError(err error) bool {
	s := err.Error()
	return strings.Contains(s, "x509:") || strings.Contains(s, "certificate")
}

func pgYAML(host, port, db, user, extra string) string {
	return "postgres:\n  host: " + host + "\n  port: " + port + "\n  database: " + db + "\n  user: " + user +
		"\n  max_conns: 2\n" + extra
}

func TestTLSIntegrationFiles(t *testing.T) {
	tt := tlsTargetFromEnv(t)
	env := map[string]string{"BOOELUO_POSTGRES_PASSWORD": tt.password}
	ok := loadPG(t, pgYAML(tt.host, tt.port, tt.database, tt.user, "  sslmode: verify-full\n  sslrootcert: "+tt.caFile+"\n"), env)
	if !ok.Postgres.TLS.FilesOnly() {
		t.Fatal("file material must use the pgx path mode")
	}
	if err := pingPG(t, ok.Postgres); err != nil {
		t.Fatalf("verify-full with CA file: %v", err)
	}
	wrong := loadPG(t, pgYAML(tt.host, tt.port, tt.database, tt.user, "  sslmode: verify-full\n  sslrootcert: "+tt.otherCAFile+"\n"), env)
	if err := pingPG(t, wrong.Postgres); err == nil || !isCertError(err) {
		t.Fatalf("verify-full with a wrong CA file: %v, want a certificate verification failure", err)
	}
}

func TestTLSIntegrationInlinePEM(t *testing.T) {
	tt := tlsTargetFromEnv(t)
	base := map[string]string{"BOOELUO_POSTGRES_PASSWORD": tt.password}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	// The server must listen on 127.0.0.1 (the certificate names a DNS
	// host only, so connecting by IP tests the host name check).
	ipHost := "127.0.0.1"
	tests := []struct {
		name, host, mode, ca string
		wantOK               bool
	}{
		{"verify-full right CA", tt.host, "verify-full", tt.ca, true},
		{"verify-full wrong CA", tt.host, "verify-full", tt.otherCA, false},
		{"verify-ca wrong CA", tt.host, "verify-ca", tt.otherCA, false},
		{"require+CA wrong CA", tt.host, "require", tt.otherCA, false},
		{"verify-full host mismatch", ipHost, "verify-full", tt.ca, false},
		{"verify-ca ignores host", ipHost, "verify-ca", tt.ca, true},
		{"require+CA ignores host", ipHost, "require", tt.ca, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Inline PEM from the environment; YAML has no TLS file.
			cfg := loadPG(t, pgYAML(tc.host, tt.port, tt.database, tt.user, "  sslmode: "+tc.mode+"\n"),
				with("BOOELUO_POSTGRES_SSLROOTCERT_PEM", tc.ca))
			if cfg.Postgres.TLS.FilesOnly() || len(cfg.Postgres.TLS.CA) == 0 {
				t.Fatal("inline material must use the adapter path")
			}
			err := pingPG(t, cfg.Postgres)
			if tc.wantOK && err != nil {
				t.Fatalf("want success: %v", err)
			}
			if !tc.wantOK && (err == nil || !isCertError(err)) {
				t.Fatalf("want a certificate verification failure, got %v", err)
			}
		})
	}
	// Inline PEM in YAML (block scalar) behaves the same.
	block := "  sslrootcert_pem: |\n    " + strings.ReplaceAll(strings.TrimSpace(tt.ca), "\n", "\n    ") + "\n"
	cfg := loadPG(t, pgYAML(tt.host, tt.port, tt.database, tt.user, "  sslmode: verify-full\n"+block), base)
	if err := pingPG(t, cfg.Postgres); err != nil {
		t.Fatalf("YAML inline PEM: %v", err)
	}
}

// writeSecretVolume creates a directory in the Kubernetes Secret volume
// layout (key -> ..data/key, ..data -> ..<timestamp>/).
func writeSecretVolume(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	ts := "..2026_12_06_00_00_00.000000001"
	if err := os.Mkdir(filepath.Join(dir, ts), 0o700); err != nil {
		t.Fatal(err)
	}
	for k, v := range files {
		if err := os.WriteFile(filepath.Join(dir, ts, k), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..data", k), filepath.Join(dir, k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(ts, filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestTLSIntegrationCNPGDirectory(t *testing.T) {
	tt := tlsTargetFromEnv(t)
	app := writeSecretVolume(t, map[string]string{
		"username": tt.user, "user": tt.user, "password": tt.password, "host": tt.host, "port": tt.port, "dbname": tt.database,
		"uri":    "postgresql://" + tt.user + ":" + tt.password + "@" + tt.host + ":" + tt.port + "/" + tt.database,
		"pgpass": tt.host + ":" + tt.port + ":" + tt.database + ":" + tt.user + ":" + tt.password + "\n",
	})
	ca := writeSecretVolume(t, map[string]string{"ca.crt": tt.ca})
	// Only the directories and sslmode: everything else comes from them.
	cfg := loadPG(t, "postgres:\n  cnpg_secret_dir: "+app+"\n  tls_dir: "+ca+"\n  sslmode: verify-full\n  max_conns: 2\n", nil)
	p := cfg.Postgres
	if p.Host != tt.host || p.User != tt.user || p.Database != tt.database || p.Password.Empty() || len(p.TLS.CA) == 0 {
		t.Fatalf("not filled from the directories: %+v", p)
	}
	if err := pingPG(t, p); err != nil {
		t.Fatalf("CNPG directory + TLS directory: %v", err)
	}
	// The same through environment variables.
	cfg = loadPG(t, "postgres:\n  sslmode: verify-full\n  max_conns: 2\n",
		map[string]string{"BOOELUO_POSTGRES_CNPG_SECRET_DIR": app, "BOOELUO_POSTGRES_TLS_DIR": ca})
	if err := pingPG(t, cfg.Postgres); err != nil {
		t.Fatalf("CNPG directory via env: %v", err)
	}
	// A wrong password in the directory is rejected by the server; an
	// explicit password wins over the directory.
	bad := writeSecretVolume(t, map[string]string{"username": tt.user, "password": "wrong-password", "host": tt.host,
		"port": tt.port, "dbname": tt.database})
	cfg = loadPG(t, "postgres:\n  cnpg_secret_dir: "+bad+"\n  tls_dir: "+ca+"\n  sslmode: verify-full\n  max_conns: 2\n", nil)
	if err := pingPG(t, cfg.Postgres); err == nil || !strings.Contains(err.Error(), "28P01") {
		t.Fatalf("wrong directory password: %v, want authentication failure (28P01)", err)
	}
	cfg = loadPG(t, "postgres:\n  cnpg_secret_dir: "+bad+"\n  tls_dir: "+ca+"\n  sslmode: verify-full\n  max_conns: 2\n",
		map[string]string{"BOOELUO_POSTGRES_PASSWORD": tt.password})
	if err := pingPG(t, cfg.Postgres); err != nil {
		t.Fatalf("explicit password over directory: %v", err)
	}
}
