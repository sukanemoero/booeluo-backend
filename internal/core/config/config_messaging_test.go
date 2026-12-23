package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func loadRole(t *testing.T, role Role, yaml string, env fakeEnv) (*Config, error) {
	t.Helper()
	if env == nil {
		env = fakeEnv{}
	}
	return Load(LoadOptions{Role: role, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: baseFS(yaml).read})
}

func TestNATSTLSOffByDefault(t *testing.T) {
	cfg, err := loadRole(t, RoleOutbox, validYAML, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.NATS.TLSEnabled() || cfg.NATS.TLS.Configured() {
		t.Fatalf("TLS must be off by default: %+v", cfg.NATS)
	}
	if cfg.NATS.ConnectTimeout != 5*time.Second || cfg.NATS.ReconnectWait != 2*time.Second || cfg.NATS.MaxReconnects != 60 {
		t.Errorf("connection defaults = %+v", cfg.NATS)
	}
}

func TestNATSTLSRules(t *testing.T) {
	tlsURL := strings.Replace(validYAML, "url: nats://nats:4222", "url: tls://nats:4222", 1)
	withBlock := func(base, block string) string {
		return strings.Replace(base, "  user: processing\n", "  user: processing\n  tls:\n"+block, 1)
	}

	// tls:// without files: TLS with the system trust store.
	cfg, err := loadRole(t, RoleOutbox, tlsURL, nil)
	if err != nil || !cfg.NATS.TLSEnabled() {
		t.Fatalf("tls:// without block: enabled=%v err=%v", cfg != nil && cfg.NATS.TLSEnabled(), err)
	}

	full := withBlock(tlsURL, "    ca_file: /run/tls/ca.pem\n    cert_file: /run/tls/c.pem\n    key_file: /run/tls/c.key\n    server_name: nats.internal\n")
	cfg, err = loadRole(t, RoleOutbox, full, nil)
	if err != nil {
		t.Fatalf("full TLS: %v", err)
	}
	got := cfg.NATS.TLS
	if got.CAFile != "/run/tls/ca.pem" || got.CertFile != "/run/tls/c.pem" || got.KeyFile != "/run/tls/c.key" ||
		got.ServerName != "nats.internal" || len(got.Material.CA) == 0 || len(got.Material.Cert) == 0 || got.Material.Key.Empty() ||
		got.Material.CAFile != "/run/tls/ca.pem" || !got.Material.FilesOnly() {
		t.Fatalf("TLS = %+v", got)
	}

	// Environment overrides, including switching the URL to tls://.
	env := fakeEnv{
		"BOOELUO_NATS_URL":             "tls://nats.example:4222",
		"BOOELUO_NATS_TLS_CA_FILE":     "/env/ca.pem",
		"BOOELUO_NATS_TLS_CERT_FILE":   "/env/c.pem",
		"BOOELUO_NATS_TLS_KEY_FILE":    "/env/c.key",
		"BOOELUO_NATS_TLS_SERVER_NAME": "nats.example",
	}
	cfg, err = loadRole(t, RoleWorkerEmbedding, validYAML, env)
	if err != nil {
		t.Fatalf("env TLS: %v", err)
	}
	if got := cfg.NATS.TLS; got.CAFile != "/env/ca.pem" || got.CertFile != "/env/c.pem" || got.KeyFile != "/env/c.key" ||
		got.ServerName != "nats.example" || got.Material.Empty() || !cfg.NATS.TLSEnabled() {
		t.Fatalf("env TLS not applied: %+v", cfg.NATS)
	}

	bad := []struct {
		name, yaml string
		env        fakeEnv
		want       string
	}{
		{"ca with nats scheme", withBlock(validYAML, "    ca_file: /run/tls/ca.pem\n"), nil, "does not use the tls:// scheme"},
		{"server name with nats scheme", withBlock(validYAML, "    server_name: x\n"), nil, "does not use the tls:// scheme"},
		{"env file with nats scheme", validYAML, fakeEnv{"BOOELUO_NATS_TLS_CA_FILE": "/run/tls/ca.pem"}, "does not use the tls:// scheme"},
		{"cert without key", withBlock(tlsURL, "    cert_file: /run/tls/c.pem\n"), nil, "must be set together"},
		{"key without cert", withBlock(tlsURL, "    key_file: /run/tls/c.key\n"), nil, "must be set together"},
		{"multi-line path", withBlock(tlsURL, "    ca_file: \"/a\\n/b\"\n"), nil, "nats.tls.ca"},
		{"bad server name", withBlock(tlsURL, "    server_name: \"a b\"\n"), nil, "server_name"},
		{"unknown tls key", withBlock(tlsURL, "    insecure: true\n"), nil, "field insecure not found"},
		{"connect timeout", strings.Replace(validYAML, "  user: processing\n", "  user: processing\n  connect_timeout: 10ms\n", 1), nil, "nats.connect_timeout"},
		{"reconnect wait", validYAML, fakeEnv{"BOOELUO_NATS_RECONNECT_WAIT": "2h"}, "nats.reconnect_wait"},
		{"max reconnects", validYAML, fakeEnv{"BOOELUO_NATS_MAX_RECONNECTS": "0"}, "nats.max_reconnects"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadRole(t, RoleOutbox, tt.yaml, tt.env)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestOutboxConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleOutbox, validYAML, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := OutboxConfig{BatchSize: 16, PollInterval: time.Second, PublishTimeout: 5 * time.Second,
		ClaimTTL: 2 * time.Minute, MaxAttempts: 20, BackoffBase: time.Second, BackoffMax: 5 * time.Minute}
	if cfg.Outbox != want {
		t.Fatalf("outbox defaults = %+v", cfg.Outbox)
	}

	section := validYAML + "outbox:\n  batch_size: 4\n  poll_interval: 250ms\n  claim_ttl: 30s\n  publish_timeout: 2s\n  max_attempts: 3\n  backoff_base: 500ms\n  backoff_max: 10s\n"
	cfg, err = loadRole(t, RoleOutbox, section, fakeEnv{"BOOELUO_OUTBOX_MAX_ATTEMPTS": "7"})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Outbox.BatchSize != 4 || cfg.Outbox.ClaimTTL != 30*time.Second || cfg.Outbox.MaxAttempts != 7 || cfg.Outbox.BackoffMax != 10*time.Second {
		t.Fatalf("outbox = %+v", cfg.Outbox)
	}

	// Other roles neither validate nor expose the outbox section.
	invalid := validYAML + "outbox:\n  batch_size: 0\n"
	for _, role := range []Role{RoleAPI, RoleCoordinator, RoleWorkerEmbedding, RoleMigrate} {
		cfg, err := loadRole(t, role, invalid, nil)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Outbox != (OutboxConfig{}) {
			t.Errorf("%s: outbox = %+v, want zero", role, cfg.Outbox)
		}
	}

	bad := []struct{ name, yaml, want string }{
		{"batch zero", "  batch_size: 0\n", "outbox.batch_size"},
		{"batch too big", "  batch_size: 501\n", "outbox.batch_size"},
		{"poll too short", "  poll_interval: 1ms\n", "outbox.poll_interval"},
		{"claim too long", "  claim_ttl: 1h\n", "outbox.claim_ttl"},
		{"claim shorter than batch", "  batch_size: 100\n  publish_timeout: 5s\n  claim_ttl: 60s\n", "must exceed batch_size * publish_timeout"},
		{"attempts zero", "  max_attempts: 0\n", "outbox.max_attempts"},
		{"backoff max below base", "  backoff_base: 10s\n  backoff_max: 1s\n", "outbox.backoff_max"},
		{"backoff max beyond dedup window", "  backoff_max: 6m\n", "duplicate window"},
		{"unknown key", "  extra: 1\n", "field extra not found"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadRole(t, RoleOutbox, validYAML+"outbox:\n"+tt.yaml, nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestAlsoRequire(t *testing.T) {
	noNATS := validYAML[:strings.Index(validYAML, "nats:")]
	files := baseFS(noNATS)
	delete(files, "/run/secrets/nats_password")

	// Plain migrate never needs NATS.
	cfg, err := Load(LoadOptions{Role: RoleMigrate, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: files.read})
	if err != nil || cfg.Requires(DependencyNATS) {
		t.Fatalf("plain migrate: requires nats=%v err=%v", cfg != nil && cfg.Requires(DependencyNATS), err)
	}

	// Explicitly requested: validated and populated.
	_, err = Load(LoadOptions{Role: RoleMigrate, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: files.read,
		AlsoRequire: []Dependency{DependencyNATS}})
	if err == nil || !strings.Contains(err.Error(), "nats.url") {
		t.Fatalf("migrate + nats without section: err = %v", err)
	}
	cfg, err = Load(LoadOptions{Role: RoleMigrate, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: baseFS(validYAML).read,
		AlsoRequire: []Dependency{DependencyNATS}})
	if err != nil || !cfg.Requires(DependencyNATS) || cfg.NATS.Password.Reveal() != "nats-secret-value" {
		t.Fatalf("migrate + nats: %v", err)
	}
	if cfg.Role.Requires(DependencyNATS) {
		t.Fatal("AlsoRequire must not change the role's dependencies")
	}

	if _, err := Load(LoadOptions{Role: RoleMigrate, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: baseFS(validYAML).read,
		AlsoRequire: []Dependency{"redis"}}); err == nil {
		t.Fatal("unknown dependency accepted")
	}
}

// TestComposeConfig ensures the configuration mounted by deploy/compose.yaml
// stays loadable for the roles Compose runs.
func TestComposeConfig(t *testing.T) {
	dir := t.TempDir()
	pg := dir + "/pg"
	if err := os.WriteFile(pg, []byte("test-only\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, _ := testPEMs()
	natsCA, natsCert, natsKey := dir+"/nats-ca.crt", dir+"/nats-client.crt", dir+"/nats-client.key"
	for path, content := range map[string]string{natsCA: a.cert, natsCert: a.cert, natsKey: a.key} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE": pg,
		"BOOELUO_NATS_TLS_CA_FILE":       natsCA,
		"BOOELUO_NATS_TLS_CERT_FILE":     natsCert,
		"BOOELUO_NATS_TLS_KEY_FILE":      natsKey,
	}
	for _, opts := range []LoadOptions{
		{Role: RoleOutbox},
		{Role: RoleCoordinator},
		{Role: RoleMigrate, AlsoRequire: []Dependency{DependencyNATS}},
	} {
		opts.Path, opts.LookupEnv = "../../../deploy/config/booeluo.compose.yaml", env.lookup
		if _, err := Load(opts); err != nil {
			t.Fatalf("compose config for %s: %v", opts.Role, err)
		}
	}

	// TLS passed through the Compose role environment (deploy/compose.tls.yaml).
	pgCA := dir + "/pg-ca.pem"
	if err := os.WriteFile(pgCA, []byte(a.cert), 0o600); err != nil {
		t.Fatal(err)
	}
	tlsEnv := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE": pg,
		"BOOELUO_POSTGRES_SSLMODE":       "verify-full",
		"BOOELUO_POSTGRES_SSLROOTCERT":   pgCA,
		"BOOELUO_NATS_URL":               "tls://nats.internal:4222",
		"BOOELUO_NATS_TLS_CA_FILE":       natsCA,
		"BOOELUO_NATS_TLS_CERT_FILE":     natsCert,
		"BOOELUO_NATS_TLS_KEY_FILE":      natsKey,
	}
	cfg, err := Load(LoadOptions{Role: RoleOutbox, Path: "../../../deploy/config/booeluo.compose.yaml", LookupEnv: tlsEnv.lookup})
	if err != nil || !cfg.NATS.TLSEnabled() || cfg.Postgres.SSLMode != "verify-full" {
		t.Fatalf("compose config with TLS env: %v", err)
	}
	cfg, err = Load(LoadOptions{Role: RoleCoordinator, Path: "../../../deploy/config/booeluo.compose.yaml", LookupEnv: tlsEnv.lookup})
	if err != nil || cfg.Postgres.SSLMode != "verify-full" || cfg.Postgres.SSLRootCert != pgCA {
		t.Fatalf("coordinator compose config with TLS env: %v", err)
	}
}
