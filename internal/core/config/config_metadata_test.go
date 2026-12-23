package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Tests of the metadata section (role worker-metadata).

// metadataYAML returns ingestionBase (validYAML with a 30s shutdown budget
// and a minimal Booru client block) with a metadata section of the given
// lines (indented under metadata:).
func metadataYAML(lines string) string { return ingestionBase + "metadata:\n" + lines }

func loadMetadata(role Role, yaml string, env fakeEnv) (*Config, error) {
	return loadIngestion(role, yaml, env)
}

func TestMetadataDefaults(t *testing.T) {
	cfg, err := loadMetadata(RoleWorkerMetadata, ingestionBase, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := MetadataConfig{
		Worker: WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
			HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
			NakDelay: 5 * time.Second, DrainDeadline: 15 * time.Second, RetryBackoffBase: 30 * time.Second,
			RetryBackoffMax: 5 * time.Minute},
	}
	if cfg.Metadata != want {
		t.Fatalf("metadata = %+v", cfg.Metadata)
	}
	// The embedding worker's runtime defaults apply except
	// retry_backoff_base and the unused input settings.
	emb, md := defaults().Worker, defaultMetadata().Worker
	emb.RetryBackoffBase, emb.FixtureRoot, emb.MaxInputBytes = md.RetryBackoffBase, "", 0
	if emb != md {
		t.Fatalf("metadata worker defaults diverge from the embedding worker: %+v vs %+v", md, emb)
	}
	if md.HandlerTimeout <= DefaultBooruRequestTimeout+2*md.StoreTimeout {
		t.Fatalf("default handler_timeout %s does not exceed the default booru.http.request_timeout + 2 x store_timeout", md.HandlerTimeout)
	}
	if !cfg.Booru.Enabled || cfg.Booru.Auth.APIKey.Reveal() != ingestionKey {
		t.Fatal("worker-metadata did not resolve the Booru client")
	}
	if cfg.Worker != (WorkerConfig{}) || cfg.Ingestion != (IngestionConfig{}) {
		t.Fatalf("foreign worker sections exposed: %+v %+v", cfg.Worker, cfg.Ingestion)
	}
}

func TestMetadataYAMLAndEnv(t *testing.T) {
	section := "  worker:\n    concurrency: 2\n    lease_duration: 1m\n    renew_interval: 20s\n    handler_timeout: 3m\n" +
		"    store_timeout: 6s\n    fetch_max_wait: 20s\n    nak_delay: 1s\n    drain_deadline: 2s\n" +
		"    retry_backoff_base: 1s\n    retry_backoff_max: 1m\n  postgres:\n    max_conns: 8\n"
	cfg, err := loadMetadata(RoleWorkerMetadata, metadataYAML(section), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if w := cfg.Metadata.Worker; w.Concurrency != 2 || w.LeaseDuration != time.Minute || w.HandlerTimeout != 3*time.Minute ||
		w.RetryBackoffMax != time.Minute {
		t.Fatalf("yaml: %+v", cfg.Metadata)
	}

	env := fakeEnv{
		"BOOELUO_METADATA_WORKER_CONCURRENCY":        "1",
		"BOOELUO_METADATA_WORKER_LEASE_DURATION":     "40s",
		"BOOELUO_METADATA_WORKER_RENEW_INTERVAL":     "15s",
		"BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT":    "4m",
		"BOOELUO_METADATA_WORKER_STORE_TIMEOUT":      "4s",
		"BOOELUO_METADATA_WORKER_FETCH_MAX_WAIT":     "5s",
		"BOOELUO_METADATA_WORKER_NAK_DELAY":          "3s",
		"BOOELUO_METADATA_WORKER_DRAIN_DEADLINE":     "5s",
		"BOOELUO_METADATA_WORKER_RETRY_BACKOFF_BASE": "500ms",
		"BOOELUO_METADATA_WORKER_RETRY_BACKOFF_MAX":  "2m",
		// Other workers' variables never reach this section.
		"BOOELUO_WORKER_CONCURRENCY":           "7",
		"BOOELUO_INGESTION_WORKER_CONCURRENCY": "7",
	}
	cfg, err = loadMetadata(RoleWorkerMetadata, metadataYAML(section), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := MetadataConfig{
		Worker: WorkerConfig{Concurrency: 1, LeaseDuration: 40 * time.Second, RenewInterval: 15 * time.Second,
			HandlerTimeout: 4 * time.Minute, StoreTimeout: 4 * time.Second, FetchMaxWait: 5 * time.Second,
			NakDelay: 3 * time.Second, DrainDeadline: 5 * time.Second, RetryBackoffBase: 500 * time.Millisecond,
			RetryBackoffMax: 2 * time.Minute},
	}
	if cfg.Metadata != want {
		t.Fatalf("env: %+v", cfg.Metadata)
	}

	for name, e := range map[string]fakeEnv{
		"empty":        {"BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT": ""},
		"not integer":  {"BOOELUO_METADATA_WORKER_CONCURRENCY": "two"},
		"not duration": {"BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT": "30"},
		"days":         {"BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT": "1d"},
	} {
		if _, err := loadMetadata(RoleWorkerMetadata, ingestionBase, e); err == nil || !strings.Contains(err.Error(), "BOOELUO_METADATA_") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestMetadataValidation(t *testing.T) {
	bad := []struct {
		name, yaml string
		env        fakeEnv
		want       string
	}{
		{"concurrency", "  worker:\n    concurrency: 0\n", nil, "metadata.worker.concurrency 0"},
		{"lease", "  worker:\n    lease_duration: 1s\n", nil, "metadata.worker.lease_duration"},
		{"renew above half lease", "  worker:\n    lease_duration: 20s\n    renew_interval: 11s\n", nil,
			"metadata.worker.renew_interval 11s must be at most half of metadata.worker.lease_duration"},
		{"handler above max", "  worker:\n    handler_timeout: 11m\n", nil, "metadata.worker.handler_timeout"},
		{"ack wait", "  worker:\n    lease_duration: 2m\n    fetch_max_wait: 30s\n    renew_interval: 30s\n", nil,
			"metadata.worker.fetch_max_wait + metadata.worker.renew_interval + metadata.worker.store_timeout"},
		{"backoff max", "  worker:\n    retry_backoff_base: 10s\n    retry_backoff_max: 5s\n", nil, "metadata.worker.retry_backoff_max"},
		{"stale_after removed (api.metadata_stale_after)", "  stale_after: 48h\n", nil, "stale_after"},
		{"shutdown budget", "  worker:\n    drain_deadline: 25s\n", nil,
			"shutdown.timeout 30s must exceed metadata.worker.drain_deadline + 2 x metadata.worker.store_timeout"},
		{"pool", "  worker:\n    concurrency: 2\n", nil, "postgres.max_conns 4 must be at least 2 x metadata.worker.concurrency + 1 (5)"},
		{"pool module", "  worker:\n    concurrency: 2\n", fakeEnv{"BOOELUO_METADATA_POSTGRES_MAX_CONNS": "3"},
			"metadata.postgres.max_conns 3 must be at least 2 x metadata.worker.concurrency + 1"},
		{"handler vs request timeout", "  worker:\n    handler_timeout: 30s\n", nil,
			"metadata.worker.handler_timeout 30s must exceed booru.http.request_timeout + 2 x metadata.worker.store_timeout (40s)"},
		{"handler vs request timeout + store calls", "  worker:\n    handler_timeout: 40s\n", nil,
			"metadata.worker.handler_timeout 40s must exceed booru.http.request_timeout + 2 x metadata.worker.store_timeout (40s)"},
		{"handler vs store timeout", "  worker:\n    handler_timeout: 1m\n    store_timeout: 15s\n    lease_duration: 2m\n    renew_interval: 20s\n", nil,
			"metadata.worker.handler_timeout 1m0s must exceed booru.http.request_timeout + 2 x metadata.worker.store_timeout (1m0s)"},
		{"handler vs request timeout env", "", fakeEnv{"BOOELUO_BOORU_HTTP_REQUEST_TIMEOUT": "3m"},
			"metadata.worker.handler_timeout 2m0s must exceed booru.http.request_timeout + 2 x metadata.worker.store_timeout (3m10s)"},
		{"booru required", "", fakeEnv{"BOOELUO_BOORU_ENABLED": "false"}, "booru.enabled must be true"},
	}
	for _, tc := range bad {
		_, err := loadMetadata(RoleWorkerMetadata, metadataYAML(tc.yaml), tc.env)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
			continue
		}
		// Findings of the shared worker rules never name the embedding
		// worker's section.
		for _, line := range strings.Split(err.Error(), "\n") {
			if strings.Contains(strings.ReplaceAll(line, "metadata.worker.", ""), "worker.") {
				t.Errorf("%s: unprefixed finding %q", tc.name, line)
			}
		}
	}

	// The input settings are unused: neither required nor rejected.
	if _, err := loadMetadata(RoleWorkerMetadata, metadataYAML("  worker:\n    fixture_root: /x\n    staging_root: /y\n    max_input_bytes: 0\n"), nil); err != nil {
		t.Fatalf("unused input settings: %v", err)
	}
	// Bounds are inclusive; handler_timeout just above the request timeout
	// plus two store calls is accepted.
	for _, y := range []string{"  worker:\n    handler_timeout: 41s\n"} {
		if _, err := loadMetadata(RoleWorkerMetadata, metadataYAML(y), nil); err != nil {
			t.Fatalf("bounds %q: %v", y, err)
		}
	}
}

// Other roles neither validate nor expose the metadata section; the
// metadata role never sees the other worker sections' rules.
func TestMetadataSectionRoleScope(t *testing.T) {
	invalid := metadataYAML("  worker:\n    concurrency: 0\n")
	for _, role := range []Role{RoleAPI, RoleCoordinator, RoleOutbox, RoleWorkerEmbedding, RoleWorkerIngestion, RoleMigrate} {
		y := invalid
		if role == RoleWorkerIngestion {
			y += "ingestion:\n" + stagingOnly
		}
		cfg, err := loadMetadata(role, y, nil)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Metadata != (MetadataConfig{}) {
			t.Errorf("%s: metadata = %+v, want zero", role, cfg.Metadata)
		}
	}
	// Invalid embedding and ingestion worker sections do not affect
	// worker-metadata.
	y := strings.Replace(metadataYAML(""), "worker:\n  drain_deadline: 4s\n", "worker:\n  concurrency: 0\n", 1) +
		"ingestion:\n  max_sends: 0\n"
	if _, err := loadMetadata(RoleWorkerMetadata, y, nil); err != nil {
		t.Fatalf("worker-metadata validated foreign sections: %v", err)
	}
}

// metadata.postgres is the role's module override (BOOELUO_METADATA_POSTGRES_*
// and YAML), used by worker-metadata only.
func TestMetadataPostgresOverride(t *testing.T) {
	y := metadataYAML("  postgres:\n    user: booeluo_metadata\n    max_conns: 6\n")
	cfg, err := loadMetadata(RoleWorkerMetadata, y, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Postgres.User != "booeluo_metadata" || cfg.Postgres.MaxConns != 6 || cfg.Postgres.Host != "postgres" {
		t.Fatalf("postgres = %s/%d/%s", cfg.Postgres.User, cfg.Postgres.MaxConns, cfg.Postgres.Host)
	}
	if s := cfg.PostgresSources(); s["user"] != "yaml:metadata.postgres.user" {
		t.Fatalf("sources = %v", s)
	}
	if cfg.Metadata.Postgres != (PostgresOverride{}) {
		t.Fatal("metadata.postgres kept after resolution")
	}
	env := fakeEnv{"BOOELUO_METADATA_POSTGRES_USER": "from_env", "BOOELUO_INGESTION_POSTGRES_USER": "ingestion_only"}
	cfg, err = loadMetadata(RoleWorkerMetadata, y, env)
	if err != nil {
		t.Fatalf("Load env: %v", err)
	}
	if cfg.Postgres.User != "from_env" || cfg.PostgresSources()["user"] != "env:BOOELUO_METADATA_POSTGRES_USER" {
		t.Fatalf("env user = %s (%v)", cfg.Postgres.User, cfg.PostgresSources()["user"])
	}
	for _, role := range []Role{RoleAPI, RoleWorkerEmbedding, RoleCoordinator} {
		cfg, err := loadMetadata(role, y, env)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Postgres.User == "from_env" || cfg.Postgres.User == "booeluo_metadata" {
			t.Errorf("%s uses the metadata override", role)
		}
	}
	// The Booru's native database blocks never reach worker-metadata.
	cfg, err = loadMetadata(RoleWorkerMetadata, y, fakeEnv{"BOOELUO_BOORU_POSTGRES_HOST": "booru-db", "BOOELUO_BOORU_POSTGRES_USER": "booru"})
	if err != nil {
		t.Fatalf("Load booru env: %v", err)
	}
	if cfg.Postgres.Host == "booru-db" || cfg.Booru.Postgres != (PostgresOverride{}) || cfg.Booru.Migration != (BooruMigrationConfig{}) {
		t.Fatalf("worker-metadata kept Booru database settings: %+v", cfg.Booru)
	}
}

// The committed Compose configurations load for worker-metadata (with the
// service API key, defaults matching the file) and still fail without it.
func TestMetadataComposeConfigs(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, _ := testPEMs()
	base := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE": write("pg", "test-only\n"),
		"BOOELUO_NATS_PASSWORD_FILE":     write("nats", "test-only\n"),
		"BOOELUO_NATS_TLS_CA_FILE":       write("nats-ca.crt", a.cert),
		"BOOELUO_NATS_TLS_CERT_FILE":     write("nats-client.crt", a.cert),
		"BOOELUO_NATS_TLS_KEY_FILE":      write("nats-client.key", a.key),
	}
	baseLocal := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE": base["BOOELUO_POSTGRES_PASSWORD_FILE"],
		"BOOELUO_NATS_PASSWORD_FILE":     base["BOOELUO_NATS_PASSWORD_FILE"],
	}
	for _, tc := range []struct {
		file string
		base fakeEnv
	}{
		{"../../../deploy/config/booeluo.compose.yaml", base},
		{"../../../deploy/config/booeluo.local.example.yaml", baseLocal},
	} {
		f := tc.file
		withKey := fakeEnv{"BOOELUO_BOORU_AUTH_API_KEY_FILE": write("key", ingestionKey+"\n")}
		for k, v := range tc.base {
			withKey[k] = v
		}
		cfg, err := Load(LoadOptions{Role: RoleWorkerMetadata, Path: f, LookupEnv: withKey.lookup})
		if err != nil {
			t.Fatalf("%s worker-metadata: %v", f, err)
		}
		if cfg.Metadata != defaultMetadata() || cfg.Booru.Endpoint != "http://moebooru:3000" ||
			cfg.Booru.Auth.Username != "booeluo_service" || len(cfg.Warnings()) != 0 {
			t.Fatalf("%s: metadata %+v booru %s/%s", f, cfg.Metadata, cfg.Booru.Endpoint, cfg.Booru.Auth.Username)
		}
		if _, err := Load(LoadOptions{Role: RoleWorkerMetadata, Path: f, LookupEnv: tc.base.lookup}); err == nil {
			t.Fatalf("%s: worker-metadata loaded without the service API key", f)
		}
	}
}

// The service API key never appears in errors.
func TestMetadataNoSecretLeak(t *testing.T) {
	_, err := loadMetadata(RoleWorkerMetadata, metadataYAML("  worker:\n    concurrency: 0\n"), fakeEnv{"BOOELUO_BOORU_ENDPOINT": "ftp://x"})
	if err == nil || strings.Contains(err.Error(), ingestionKey) {
		t.Fatalf("err = %v", err)
	}
}
