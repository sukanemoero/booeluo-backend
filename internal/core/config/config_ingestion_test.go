package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Tests of the ingestion section (role worker-ingestion).

const ingestionKey = "ingestion-api-key-LEAKMARKER"

// ingestionBase is validYAML with a shutdown budget the ingestion defaults
// fit in and a minimal Booru client block.
var ingestionBase = strings.Replace(validYAML, "shutdown:\n  timeout: 15s", "shutdown:\n  timeout: 30s", 1) + `booru:
  enabled: true
  instance_id: local-moebooru
  endpoint: http://moebooru:3000
  auth:
    username: booeluo_service
    api_key_file: /run/secrets/moebooru_service_api_key
`

// ingestionYAML returns ingestionBase with an ingestion section of the
// given lines (indented under ingestion:).
func ingestionYAML(lines string) string { return ingestionBase + "ingestion:\n" + lines }

const stagingOnly = "  worker:\n    staging_root: /var/lib/booeluo/staging\n"

func loadIngestion(role Role, yaml string, env fakeEnv) (*Config, error) {
	if env == nil {
		env = fakeEnv{}
	}
	files := baseFS(yaml)
	files["/run/secrets/moebooru_service_api_key"] = ingestionKey + "\n"
	return Load(LoadOptions{Role: role, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: files.read})
}

func TestIngestionDefaults(t *testing.T) {
	cfg, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(stagingOnly), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := IngestionConfig{
		Worker: WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
			HandlerTimeout: 8 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
			NakDelay: 5 * time.Second, DrainDeadline: 15 * time.Second, RetryBackoffBase: 30 * time.Second,
			RetryBackoffMax: 5 * time.Minute, StagingRoot: "/var/lib/booeluo/staging", MaxInputBytes: 64 << 20},
		VisibilityWindow: 30 * time.Second, MaxSends: 3,
	}
	if cfg.Ingestion != want {
		t.Fatalf("ingestion = %+v", cfg.Ingestion)
	}
	// The embedding worker's runtime defaults apply except handler_timeout,
	// retry_backoff_base and fixture_root.
	emb, ing := defaults().Worker, defaultIngestion().Worker
	emb.HandlerTimeout, emb.RetryBackoffBase, emb.FixtureRoot = ing.HandlerTimeout, ing.RetryBackoffBase, ""
	if emb != ing {
		t.Fatalf("ingestion worker defaults diverge from the embedding worker: %+v vs %+v", ing, emb)
	}
	if !cfg.Booru.Enabled || cfg.Booru.Auth.APIKey.Reveal() != ingestionKey {
		t.Fatal("worker-ingestion did not resolve the Booru client")
	}
	// The worker section of the embedding role is not exposed.
	if cfg.Worker != (WorkerConfig{}) {
		t.Fatalf("worker = %+v, want zero", cfg.Worker)
	}
}

func TestIngestionYAMLAndEnv(t *testing.T) {
	section := "  worker:\n    concurrency: 2\n    lease_duration: 1m\n    renew_interval: 20s\n    handler_timeout: 3m\n" +
		"    store_timeout: 6s\n    fetch_max_wait: 20s\n    nak_delay: 1s\n    drain_deadline: 2s\n" +
		"    retry_backoff_base: 1s\n    retry_backoff_max: 1m\n    staging_root: /data/staging\n    max_input_bytes: 33554432\n" +
		"  visibility_window: 45s\n  max_sends: 5\n  postgres:\n    max_conns: 8\n"
	cfg, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(section), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if w := cfg.Ingestion.Worker; w.Concurrency != 2 || w.LeaseDuration != time.Minute || w.HandlerTimeout != 3*time.Minute ||
		w.StagingRoot != "/data/staging" || w.MaxInputBytes != 32<<20 || cfg.Ingestion.VisibilityWindow != 45*time.Second ||
		cfg.Ingestion.MaxSends != 5 {
		t.Fatalf("yaml: %+v", cfg.Ingestion)
	}

	env := fakeEnv{
		"BOOELUO_INGESTION_WORKER_CONCURRENCY":        "1",
		"BOOELUO_INGESTION_WORKER_LEASE_DURATION":     "40s",
		"BOOELUO_INGESTION_WORKER_RENEW_INTERVAL":     "15s",
		"BOOELUO_INGESTION_WORKER_HANDLER_TIMEOUT":    "4m",
		"BOOELUO_INGESTION_WORKER_STORE_TIMEOUT":      "4s",
		"BOOELUO_INGESTION_WORKER_FETCH_MAX_WAIT":     "5s",
		"BOOELUO_INGESTION_WORKER_NAK_DELAY":          "3s",
		"BOOELUO_INGESTION_WORKER_DRAIN_DEADLINE":     "5s",
		"BOOELUO_INGESTION_WORKER_RETRY_BACKOFF_BASE": "500ms",
		"BOOELUO_INGESTION_WORKER_RETRY_BACKOFF_MAX":  "2m",
		"BOOELUO_INGESTION_WORKER_STAGING_ROOT":       "/env/staging",
		"BOOELUO_INGESTION_WORKER_MAX_INPUT_BYTES":    "16777216",
		"BOOELUO_INGESTION_VISIBILITY_WINDOW":         "2m",
		"BOOELUO_INGESTION_MAX_SENDS":                 "10",
		// The embedding worker's variables never reach this section.
		"BOOELUO_WORKER_CONCURRENCY":  "7",
		"BOOELUO_WORKER_STAGING_ROOT": "/embedding/staging",
	}
	cfg, err = loadIngestion(RoleWorkerIngestion, ingestionYAML(section), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := IngestionConfig{
		Worker: WorkerConfig{Concurrency: 1, LeaseDuration: 40 * time.Second, RenewInterval: 15 * time.Second,
			HandlerTimeout: 4 * time.Minute, StoreTimeout: 4 * time.Second, FetchMaxWait: 5 * time.Second,
			NakDelay: 3 * time.Second, DrainDeadline: 5 * time.Second, RetryBackoffBase: 500 * time.Millisecond,
			RetryBackoffMax: 2 * time.Minute, StagingRoot: "/env/staging", MaxInputBytes: 16 << 20},
		VisibilityWindow: 2 * time.Minute, MaxSends: 10,
	}
	if cfg.Ingestion != want {
		t.Fatalf("env: %+v", cfg.Ingestion)
	}

	for name, e := range map[string]fakeEnv{
		"empty":        {"BOOELUO_INGESTION_MAX_SENDS": ""},
		"not integer":  {"BOOELUO_INGESTION_MAX_SENDS": "three"},
		"not duration": {"BOOELUO_INGESTION_VISIBILITY_WINDOW": "30"},
		"bytes":        {"BOOELUO_INGESTION_WORKER_MAX_INPUT_BYTES": "1MiB"},
	} {
		if _, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(stagingOnly), e); err == nil || !strings.Contains(err.Error(), "BOOELUO_INGESTION_") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestIngestionValidation(t *testing.T) {
	bad := []struct {
		name, yaml string
		env        fakeEnv
		want       string
	}{
		{"staging root missing", "  max_sends: 3\n", nil, "ingestion.worker.staging_root is required"},
		{"staging root blank", "  worker:\n    staging_root: \"  \"\n", nil, "ingestion.worker.staging_root is required"},
		{"staging root multi-line", "  worker:\n    staging_root: \"/a\\n/b\"\n", nil, "ingestion.worker.staging_root must be a single directory path"},
		{"concurrency", stagingOnly + "    concurrency: 0\n", nil, "ingestion.worker.concurrency 0"},
		{"lease", stagingOnly + "    lease_duration: 1s\n", nil, "ingestion.worker.lease_duration"},
		{"renew above half lease", stagingOnly + "    lease_duration: 20s\n    renew_interval: 11s\n", nil,
			"ingestion.worker.renew_interval 11s must be at most half of ingestion.worker.lease_duration"},
		{"handler", stagingOnly + "    handler_timeout: 11m\n", nil, "ingestion.worker.handler_timeout"},
		{"ack wait", stagingOnly + "    lease_duration: 2m\n    fetch_max_wait: 30s\n    renew_interval: 30s\n", nil,
			"ingestion.worker.fetch_max_wait + ingestion.worker.renew_interval + ingestion.worker.store_timeout"},
		{"backoff max", stagingOnly + "    retry_backoff_base: 10s\n    retry_backoff_max: 5s\n", nil, "ingestion.worker.retry_backoff_max"},
		{"max input bytes", stagingOnly + "    max_input_bytes: 0\n", nil, "ingestion.worker.max_input_bytes 0"},
		{"visibility window short", stagingOnly + "  visibility_window: 500ms\n", nil, "ingestion.visibility_window 500ms must be between 1s and 10m0s"},
		{"visibility window long", stagingOnly + "  visibility_window: 11m\n", nil, "ingestion.visibility_window"},
		{"max sends zero", stagingOnly + "  max_sends: 0\n", nil, "ingestion.max_sends 0 must be between 1 and 10"},
		{"max sends high", stagingOnly + "  max_sends: 11\n", nil, "ingestion.max_sends 11"},
		{"shutdown budget", stagingOnly + "    drain_deadline: 25s\n", nil,
			"shutdown.timeout 30s must exceed ingestion.worker.drain_deadline + 2 x ingestion.worker.store_timeout"},
		{"pool", stagingOnly + "    concurrency: 2\n", nil, "postgres.max_conns 4 must be at least 2 x ingestion.worker.concurrency + 1 (5)"},
		{"pool module", stagingOnly + "    concurrency: 2\n", fakeEnv{"BOOELUO_INGESTION_POSTGRES_MAX_CONNS": "3"},
			"ingestion.postgres.max_conns 3 must be at least 2 x ingestion.worker.concurrency + 1"},
		{"booru required", stagingOnly, fakeEnv{"BOOELUO_BOORU_ENABLED": "false"}, "booru.enabled must be true"},
	}
	for _, tc := range bad {
		_, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(tc.yaml), tc.env)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
			continue
		}
		// Findings of the shared worker rules never name the embedding
		// worker's section.
		for _, line := range strings.Split(err.Error(), "\n") {
			if strings.Contains(strings.ReplaceAll(line, "ingestion.worker.", ""), "worker.") {
				t.Errorf("%s: unprefixed finding %q", tc.name, line)
			}
		}
	}

	// fixture_root is unused: neither required nor rejected.
	if _, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(stagingOnly+"    fixture_root: /x\n"), nil); err != nil {
		t.Fatalf("fixture_root: %v", err)
	}
	// Bounds are inclusive.
	if _, err := loadIngestion(RoleWorkerIngestion, ingestionYAML(stagingOnly+"  visibility_window: 10m\n  max_sends: 1\n"), nil); err != nil {
		t.Fatalf("bounds: %v", err)
	}
}

// Other roles neither validate nor expose the ingestion section; the
// ingestion role never sees the embedding worker section's rules.
func TestIngestionSectionRoleScope(t *testing.T) {
	invalid := ingestionYAML("  max_sends: 0\n  worker:\n    concurrency: 0\n")
	for _, role := range []Role{RoleAPI, RoleCoordinator, RoleOutbox, RoleWorkerEmbedding, RoleMigrate} {
		cfg, err := loadIngestion(role, invalid, nil)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Ingestion != (IngestionConfig{}) {
			t.Errorf("%s: ingestion = %+v, want zero", role, cfg.Ingestion)
		}
		if cfg.Booru.Enabled || !cfg.Booru.Auth.APIKey.Empty() {
			t.Errorf("%s resolved the Booru client", role)
		}
	}
	// An invalid embedding worker section does not affect worker-ingestion.
	y := strings.Replace(ingestionYAML(stagingOnly), "worker:\n  drain_deadline: 4s\n", "worker:\n  concurrency: 0\n", 1)
	if _, err := loadIngestion(RoleWorkerIngestion, y, nil); err != nil {
		t.Fatalf("worker-ingestion validated worker:: %v", err)
	}
}

// ingestion.postgres is the role's module override (BOOELUO_INGESTION_POSTGRES_*
// and YAML), used by worker-ingestion only.
func TestIngestionPostgresOverride(t *testing.T) {
	y := ingestionYAML(stagingOnly + "  postgres:\n    user: booeluo_ingestion\n    max_conns: 6\n")
	cfg, err := loadIngestion(RoleWorkerIngestion, y, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Postgres.User != "booeluo_ingestion" || cfg.Postgres.MaxConns != 6 || cfg.Postgres.Host != "postgres" {
		t.Fatalf("postgres = %s/%d/%s", cfg.Postgres.User, cfg.Postgres.MaxConns, cfg.Postgres.Host)
	}
	if s := cfg.PostgresSources(); s["user"] != "yaml:ingestion.postgres.user" {
		t.Fatalf("sources = %v", s)
	}
	if cfg.Ingestion.Postgres != (PostgresOverride{}) {
		t.Fatal("ingestion.postgres kept after resolution")
	}

	env := fakeEnv{"BOOELUO_INGESTION_POSTGRES_USER": "from_env", "BOOELUO_EMBEDDING_POSTGRES_USER": "embedding_only"}
	cfg, err = loadIngestion(RoleWorkerIngestion, y, env)
	if err != nil {
		t.Fatalf("Load env: %v", err)
	}
	if cfg.Postgres.User != "from_env" || cfg.PostgresSources()["user"] != "env:BOOELUO_INGESTION_POSTGRES_USER" {
		t.Fatalf("env user = %s (%v)", cfg.Postgres.User, cfg.PostgresSources()["user"])
	}
	// Other roles ignore the ingestion override.
	for _, role := range []Role{RoleAPI, RoleWorkerEmbedding, RoleCoordinator} {
		cfg, err := loadIngestion(role, y, env)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Postgres.User == "from_env" || cfg.Postgres.User == "booeluo_ingestion" {
			t.Errorf("%s uses the ingestion override", role)
		}
	}
}

// ingestion.worker.max_input_bytes >= api.uploads.max_bytes is checked for
// the api and worker-ingestion when one file configures both.
func TestIngestionCrossRoleUploadBound(t *testing.T) {
	y := ingestionYAML(stagingOnly + "    max_input_bytes: 1024\n")
	y = strings.Replace(y, "\napi:\n", "\napi:\n  uploads:\n    enabled: true\n    staging_root: /var/lib/booeluo/staging\n    max_bytes: 2048\n", 1)
	for _, role := range []Role{RoleAPI, RoleWorkerIngestion} {
		_, err := loadIngestion(role, y, nil)
		if err == nil || !strings.Contains(err.Error(), "ingestion.worker.max_input_bytes 1024 must be at least api.uploads.max_bytes 2048") {
			t.Errorf("%s: err = %v", role, err)
		}
	}
	// The embedding worker and the other roles do not check it.
	for _, role := range []Role{RoleWorkerEmbedding, RoleCoordinator} {
		if _, err := loadIngestion(role, y, nil); err != nil {
			t.Errorf("%s: %v", role, err)
		}
	}
	// Uploads disabled lifts the rule.
	if _, err := loadIngestion(RoleWorkerIngestion, y, fakeEnv{"BOOELUO_API_UPLOADS_ENABLED": "false"}); err != nil {
		t.Errorf("uploads disabled: %v", err)
	}
	// Without an ingestion staging root (no ingestion section) the api is
	// unaffected.
	noIngestion := strings.Replace(ingestionBase, "\napi:\n", "\napi:\n  uploads:\n    enabled: true\n    staging_root: /s\n    max_bytes: 2048\n", 1)
	if _, err := loadIngestion(RoleAPI, noIngestion, nil); err != nil {
		t.Errorf("api without ingestion: %v", err)
	}
}

// The committed Compose configurations load for worker-ingestion (with the
// service API key) and still for every other role, which never needs the
// Booru secret.
func TestIngestionComposeConfigs(t *testing.T) {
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
		"BOOELUO_POSTGRES_PASSWORD_FILE":          write("pg", "test-only\n"),
		"BOOELUO_NATS_PASSWORD_FILE":              write("nats", "test-only\n"),
		"BOOELUO_NATS_TLS_CA_FILE":                write("nats-ca.crt", a.cert),
		"BOOELUO_NATS_TLS_CERT_FILE":              write("nats-client.crt", a.cert),
		"BOOELUO_NATS_TLS_KEY_FILE":               write("nats-client.key", a.key),
		"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE":  write("admin", testAdminToken+"\n"),
		"BOOELUO_API_PRINCIPAL_CLIENT_TOKEN_FILE": write("client", testClientToken+"\n"),
	}
	baseLocal := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE":          base["BOOELUO_POSTGRES_PASSWORD_FILE"],
		"BOOELUO_NATS_PASSWORD_FILE":              base["BOOELUO_NATS_PASSWORD_FILE"],
		"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE":  base["BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE"],
		"BOOELUO_API_PRINCIPAL_CLIENT_TOKEN_FILE": base["BOOELUO_API_PRINCIPAL_CLIENT_TOKEN_FILE"],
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
		cfg, err := Load(LoadOptions{Role: RoleWorkerIngestion, Path: f, LookupEnv: withKey.lookup})
		if err != nil {
			t.Fatalf("%s worker-ingestion: %v", f, err)
		}
		if cfg.Ingestion.Worker.StagingRoot != "/var/lib/booeluo/staging" || cfg.Booru.Endpoint != "http://moebooru:3000" ||
			cfg.Booru.Auth.Username != "booeluo_service" || cfg.Booru.InstanceID != "local-moebooru" || len(cfg.Warnings()) != 0 {
			t.Fatalf("%s: ingestion %+v booru %s/%s", f, cfg.Ingestion, cfg.Booru.Endpoint, cfg.Booru.Auth.Username)
		}
		// Without the key file (as in every other container) only
		// worker-ingestion fails.
		if _, err := Load(LoadOptions{Role: RoleWorkerIngestion, Path: f, LookupEnv: tc.base.lookup}); err == nil {
			t.Fatalf("%s: worker-ingestion loaded without the service API key", f)
		}
		for _, role := range []Role{RoleAPI, RoleCoordinator, RoleOutbox, RoleWorkerEmbedding, RoleMigrate} {
			if _, err := Load(LoadOptions{Role: role, Path: f, LookupEnv: tc.base.lookup}); err != nil {
				t.Fatalf("%s %s: %v", f, role, err)
			}
		}
	}
	// The Moebooru setup task creates the service account from its own
	// configuration: both files must name the same account and instance.
	raw, err := os.ReadFile("../../../deploy/moebooru/booeluo.booru.compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"    username: booeluo_service\n", "  instance_id: local-moebooru\n", "  endpoint: http://moebooru:3000\n"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("deploy/moebooru/booeluo.booru.compose.yaml lacks %q", want)
		}
	}
}

// The service API key never appears in errors or warnings.
func TestIngestionNoSecretLeak(t *testing.T) {
	_, err := loadIngestion(RoleWorkerIngestion, ingestionYAML("  max_sends: 0\n"), fakeEnv{"BOOELUO_BOORU_ENDPOINT": "ftp://x"})
	if err == nil || strings.Contains(err.Error(), ingestionKey) {
		t.Fatalf("err = %v", err)
	}
}
