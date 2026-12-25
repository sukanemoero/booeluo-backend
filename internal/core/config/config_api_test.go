package config

import (
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAPIConfigDefaultsAndTokens(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	a := cfg.API
	if a.ListenAddress != "127.0.0.1:8080" || a.TLS.Enabled() || a.MaxBodyBytes != 16<<10 ||
		a.ReadHeaderTimeout != 5*time.Second || a.ReadTimeout != 15*time.Second || a.WriteTimeout != 30*time.Second ||
		a.IdleTimeout != time.Minute || a.RequestTimeout != 10*time.Second || a.DefaultPageSize != 20 || a.MaxPageSize != 100 {
		t.Fatalf("api defaults = %+v", a)
	}
	if a.SSE != (APISSEConfig{PollInterval: time.Second, KeepaliveInterval: 15 * time.Second, MaxDuration: 30 * time.Minute,
		MaxConnections: 64, BatchSize: 100}) {
		t.Fatalf("sse defaults = %+v", a.SSE)
	}
	if len(a.Principals) != 2 || a.Principals[0].Name != "admin" || a.Principals[0].Role != APIRoleAdmin ||
		a.Principals[0].Token.Reveal() != testAdminToken || a.Principals[1].Token.Reveal() != testClientToken {
		t.Fatalf("principals = %+v", a.Principals)
	}
	// The API requires PostgreSQL only.
	if cfg.Requires(DependencyNATS) || !reflect.DeepEqual(cfg.NATS, NATSConfig{}) {
		t.Fatal("api must not require NATS")
	}
	// Tokens never appear in formatted output.
	for _, s := range []string{fmt.Sprintf("%v", cfg), fmt.Sprintf("%+v", cfg), fmt.Sprintf("%#v", cfg)} {
		if strings.Contains(s, testAdminToken) || strings.Contains(s, testClientToken) {
			t.Fatal("token leaked in formatted config")
		}
	}

	// Environment overrides, including a principal's token file.
	files := baseFS(validYAML)
	files["/other/token"] = "other-token-0123456789abcdefghijklmnopq"
	env := fakeEnv{
		"BOOELUO_API_LISTEN_ADDRESS":                "0.0.0.0:9090",
		"BOOELUO_API_PRINCIPAL_CLIENT_A_TOKEN_FILE": "/other/token",
		"BOOELUO_API_SSE_MAX_CONNECTIONS":           "3",
		"BOOELUO_API_MAX_PAGE_SIZE":                 "50",
		"BOOELUO_API_TLS_CERT_FILE":                 "/run/tls/api.pem",
		"BOOELUO_API_TLS_KEY_FILE":                  "/run/tls/api.key",
		"BOOELUO_API_TLS_HEALTHCHECK_CERT_FILE":     "/run/tls/probe.crt",
		"BOOELUO_API_TLS_HEALTHCHECK_KEY_FILE":      "/run/tls/probe.key",
	}
	cfg, err = Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: files.read})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.API.ListenAddress != "0.0.0.0:9090" || cfg.API.Principals[1].Token.Reveal() != files["/other/token"] ||
		cfg.API.SSE.MaxConnections != 3 || cfg.API.MaxPageSize != 50 || !cfg.API.TLS.Enabled() ||
		cfg.API.TLS.HealthcheckCertFile != "/run/tls/probe.crt" || cfg.API.TLS.HealthcheckKeyFile != "/run/tls/probe.key" {
		t.Fatalf("env overrides not applied: %+v", cfg.API)
	}

	// Other roles neither read the token files nor validate the section.
	invalid := strings.Replace(validYAML, "role: client", "role: superuser", 1)
	for _, role := range []Role{RoleCoordinator, RoleOutbox, RoleWorkerEmbedding, RoleMigrate} {
		files := baseFS(invalid)
		delete(files, "/run/secrets/api_admin_token")
		delete(files, "/run/secrets/api_client_token")
		cfg, err := Load(LoadOptions{Role: role, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: files.read})
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if len(cfg.API.Principals) != 0 || cfg.API.ListenAddress != "" {
			t.Errorf("%s: api = %+v, want zero", role, cfg.API)
		}
	}
}

func TestAPIConfigRejectsInvalid(t *testing.T) {
	principals := "api:\n  principals:\n    - name: admin\n      role: admin\n      token_file: /run/secrets/api_admin_token\n"
	base := strings.Replace(validYAML, "api:\n  principals:\n    - name: admin\n      role: admin\n      token_file: /run/secrets/api_admin_token\n    - name: client_a\n      role: client\n      token_file: /run/secrets/api_client_token\n", "", 1)
	if base == validYAML {
		t.Fatal("test fixture changed")
	}
	bad := []struct {
		name, api string
		files     fakeFS
		env       fakeEnv
		want      string
	}{
		{"no principals", "api:\n  listen_address: 127.0.0.1:8080\n", nil, nil, "api.principals must list"},
		{"bad listen", principals + "  listen_address: localhost\n", nil, nil, "api.listen_address"},
		{"bad port", principals + "  listen_address: 127.0.0.1:99999\n", nil, nil, "api.listen_address"},
		{"bad role", strings.Replace(principals, "role: admin", "role: root", 1), nil, nil, "must be client or admin"},
		{"bad name", strings.Replace(principals, "name: admin", "name: Admin-1", 1), nil, nil, "api.principals[0].name"},
		{"duplicate name", principals + "    - name: admin\n      role: client\n      token_file: /run/secrets/api_client_token\n", nil, nil, "duplicated"},
		{"shared token", principals + "    - name: other\n      role: client\n      token_file: /run/secrets/api_admin_token\n", nil, nil, "share a token"},
		{"missing token file", strings.Replace(principals, "/run/secrets/api_admin_token", "/missing", 1), nil, nil, "api.principals[0] (\"admin\") token: read file"},
		{"no token source", strings.Replace(principals, "      token_file: /run/secrets/api_admin_token\n", "", 1), nil, nil, "has no token"},
		{"multi-line token file path", strings.Replace(principals, "token_file: /run/secrets/api_admin_token", "token_file: \"/a\\nb\"", 1), nil, nil, "read file"},
		{"short token", principals, fakeFS{"/run/secrets/api_admin_token": "short"}, nil, "printable ASCII"},
		{"token with space", principals, fakeFS{"/run/secrets/api_admin_token": strings.Repeat("a", 20) + " " + strings.Repeat("b", 20)}, nil, "printable ASCII"},
		{"short inline token", strings.Replace(principals, "      token_file: /run/secrets/api_admin_token\n", "      token: abc\n", 1), nil, nil, "printable ASCII"},
		{"tls half", principals + "  tls:\n    cert_file: /run/tls/c.pem\n", nil, nil, "set together"},
		{"tls key only inline", principals + "  tls:\n    key: |\n      -----BEGIN X-----\n      AAAA\n      -----END X-----\n", nil, nil, "set together"},
		{"tls not pem", principals + "  tls:\n    cert: nope\n    key: nope\n", nil, nil, "api.tls.cert: value contains no PEM block"},
		{"tls mismatched", principals + "  tls:\n    cert_file: /run/tls/c.pem\n    key_file: /run/tls/other.key\n",
			fakeFS{"/run/tls/other.key": otherKey()}, nil, "api.tls: certificate/key pair"},
		{"empty env token", principals, nil, fakeEnv{"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN": ""}, "set but empty"},
		{"body too small", principals + "  max_body_bytes: 10\n", nil, nil, "api.max_body_bytes"},
		{"request timeout vs write", principals + "  request_timeout: 30s\n  write_timeout: 30s\n", nil, nil, "api.request_timeout"},
		{"read header > read", principals + "  read_header_timeout: 20s\n  read_timeout: 10s\n", nil, nil, "api.read_header_timeout"},
		{"page size", principals + "  max_page_size: 501\n", nil, nil, "api.max_page_size"},
		{"default > max", principals + "  default_page_size: 50\n  max_page_size: 10\n", nil, nil, "api.default_page_size"},
		{"sse poll", principals + "  sse:\n    poll_interval: 1ms\n", nil, nil, "api.sse.poll_interval"},
		{"sse duration", principals + "  sse:\n    max_duration: 1s\n", nil, nil, "api.sse.max_duration"},
		{"keepalive below poll", principals + "  sse:\n    poll_interval: 10s\n    keepalive_interval: 5s\n", nil, nil, "api.sse.keepalive_interval"},
		{"sse conns", principals + "  sse:\n    max_connections: 0\n", nil, nil, "api.sse.max_connections"},
		{"sse batch", principals + "  sse:\n    batch_size: 1001\n", nil, nil, "api.sse.batch_size"},
		{"bad env", principals, nil, fakeEnv{"BOOELUO_API_SSE_MAX_CONNECTIONS": "x"}, "BOOELUO_API_SSE_MAX_CONNECTIONS"},
		{"empty env token file", principals, nil, fakeEnv{"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE": ""}, "set but empty"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			files := baseFS(base + tc.api)
			for k, v := range tc.files {
				files[k] = v
			}
			env := tc.env
			if env == nil {
				env = fakeEnv{}
			}
			_, err := Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: files.read})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), testAdminToken) {
				t.Fatal("error leaks a token")
			}
		})
	}
}

// The Compose configuration loads for the api role with the environment
// compose.yaml (and the TLS overlay) passes.
func TestAPIComposeConfig(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) string {
		p := dir + "/" + name
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	env := fakeEnv{
		"BOOELUO_POSTGRES_PASSWORD_FILE":          write("pg", "test-only\n"),
		"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE":  write("admin", testAdminToken+"\n"),
		"BOOELUO_API_PRINCIPAL_CLIENT_TOKEN_FILE": write("client", testClientToken+"\n"),
		"BOOELUO_API_LISTEN_ADDRESS":              "0.0.0.0:8080",
		"BOOELUO_API_TLS_CERT_FILE":               write("api.pem", pemA().cert),
		"BOOELUO_API_TLS_KEY_FILE":                write("api.key", pemA().key),
	}
	cfg, err := Load(LoadOptions{Role: RoleAPI, Path: "../../../deploy/config/booeluo.compose.yaml", LookupEnv: env.lookup})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.API.ListenAddress != "0.0.0.0:8080" || len(cfg.API.Principals) != 2 || !cfg.API.TLS.Enabled() {
		t.Fatalf("api = %+v", cfg.API)
	}
}

// Copying a committed example token file can never yield a valid token.
func TestAPIExampleTokensAreInvalid(t *testing.T) {
	dir := t.TempDir()
	pg := dir + "/pg"
	if err := os.WriteFile(pg, []byte("test-only\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"api_admin_token.example", "api_client_token.example"} {
		example := "../../../deploy/secrets/" + name
		env := fakeEnv{
			"BOOELUO_POSTGRES_PASSWORD_FILE":          pg,
			"BOOELUO_API_PRINCIPAL_ADMIN_TOKEN_FILE":  example,
			"BOOELUO_API_PRINCIPAL_CLIENT_TOKEN_FILE": example,
		}
		_, err := Load(LoadOptions{Role: RoleAPI, Path: "../../../configs/booeluo.example.yaml", LookupEnv: env.lookup})
		if err == nil || !strings.Contains(err.Error(), "printable ASCII") {
			t.Fatalf("%s accepted as a token: %v", name, err)
		}
	}
}

func TestAPIUploadsConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil {
		t.Fatal(err)
	}
	u := cfg.API.Uploads
	if u.Enabled || u.StagingRoot != "" || u.MaxBytes != 16<<20 || u.MaxPixels != 4096*4096 || u.QuotaBytes != 1<<30 ||
		strings.Join(u.AllowedFormats, ",") != "png,jpeg,ppm" ||
		u.Cleanup != (APIStagingCleanupConfig{Interval: time.Minute, OrphanGrace: time.Hour, Retention: 24 * time.Hour,
			FailedUnsentRetention: 168 * time.Hour, BatchSize: 100}) {
		t.Fatalf("upload defaults = %+v", u)
	}
	if f, err := u.Formats(); err != nil || len(f) != 3 {
		t.Fatalf("formats = %v %v", f, err)
	}

	env := fakeEnv{
		"BOOELUO_API_UPLOADS_ENABLED":              "true",
		"BOOELUO_API_UPLOADS_STAGING_ROOT":         "/var/lib/booeluo/staging",
		"BOOELUO_API_UPLOADS_MAX_BYTES":            "1048576",
		"BOOELUO_API_UPLOADS_MAX_PIXELS":           "1000000",
		"BOOELUO_API_UPLOADS_ALLOWED_FORMATS":      "png, ppm",
		"BOOELUO_API_UPLOADS_QUOTA_BYTES":          "10485760",
		"BOOELUO_API_UPLOADS_CLEANUP_INTERVAL":     "30s",
		"BOOELUO_API_UPLOADS_CLEANUP_ORPHAN_GRACE": "15m",
		"BOOELUO_API_UPLOADS_CLEANUP_RETENTION":    "2h",
		"BOOELUO_API_UPLOADS_CLEANUP_BATCH_SIZE":   "10",

		"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "720h",
	}
	cfg, err = loadRole(t, RoleAPI, validYAML, env)
	if err != nil {
		t.Fatal(err)
	}
	u = cfg.API.Uploads
	if !u.Enabled || u.StagingRoot != "/var/lib/booeluo/staging" || u.MaxBytes != 1<<20 || u.MaxPixels != 1e6 ||
		strings.Join(u.AllowedFormats, ",") != "png,ppm" || u.QuotaBytes != 10<<20 ||
		u.Cleanup != (APIStagingCleanupConfig{Interval: 30 * time.Second, OrphanGrace: 15 * time.Minute, Retention: 2 * time.Hour,
			FailedUnsentRetention: 720 * time.Hour, BatchSize: 10}) {
		t.Fatalf("env overrides = %+v", u)
	}

	bad := map[string]string{
		"BOOELUO_API_UPLOADS_ENABLED":              "yes please",
		"BOOELUO_API_UPLOADS_ALLOWED_FORMATS":      "png,,ppm",
		"BOOELUO_API_UPLOADS_CLEANUP_ORPHAN_GRACE": "soon",

		"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "a week",
	}
	for k, v := range bad {
		if _, err := loadRole(t, RoleAPI, validYAML, fakeEnv{k: v}); err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("%s=%q: err = %v", k, v, err)
		}
	}

	invalid := []struct {
		env  fakeEnv
		want string
	}{
		{fakeEnv{"BOOELUO_API_UPLOADS_ENABLED": "true"}, "api.uploads.staging_root"},
		{fakeEnv{"BOOELUO_API_UPLOADS_ENABLED": "true", "BOOELUO_API_UPLOADS_STAGING_ROOT": "relative/dir"}, "api.uploads.staging_root"},
		{fakeEnv{"BOOELUO_API_UPLOADS_ENABLED": "true", "BOOELUO_API_UPLOADS_STAGING_ROOT": "/"}, "api.uploads.staging_root"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES": "10"}, "api.uploads.max_bytes"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES": "536870912"}, "api.uploads.max_bytes"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_PIXELS": "0"}, "api.uploads.max_pixels"},
		{fakeEnv{"BOOELUO_API_UPLOADS_QUOTA_BYTES": "1024"}, "api.uploads.quota_bytes"},
		{fakeEnv{"BOOELUO_API_UPLOADS_ALLOWED_FORMATS": "gif"}, "api.uploads.allowed_formats"},
		{fakeEnv{"BOOELUO_API_UPLOADS_ALLOWED_FORMATS": "png,png"}, "api.uploads.allowed_formats"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_INTERVAL": "100ms"}, "api.uploads.cleanup.interval"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_ORPHAN_GRACE": "5m"}, "api.uploads.cleanup.orphan_grace"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_RETENTION": "1s"}, "api.uploads.cleanup.retention"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_BATCH_SIZE": "1001"}, "api.uploads.cleanup.batch_size"},
		// failed_unsent_retention: never 0, at least retention, at most 8760h.
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "0"}, "api.uploads.cleanup.failed_unsent_retention"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "23h59m"}, "api.uploads.cleanup.failed_unsent_retention"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "8761h"}, "api.uploads.cleanup.failed_unsent_retention"},
		{fakeEnv{"BOOELUO_API_UPLOADS_CLEANUP_RETENTION": "200h"}, "api.uploads.cleanup.failed_unsent_retention"},
	}
	for _, c := range invalid {
		if _, err := loadRole(t, RoleAPI, validYAML, c.env); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: err = %v, want %s", c.env, err, c.want)
		}
	}
	// The bounds of failed_unsent_retention are inclusive.
	for _, c := range []fakeEnv{
		{"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "24h"},
		{"BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "8760h"},
		{"BOOELUO_API_UPLOADS_CLEANUP_RETENTION": "200h", "BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION": "200h"},
	} {
		if _, err := loadRole(t, RoleAPI, validYAML, c); err != nil {
			t.Errorf("%v: %v", c, err)
		}
	}
	// The grace period outlasts the longest possible upload.
	if MinAPICleanupOrphanGrace <= MaxAPIReadTimeout+MaxAPIRequestTimeout {
		t.Error("orphan grace may be shorter than an upload")
	}
	// Other roles ignore an invalid uploads section.
	if _, err := loadRole(t, RoleCoordinator, validYAML, fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES": "10"}); err != nil {
		t.Errorf("coordinator validated api.uploads: %v", err)
	}
}

// The shared Compose configuration configures both the api (uploads) and
// the worker (staging root): it loads for both roles and keeps the worker
// able to read every accepted upload. Shrinking the worker bound below the
// upload bound fails for both roles.
func TestComposeConfigUploadWorkerBound(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/config/booeluo.compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a, _ := testPEMs()
	files := fakeFS{"/etc/booeluo/config.yaml": string(raw),
		"/run/secrets/postgres_password": "pg-secret",
		"/run/secrets/nats_ca_crt":       a.cert,
		"/run/secrets/nats_client_crt":   a.cert,
		"/run/secrets/nats_client_key":   a.key,
		"/run/secrets/api_admin_token":   testAdminToken, "/run/secrets/api_client_token": testClientToken}
	load := func(role Role, env fakeEnv) (*Config, error) {
		return Load(LoadOptions{Role: role, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: files.read})
	}
	api, err := load(RoleAPI, fakeEnv{})
	if err != nil {
		t.Fatalf("api: %v", err)
	}
	wrk, err := load(RoleWorkerEmbedding, fakeEnv{})
	if err != nil {
		t.Fatalf("worker: %v", err)
	}
	if !api.API.Uploads.Enabled || wrk.Worker.StagingRoot == "" || wrk.Worker.StagingRoot != api.API.Uploads.StagingRoot ||
		wrk.Worker.MaxInputBytes < api.API.Uploads.MaxBytes {
		t.Fatalf("compose: uploads %+v, worker staging %q max_input_bytes %d", api.API.Uploads, wrk.Worker.StagingRoot, wrk.Worker.MaxInputBytes)
	}
	small := fakeEnv{"BOOELUO_WORKER_MAX_INPUT_BYTES": "1024"}
	for _, role := range []Role{RoleAPI, RoleWorkerEmbedding} {
		if _, err := load(role, small); err == nil || !strings.Contains(err.Error(), "api.uploads.max_bytes") {
			t.Errorf("%s with a too small worker bound: %v", role, err)
		}
	}
	// Other roles do not check it; uploads disabled lifts the rule.
	if _, err := load(RoleCoordinator, small); err != nil {
		t.Errorf("coordinator: %v", err)
	}
	small["BOOELUO_API_UPLOADS_ENABLED"] = "false"
	if _, err := load(RoleWorkerEmbedding, small); err != nil {
		t.Errorf("uploads disabled: %v", err)
	}
}

func pemA() testPEMPair { a, _ := testPEMs(); return a }
func otherKey() string  { _, b := testPEMs(); return b.key }

// Per-principal staging bounds and the metadata refresh cooldown: derived
// defaults, environment bindings and bounds.
func TestAPIPrincipalQuotaAndRefreshCooldown(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil {
		t.Fatal(err)
	}
	u := cfg.API.Uploads
	if u.MaxBytesPerPrincipal != 0 || u.PrincipalMaxBytes() != (1<<30)/4 || u.MaxFilesPerPrincipal != 0 ||
		u.PrincipalMaxFiles() != DefaultAPIUploadMaxFilesPerPrincipal || cfg.API.MetadataRefreshMinInterval != time.Minute {
		t.Fatalf("defaults = %+v, refresh %s", u, cfg.API.MetadataRefreshMinInterval)
	}
	// The derived share never drops below one upload.
	if small := (APIUploadsConfig{MaxBytes: 1 << 20, QuotaBytes: 2 << 20}); small.PrincipalMaxBytes() != 1<<20 {
		t.Fatalf("derived share = %d", small.PrincipalMaxBytes())
	}
	cfg, err = loadRole(t, RoleAPI, validYAML, fakeEnv{
		"BOOELUO_API_UPLOADS_MAX_BYTES_PER_PRINCIPAL": "33554432",
		"BOOELUO_API_UPLOADS_MAX_FILES_PER_PRINCIPAL": "50",
		"BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL":   "0s",
	})
	if err != nil {
		t.Fatal(err)
	}
	if u := cfg.API.Uploads; u.PrincipalMaxBytes() != 32<<20 || u.PrincipalMaxFiles() != 50 || cfg.API.MetadataRefreshMinInterval != 0 {
		t.Fatalf("env = %+v, refresh %s", u, cfg.API.MetadataRefreshMinInterval)
	}
	for _, c := range []struct {
		env  fakeEnv
		want string
	}{
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES_PER_PRINCIPAL": "1024"}, "api.uploads.max_bytes_per_principal"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES_PER_PRINCIPAL": "2147483648"}, "api.uploads.max_bytes_per_principal"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_BYTES_PER_PRINCIPAL": "-1"}, "api.uploads.max_bytes_per_principal"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_FILES_PER_PRINCIPAL": "-1"}, "api.uploads.max_files_per_principal"},
		{fakeEnv{"BOOELUO_API_UPLOADS_MAX_FILES_PER_PRINCIPAL": "2000000"}, "api.uploads.max_files_per_principal"},
		{fakeEnv{"BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL": "25h"}, "api.metadata_refresh_min_interval"},
		{fakeEnv{"BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL": "-1s"}, "api.metadata_refresh_min_interval"},
		{fakeEnv{"BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL": "soon"}, "BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL"},
	} {
		if _, err := loadRole(t, RoleAPI, validYAML, c.env); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: err = %v, want %s", c.env, err, c.want)
		}
	}
}
