package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// EnvPrefix is the prefix of every environment variable read by Load.
const EnvPrefix = "BOOELUO_"

// Size limits for files read during loading.
const (
	maxConfigFileBytes = 1 << 20 // 1 MiB
	maxSecretFileBytes = secrets.MaxLineBytes
)

// LoadOptions controls Load. Zero-valued function fields default to the
// process environment and file system.
type LoadOptions struct {
	// Role is the role of the calling binary. Required.
	Role Role
	// Path is the YAML configuration file. Required.
	Path string
	// LookupEnv defaults to os.LookupEnv.
	LookupEnv func(string) (string, bool)
	// ReadFile reads the configuration file and the files named by *_file
	// settings. Defaults to a reader of regular files with size limits
	// enforced by Load. Secret and TLS directories are always read from the
	// file system (confined, see secrets.ReadDirKey).
	ReadFile func(string) ([]byte, error)
	// AlsoRequire lists dependencies to resolve and validate in addition to
	// the role's own, for an invocation that explicitly needs them (for
	// example `migrate -provision-nats`). Without it the role's
	// dependencies are unchanged.
	AlsoRequire []Dependency
}

// Load reads, overrides, resolves secrets for and validates the configuration.
// Errors never include secret values.
func Load(opts LoadOptions) (*Config, error) {
	if opts.LookupEnv == nil {
		opts.LookupEnv = os.LookupEnv
	}
	if opts.ReadFile == nil {
		opts.ReadFile = readFileLimited
	}
	if opts.Path == "" {
		return nil, errors.New("config: path is required")
	}

	raw, err := opts.ReadFile(opts.Path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", opts.Path, err)
	}
	if len(raw) > maxConfigFileBytes {
		return nil, fmt.Errorf("config: %s exceeds %d bytes", opts.Path, maxConfigFileBytes)
	}

	cfg := defaults()
	if err := decodeStrict(raw, &cfg); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", opts.Path, err)
	}
	cfg.Role = opts.Role
	if !cfg.Role.Valid() {
		return nil, fmt.Errorf("config: role %q is not a known role", cfg.Role)
	}
	for _, d := range opts.AlsoRequire {
		if d != DependencyPostgres && d != DependencyNATS && d != DependencyBooru {
			return nil, fmt.Errorf("config: unknown dependency %q", d)
		}
	}
	cfg.extra = append([]Dependency(nil), opts.AlsoRequire...)

	if err := applyEnv(&cfg, opts.LookupEnv); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	applyBackendDefaults(&cfg)
	explicit, err := explicitPostgres(raw, opts.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", opts.Path, err)
	}
	// booru.postgres belongs to the deployment layer (ResolveBooruPostgres):
	// only its shape is checked here; its environment variables and secret
	// sources are never looked up or read by any role.
	cfg.overrideErrs = append(cfg.overrideErrs, validateBooruShape(cfg.Booru.Postgres, explicit.modules[booruPostgresPath])...)
	res := &secrets.Resolver{ReadFile: opts.ReadFile, LookupEnv: opts.LookupEnv}
	err = resolveSecrets(&cfg, res, explicit, opts.LookupEnv)
	cfg.warnings = res.Warnings()
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	// Module overrides are merged into cfg.Postgres (see
	// resolveRolePostgres); the declared blocks are dropped so cfg.Postgres
	// is the only PostgreSQL setting a role can use.
	cfg.API.Postgres, cfg.Coordinator.Postgres, cfg.Outbox.Postgres = PostgresOverride{}, PostgresOverride{}, PostgresOverride{}
	// The Booru client settings survive only for a role that requires
	// them; the native database blocks never do.
	cfg.BooruConfigured = cfg.Booru.Enabled
	booruClient := BooruConfig{}
	if cfg.Requires(DependencyBooru) {
		booruClient = cfg.Booru
		booruClient.Postgres, booruClient.Migration = PostgresOverride{}, BooruMigrationConfig{}
		err := resolveBooruClient(&booruClient, res, opts.LookupEnv)
		cfg.warnings = res.Warnings()
		if err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
	}
	cfg.Embedding, cfg.Booru = EmbeddingConfig{}, booruClient
	// Cross-role rules are checked while both sections are still present
	// (a shared file such as the Compose configuration holds both).
	cfg.crossRole = crossRoleErrors(&cfg)
	// Drop sections the role does not require so that an unvalidated
	// dependency can never be used by the role.
	if !cfg.Requires(DependencyPostgres) {
		cfg.Postgres = PostgresConfig{}
		cfg.postgresSources, cfg.postgresModule = nil, ""
	}
	if !cfg.Requires(DependencyNATS) {
		cfg.NATS = NATSConfig{}
	}
	dropUnresolvedBackends(&cfg)
	if cfg.Role != RoleOutbox {
		cfg.Outbox = OutboxConfig{}
	}
	if cfg.Role != RoleCoordinator {
		cfg.Coordinator = CoordinatorConfig{}
	}
	if cfg.Role != RoleWorkerEmbedding {
		cfg.Worker = WorkerConfig{}
	}
	if cfg.Role != RoleWorkerIngestion {
		cfg.Ingestion = IngestionConfig{}
	} else {
		cfg.Ingestion.Postgres = PostgresOverride{}
	}
	if cfg.Role != RoleWorkerMetadata {
		cfg.Metadata = MetadataConfig{}
	} else {
		cfg.Metadata.Postgres = PostgresOverride{}
	}
	if cfg.Role != RoleWorkerIngestion && cfg.Role != RoleWorkerAttributes {
		cfg.Security = SecurityConfig{}
	}
	if cfg.Role != RoleWorkerAttributes {
		cfg.Attributes = AttributesConfig{}
	} else {
		cfg.Attributes.Postgres = PostgresOverride{}
	}
	if !cfg.Role.usesProviders() {
		cfg.Providers = ProvidersConfig{}
	}
	if cfg.Role != RoleWorkerVision {
		cfg.Vision = VisionConfig{}
	}
	if !cfg.Role.usesS5() {
		cfg.Writeback, cfg.Lifecycle = WritebackConfig{}, LifecycleConfig{}
	}
	if cfg.Role != RoleAPI {
		cfg.API = APIConfig{}
	}
	switch {
	case !cfg.Role.writesHeartbeat():
		cfg.Health = HealthConfig{}
	case !cfg.Role.usesHealthListener():
		cfg.Health.ListenAddress = ""
	}
	if cfg.Health.StaleAfter == 0 {
		cfg.Health.StaleAfter = 3 * cfg.Health.HeartbeatInterval
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config: invalid configuration:\n%w", err)
	}
	return &cfg, nil
}

// decodeStrict decodes exactly one YAML document and rejects unknown keys.
func decodeStrict(raw []byte, cfg *Config) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return errors.New("file is empty")
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("multiple YAML documents are not allowed")
	}
	return nil
}

type envBinding struct {
	name string
	set  func(string) error
}

func applyEnv(cfg *Config, lookup func(string) (string, bool)) error {
	str := func(dst *string) func(string) error {
		return func(v string) error { *dst = v; return nil }
	}
	integer := func(dst *int) func(string) error {
		return func(v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return errors.New("must be an integer")
			}
			*dst = n
			return nil
		}
	}
	integer64 := func(dst *int64) func(string) error {
		return func(v string) error {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return errors.New("must be an integer")
			}
			*dst = n
			return nil
		}
	}
	boolean := func(dst *bool) func(string) error {
		return func(v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return errors.New("must be true or false")
			}
			*dst = b
			return nil
		}
	}
	list := func(dst *[]string) func(string) error {
		return func(v string) error {
			var out []string
			for _, item := range strings.Split(v, ",") {
				item = strings.TrimSpace(item)
				if item == "" {
					return errors.New("must be a comma-separated list without empty items")
				}
				out = append(out, item)
			}
			*dst = out
			return nil
		}
	}
	duration := func(dst *time.Duration) func(string) error {
		return func(v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return errors.New("must be a Go duration such as 30s")
			}
			*dst = d
			return nil
		}
	}

	bindings := []envBinding{
		{"LOG_LEVEL", str(&cfg.Log.Level)},
		{"LOG_FORMAT", str(&cfg.Log.Format)},
		{"SHUTDOWN_TIMEOUT", duration(&cfg.Shutdown.Timeout)},
		{"HEALTH_LISTEN_ADDRESS", str(&cfg.Health.ListenAddress)},
		{"HEALTH_HEARTBEAT_INTERVAL", duration(&cfg.Health.HeartbeatInterval)},
		{"HEALTH_STALE_AFTER", duration(&cfg.Health.StaleAfter)},
		{"HEALTH_RETENTION", duration(&cfg.Health.Retention)},
		{"HEALTH_INSTANCE_LABEL", str(&cfg.Health.InstanceLabel)},
		{"POSTGRES_HOST", str(&cfg.Postgres.Host)},
		{"POSTGRES_PORT", integer(&cfg.Postgres.Port)},
		{"POSTGRES_DATABASE", str(&cfg.Postgres.Database)},
		{"POSTGRES_USER", str(&cfg.Postgres.User)},
		{"POSTGRES_SCHEMA", str(&cfg.Postgres.Schema)},
		{"POSTGRES_SSLMODE", str(&cfg.Postgres.SSLMode)},
		{"POSTGRES_SSLROOTCERT", str(&cfg.Postgres.SSLRootCert)},
		{"POSTGRES_SSLCERT", str(&cfg.Postgres.SSLCert)},
		{"POSTGRES_SSLKEY", str(&cfg.Postgres.SSLKey)},
		{"POSTGRES_MAX_CONNS", integer(&cfg.Postgres.MaxConns)},
		{"POSTGRES_TLS_DIR", str(&cfg.Postgres.TLSDir)},
		{"POSTGRES_CNPG_SECRET_DIR", str(&cfg.Postgres.CNPGSecretDir)},
		{"POSTGRES_PASSWORD_FILE", str(&cfg.Postgres.PasswordFile)},
		{"NATS_URL", str(&cfg.NATS.URL)},
		{"NATS_USER", str(&cfg.NATS.User)},
		{"NATS_PASSWORD_FILE", str(&cfg.NATS.PasswordFile)},
		{"NATS_TLS_CA_FILE", str(&cfg.NATS.TLS.CAFile)},
		{"NATS_TLS_CERT_FILE", str(&cfg.NATS.TLS.CertFile)},
		{"NATS_TLS_KEY_FILE", str(&cfg.NATS.TLS.KeyFile)},
		{"NATS_TLS_DIR", str(&cfg.NATS.TLS.Dir)},
		{"NATS_TLS_SERVER_NAME", str(&cfg.NATS.TLS.ServerName)},
		{"NATS_CONNECT_TIMEOUT", duration(&cfg.NATS.ConnectTimeout)},
		{"NATS_RECONNECT_WAIT", duration(&cfg.NATS.ReconnectWait)},
		{"NATS_MAX_RECONNECTS", integer(&cfg.NATS.MaxReconnects)},
		{"OUTBOX_BATCH_SIZE", integer(&cfg.Outbox.BatchSize)},
		{"OUTBOX_POLL_INTERVAL", duration(&cfg.Outbox.PollInterval)},
		{"OUTBOX_PUBLISH_TIMEOUT", duration(&cfg.Outbox.PublishTimeout)},
		{"OUTBOX_CLAIM_TTL", duration(&cfg.Outbox.ClaimTTL)},
		{"OUTBOX_MAX_ATTEMPTS", integer(&cfg.Outbox.MaxAttempts)},
		{"OUTBOX_BACKOFF_BASE", duration(&cfg.Outbox.BackoffBase)},
		{"OUTBOX_BACKOFF_MAX", duration(&cfg.Outbox.BackoffMax)},
		{"COORDINATOR_POLL_INTERVAL", duration(&cfg.Coordinator.PollInterval)},
		{"COORDINATOR_BATCH_SIZE", integer(&cfg.Coordinator.BatchSize)},
		{"COORDINATOR_RECLAIM_BATCH_SIZE", integer(&cfg.Coordinator.ReclaimBatchSize)},
		{"COORDINATOR_STALE_DISPATCH_AFTER", duration(&cfg.Coordinator.StaleDispatchAfter)},
		{"COORDINATOR_MAX_REDISPATCHES", integer(&cfg.Coordinator.MaxRedispatches)},
		{"COORDINATOR_RETRY_BACKOFF_BASE", duration(&cfg.Coordinator.RetryBackoffBase)},
		{"COORDINATOR_RETRY_BACKOFF_MAX", duration(&cfg.Coordinator.RetryBackoffMax)},
		{"WORKER_CONCURRENCY", integer(&cfg.Worker.Concurrency)},
		{"WORKER_LEASE_DURATION", duration(&cfg.Worker.LeaseDuration)},
		{"WORKER_RENEW_INTERVAL", duration(&cfg.Worker.RenewInterval)},
		{"WORKER_HANDLER_TIMEOUT", duration(&cfg.Worker.HandlerTimeout)},
		{"WORKER_STORE_TIMEOUT", duration(&cfg.Worker.StoreTimeout)},
		{"WORKER_FETCH_MAX_WAIT", duration(&cfg.Worker.FetchMaxWait)},
		{"WORKER_NAK_DELAY", duration(&cfg.Worker.NakDelay)},
		{"WORKER_DRAIN_DEADLINE", duration(&cfg.Worker.DrainDeadline)},
		{"WORKER_RETRY_BACKOFF_BASE", duration(&cfg.Worker.RetryBackoffBase)},
		{"WORKER_RETRY_BACKOFF_MAX", duration(&cfg.Worker.RetryBackoffMax)},
		{"WORKER_FIXTURE_ROOT", str(&cfg.Worker.FixtureRoot)},
		{"WORKER_STAGING_ROOT", str(&cfg.Worker.StagingRoot)},
		{"WORKER_MAX_INPUT_BYTES", integer64(&cfg.Worker.MaxInputBytes)},
		{"API_LISTEN_ADDRESS", str(&cfg.API.ListenAddress)},
		{"API_RATE_LIMIT_RPM", integer(&cfg.API.RateLimitRPM)},
		{"API_TLS_CERT_FILE", str(&cfg.API.TLS.CertFile)},
		{"API_TLS_KEY_FILE", str(&cfg.API.TLS.KeyFile)},
		{"API_TLS_CLIENT_CA_FILE", str(&cfg.API.TLS.ClientCAFile)},
		{"API_TLS_REQUIRE_CLIENT_CERT", boolean(&cfg.API.TLS.RequireClientCert)},
		{"API_TLS_HEALTHCHECK_CERT_FILE", str(&cfg.API.TLS.HealthcheckCertFile)},
		{"API_TLS_HEALTHCHECK_KEY_FILE", str(&cfg.API.TLS.HealthcheckKeyFile)},
		{"API_TLS_DIR", str(&cfg.API.TLS.Dir)},
		{"API_MAX_BODY_BYTES", integer64(&cfg.API.MaxBodyBytes)},
		{"API_READ_HEADER_TIMEOUT", duration(&cfg.API.ReadHeaderTimeout)},
		{"API_READ_TIMEOUT", duration(&cfg.API.ReadTimeout)},
		{"API_WRITE_TIMEOUT", duration(&cfg.API.WriteTimeout)},
		{"API_IDLE_TIMEOUT", duration(&cfg.API.IdleTimeout)},
		{"API_REQUEST_TIMEOUT", duration(&cfg.API.RequestTimeout)},
		{"API_DEFAULT_PAGE_SIZE", integer(&cfg.API.DefaultPageSize)},
		{"API_MAX_PAGE_SIZE", integer(&cfg.API.MaxPageSize)},
		{"API_SSE_POLL_INTERVAL", duration(&cfg.API.SSE.PollInterval)},
		{"API_SSE_KEEPALIVE_INTERVAL", duration(&cfg.API.SSE.KeepaliveInterval)},
		{"API_SSE_MAX_DURATION", duration(&cfg.API.SSE.MaxDuration)},
		{"API_SSE_MAX_CONNECTIONS", integer(&cfg.API.SSE.MaxConnections)},
		{"API_SSE_BATCH_SIZE", integer(&cfg.API.SSE.BatchSize)},
		{"API_UPLOADS_ENABLED", boolean(&cfg.API.Uploads.Enabled)},
		{"API_UPLOADS_STAGING_ROOT", str(&cfg.API.Uploads.StagingRoot)},
		{"API_UPLOADS_MAX_BYTES", integer64(&cfg.API.Uploads.MaxBytes)},
		{"API_UPLOADS_MAX_PIXELS", integer64(&cfg.API.Uploads.MaxPixels)},
		{"API_UPLOADS_ALLOWED_FORMATS", list(&cfg.API.Uploads.AllowedFormats)},
		{"API_UPLOADS_QUOTA_BYTES", integer64(&cfg.API.Uploads.QuotaBytes)},
		{"API_UPLOADS_MAX_BYTES_PER_PRINCIPAL", integer64(&cfg.API.Uploads.MaxBytesPerPrincipal)},
		{"API_UPLOADS_MAX_FILES_PER_PRINCIPAL", integer(&cfg.API.Uploads.MaxFilesPerPrincipal)},
		{"API_UPLOADS_CLEANUP_INTERVAL", duration(&cfg.API.Uploads.Cleanup.Interval)},
		{"API_UPLOADS_CLEANUP_ORPHAN_GRACE", duration(&cfg.API.Uploads.Cleanup.OrphanGrace)},
		{"API_UPLOADS_CLEANUP_RETENTION", duration(&cfg.API.Uploads.Cleanup.Retention)},
		{"API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION", duration(&cfg.API.Uploads.Cleanup.FailedUnsentRetention)},
		{"API_UPLOADS_CLEANUP_BATCH_SIZE", integer(&cfg.API.Uploads.Cleanup.BatchSize)},
	}
	// BOOELUO_INGESTION_* (worker-ingestion; config_ingestion.go).
	bindings = append(bindings, ingestionEnvBindings(&cfg.Ingestion)...)
	// BOOELUO_METADATA_* (worker-metadata; config_metadata.go).
	bindings = append(bindings, metadataEnvBindings(&cfg.Metadata)...)
	// BOOELUO_SECURITY_CLAMAV_ADDRESS, BOOELUO_ATTRIBUTES_ARTIFACT_ROOT
	// (config_security.go).
	bindings = append(bindings,
		envBinding{"SECURITY_CLAMAV_ADDRESS", func(v string) error { cfg.Security.ClamAV.Address = v; return nil }},
		envBinding{"ATTRIBUTES_ARTIFACT_ROOT", func(v string) error { cfg.Attributes.ArtifactRoot = v; return nil }},
		envBinding{"PROVIDERS_ENABLED", func(v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return errors.New("must be true or false")
			}
			cfg.Providers.Enabled = &b
			return nil
		}},
		envBinding{"PROVIDERS_MANAGED_ENABLED",func(v string)error{b,err:=strconv.ParseBool(v);if err!=nil{return errors.New("must be true or false")};cfg.Providers.Managed.Enabled=b;return nil}},
		envBinding{"PROVIDERS_MANAGED_CREDENTIAL_KEY_FILE",str(&cfg.Providers.Managed.CredentialKeyFile)},
		envBinding{"PROVIDERS_CONFIG_FILE", func(v string) error { cfg.Providers.ConfigFile = v; return nil }},
		envBinding{"PROVIDERS_SECRETS_DIR", func(v string) error { cfg.Providers.SecretsDir = v; return nil }},
		envBinding{"PROVIDERS_ARTIFACT_ROOT", func(v string) error { cfg.Providers.ArtifactRoot = v; return nil }},
		envBinding{"PROVIDERS_LEDGER_SCRIPT", func(v string) error { cfg.Providers.Ledger.Script = v; return nil }},
		envBinding{"PROVIDERS_LEDGER_DIR", func(v string) error { cfg.Providers.Ledger.Dir = v; return nil }})
	// BOOELUO_API_UPLOADS_DEFAULT_PLAN, _CLEANUP_RELEASE_TRANSFORMED
	// (config_api.go).
	bindings = append(bindings, uploadsStorageEnv(&cfg.API.Uploads)...)
	bindings = append(bindings, federationEnv(&cfg.Federation)...)
	bindings = append(bindings, envBinding{"API_METADATA_STALE_AFTER", duration(&cfg.API.MetadataStaleAfter)},
		envBinding{"API_METADATA_REFRESH_MIN_INTERVAL", duration(&cfg.API.MetadataRefreshMinInterval)})
	// Token file of each principal declared in the file (the principal
	// list itself is configured in YAML only).
	for i := range cfg.API.Principals {
		p := &cfg.API.Principals[i]
		if principalNameRe.MatchString(p.Name) {
			bindings = append(bindings, envBinding{principalEnvName(p.Name), str(&p.TokenFile)})
		}
	}

	var errs []error
	for _, b := range bindings {
		name := EnvPrefix + b.name
		v, ok := lookup(name)
		if !ok {
			continue
		}
		// Managed-only Compose deliberately clears the inherited provider
		// file and (when unconfigured, or in migrate) the master-key path.
		// The managed switch has already been bound above. Preserve strict
		// empty-value rejection for legacy mode and every other setting.
		allowEmpty := cfg.Providers.Managed.Enabled &&
			(b.name == "PROVIDERS_CONFIG_FILE" || b.name == "PROVIDERS_MANAGED_CREDENTIAL_KEY_FILE")
		if v == "" && !allowEmpty {
			errs = append(errs, fmt.Errorf("%s is set but empty", name))
			continue
		}
		if err := b.set(v); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// Environment variables of secret values given directly (without prefix).
// File paths and directories are ordinary settings bound in applyEnv.
const (
	envPostgresPassword = "POSTGRES_PASSWORD"
	envNATSPassword     = "NATS_PASSWORD"
)

// postgresExplicit records which connection settings the YAML file or the
// environment set explicitly; a CloudNativePG secret directory fills only
// the others. yaml holds the keys present in the top-level postgres block
// and modules those of each <module>.postgres block (by path, e.g.
// "api.postgres"; a key with a null value is present).
type postgresExplicit struct {
	host, port, database, user bool

	yaml    map[string]bool
	modules map[string]map[string]bool
}

// explicitPostgres inspects the raw YAML (already validated by
// decodeStrict) and the environment for explicitly configured PostgreSQL
// connection settings.
func explicitPostgres(raw []byte, lookup func(string) (string, bool)) (postgresExplicit, error) {
	type module struct {
		Postgres map[string]any `yaml:"postgres"`
	}
	var probe struct {
		Postgres    map[string]any `yaml:"postgres"`
		API         module         `yaml:"api"`
		Coordinator module         `yaml:"coordinator"`
		Outbox      module         `yaml:"outbox"`
		Embedding   module         `yaml:"embedding"`
		Ingestion   module         `yaml:"ingestion"`
		Metadata    module         `yaml:"metadata"`
		Attributes  module         `yaml:"attributes"`
		Vision      module         `yaml:"vision"`
		Booru       module         `yaml:"booru"`
	}
	if err := yaml.Unmarshal(raw, &probe); err != nil {
		return postgresExplicit{}, err
	}
	has := func(key, env string) bool {
		if _, ok := probe.Postgres[key]; ok {
			return true
		}
		_, ok := lookup(EnvPrefix + env)
		return ok
	}
	keys := func(m map[string]any) map[string]bool {
		out := make(map[string]bool, len(m))
		for k := range m {
			out[k] = true
		}
		return out
	}
	return postgresExplicit{
		host: has("host", "POSTGRES_HOST"), port: has("port", "POSTGRES_PORT"),
		database: has("database", "POSTGRES_DATABASE"), user: has("user", "POSTGRES_USER"),
		yaml: keys(probe.Postgres),
		modules: map[string]map[string]bool{
			"api.postgres": keys(probe.API.Postgres), "coordinator.postgres": keys(probe.Coordinator.Postgres),
			"outbox.postgres": keys(probe.Outbox.Postgres), "embedding.postgres": keys(probe.Embedding.Postgres),
			"ingestion.postgres":  keys(probe.Ingestion.Postgres),
			"metadata.postgres":   keys(probe.Metadata.Postgres),
			"attributes.postgres": keys(probe.Attributes.Postgres),
			"vision.postgres":     keys(probe.Vision.Postgres),
			booruPostgresPath:     keys(probe.Booru.Postgres),
		},
	}, nil
}

// resolveSecrets resolves only the secrets of dependencies the role requires,
// so a role never needs (or reads) credentials for services it does not use.
// Every secret is resolved by package secrets: file > directory key > direct
// value, environment over YAML within each kind.
func resolveSecrets(cfg *Config, r *secrets.Resolver, explicit postgresExplicit, lookup func(string) (string, bool)) error {
	if cfg.Requires(DependencyPostgres) {
		if err := resolveRolePostgres(cfg, r, explicit, lookup); err != nil {
			return err
		}
	}
	if cfg.Requires(DependencyNATS) {
		if err := resolveNATSBackends(cfg, r, func() error { return resolveDefaultNATS(cfg, r) }); err != nil {
			return err
		}
	}
	if cfg.Role == RoleAPI {
		if err := resolveAPITokens(cfg, r); err != nil {
			return err
		}
	}
	return nil
}

// resolveDefaultNATS resolves the top-level nats section (backend
// "default").
func resolveDefaultNATS(cfg *Config, r *secrets.Resolver) error {
	{
		n := &cfg.NATS
		pw, err := r.Resolve(secrets.Source{Name: "nats.password", Value: n.Password, Env: EnvPrefix + envNATSPassword,
			File: n.PasswordFile}, secrets.ModeLine)
		if err != nil {
			return err
		}
		n.Password = pw
		t := &n.TLS
		m, err := resolveTLS(r, "nats.tls", t.Dir,
			tlsItem{name: "nats.tls.ca", file: t.CAFile, value: t.CA, env: "NATS_TLS_CA", dirKey: secrets.TLSKeyCA},
			tlsItem{name: "nats.tls.cert", file: t.CertFile, value: t.Cert, env: "NATS_TLS_CERT", dirKey: secrets.TLSKeyCert},
			tlsItem{name: "nats.tls.key", file: t.KeyFile, value: t.Key, env: "NATS_TLS_KEY", dirKey: secrets.TLSKeyKey})
		if err != nil {
			return err
		}
		t.Material = m
	}
	return nil
}

// postgresFilled records which settings of the top-level baseline a
// CloudNativePG-style secret directory supplied (for provenance).
type postgresFilled struct{ host, port, database, user, password bool }

// resolvePostgres resolves the password and TLS material of the top-level
// baseline and applies a CloudNativePG-style secret directory. Precedence
// for each connection setting: environment > YAML > secret directory >
// default; for the password: password_file > password (environment over
// YAML in each) > secret directory.
//
// withCred and withTLS select the setting groups to resolve: a module
// override that replaces a group (see PostgresOverride) passes false, and
// then no source of that group (file, directory, environment variable) is
// read. A role without an override resolves both groups, exactly as before
// module overrides existed.
func resolvePostgres(p *PostgresConfig, r *secrets.Resolver, explicit postgresExplicit, withCred, withTLS bool) (postgresFilled, error) {
	var filled postgresFilled
	if withCred {
		pw, err := r.Resolve(secrets.Source{Name: "postgres.password", Value: p.Password, Env: EnvPrefix + envPostgresPassword,
			File: p.PasswordFile}, secrets.ModeLine)
		if err != nil {
			return filled, err
		}
		p.Password = pw
		if p.CNPGSecretDir != "" {
			app, err := secrets.ReadCNPGAppSecret(p.CNPGSecretDir)
			if err != nil {
				return filled, fmt.Errorf("postgres.cnpg_secret_dir: %w", err)
			}
			if !explicit.host && app.Host != "" {
				p.Host, filled.host = app.Host, true
			}
			if !explicit.port && app.Port != 0 {
				p.Port, filled.port = app.Port, true
			}
			if !explicit.database && app.DBName != "" {
				p.Database, filled.database = app.DBName, true
			}
			if !explicit.user {
				p.User, filled.user = app.Username, true
			}
			if p.Password.Empty() {
				p.Password, filled.password = app.Password, true
			}
		}
	}
	if withTLS {
		m, err := resolveTLS(r, "postgres TLS", p.TLSDir,
			tlsItem{name: "postgres.sslrootcert", file: p.SSLRootCert, value: p.SSLRootCertPEM, env: "POSTGRES_SSLROOTCERT_PEM", dirKey: secrets.TLSKeyCA},
			tlsItem{name: "postgres.sslcert", file: p.SSLCert, value: p.SSLCertPEM, env: "POSTGRES_SSLCERT_PEM", dirKey: secrets.TLSKeyCert},
			tlsItem{name: "postgres.sslkey", file: p.SSLKey, value: p.SSLKeyPEM, env: "POSTGRES_SSLKEY_PEM", dirKey: secrets.TLSKeyKey})
		if err != nil {
			return filled, err
		}
		p.TLS = m
	}
	return filled, nil
}

// readFileLimited reads a regular file (never blocking on a FIFO or
// device) of at most maxConfigFileBytes, the largest file Load reads (PEM
// material is bounded by the same 1 MiB in package secrets).
func readFileLimited(path string) ([]byte, error) {
	return secrets.ReadFileLimited(path, maxConfigFileBytes)
}
