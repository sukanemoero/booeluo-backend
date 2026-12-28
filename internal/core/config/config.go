// Package config loads and validates the shared runtime configuration of
// booeluo processing roles.
//
// Configuration is read from a YAML file, then selectively overridden by
// BOOELUO_* environment variables. Every secret (passwords, API tokens, TLS
// keys and certificates) accepts a direct value (YAML key or environment
// variable) and a file (*_file YAML key or *_FILE variable); TLS material
// also a TLS directory (tls.crt, tls.key, ca.crt) and the PostgreSQL
// credentials a CloudNativePG-style secret directory. A configured file wins
// over a direct value (a warning naming the setting is recorded, see
// Config.Warnings); files are the recommended source. Resolution is done by
// package secrets.
//
// The resulting Config is validated as a whole; any invalid value causes Load
// to fail so that a process never starts with a partially valid configuration.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Role identifies the long-running or one-shot process a binary implements.
// It is supplied by the composition root (cmd/*), not by the config file.
type Role string

// Known processing roles. Roles are declared here so the configuration can be
// validated per role; their binaries are added by later branches.
const (
	RoleAPI             Role = "api"
	RoleCoordinator     Role = "coordinator"
	RoleOutbox          Role = "outbox"
	RoleWorkerEmbedding Role = "worker-embedding"
	// RoleWorkerIngestion uploads staged_upload inputs to the Booru (P1
	// storage plan) and verifies them.
	RoleWorkerIngestion Role = "worker-ingestion"
	// RoleWorkerMetadata reads source metadata of stored posts through the
	// Booru API (P1 storage plan v2 and metadata refresh).
	RoleWorkerMetadata Role = "worker-metadata"
	RoleMigrate        Role = "migrate"
	// RoleWorkerAttributes measures objective image attributes of stored
	// revisions (S2 security-image; config_security.go).
	RoleWorkerAttributes Role = "worker-attributes"
)

// Valid reports whether r is a known role.
func (r Role) Valid() bool {
	switch r {
	case RoleAPI, RoleCoordinator, RoleOutbox, RoleWorkerEmbedding, RoleWorkerIngestion, RoleWorkerMetadata, RoleMigrate,
		RoleWorkerAttributes, RoleWorkerVision:
		return true
	}
	return false
}

// Dependency is an external infrastructure dependency a role may require.
type Dependency string

// Infrastructure dependencies validated by this package.
const (
	DependencyPostgres Dependency = "postgres"
	DependencyNATS     Dependency = "nats"
	// DependencyBooru is the Booru HTTP client (booru.* except the native
	// database blocks). No P0 role requires it; roles that talk to the
	// Booru (and tools via LoadOptions.AlsoRequire) do.
	DependencyBooru Dependency = "booru"
)

// roleDependencies lists, per role, the infrastructure it requires. Only these
// sections are resolved and validated; there is no global mandatory
// dependency. Feature branches extend a role's entry only when its code needs
// the dependency.
//
//   - api: PostgreSQL only. Accepted jobs and their outbox records are committed
//     to PostgreSQL; status and SSE are served from PostgreSQL, so status
//     reads keep working during a broker outage.
//   - coordinator: PostgreSQL only. It schedules by writing outbox rows.
//   - outbox: PostgreSQL and NATS. It publishes committed outbox records.
//   - worker-embedding: PostgreSQL and NATS. It consumes JetStream work and
//     commits results to PostgreSQL.
//   - migrate: PostgreSQL only.
var roleDependencies = map[Role][]Dependency{
	RoleAPI:             {DependencyPostgres},
	RoleCoordinator:     {DependencyPostgres},
	RoleOutbox:          {DependencyPostgres, DependencyNATS},
	RoleWorkerEmbedding: {DependencyPostgres, DependencyNATS},
	// worker-ingestion: PostgreSQL, NATS and the Booru HTTP client (never
	// the Booru database).
	RoleWorkerIngestion: {DependencyPostgres, DependencyNATS, DependencyBooru},
	// worker-metadata: PostgreSQL, NATS and the Booru HTTP client (reads
	// only; never the Booru database).
	RoleWorkerMetadata: {DependencyPostgres, DependencyNATS, DependencyBooru},
	RoleMigrate:        {DependencyPostgres},
	// worker-attributes: PostgreSQL, NATS and the Booru HTTP client (reads
	// the stored original back; never uploads).
	RoleWorkerAttributes: {DependencyPostgres, DependencyNATS, DependencyBooru},
	// worker-vision: PostgreSQL and NATS (model inputs are stored
	// derivatives; it never talks to the Booru).
	RoleWorkerVision: {DependencyPostgres, DependencyNATS},
}

// Dependencies returns a copy of the infrastructure dependencies required by
// r. It returns nil for an unknown role.
func (r Role) Dependencies() []Dependency {
	return append([]Dependency(nil), roleDependencies[r]...)
}

// Requires reports whether r requires dependency d.
func (r Role) Requires(d Dependency) bool {
	for _, x := range roleDependencies[r] {
		if x == d {
			return true
		}
	}
	return false
}

// Shutdown bounds accepted for Config.Shutdown.Timeout.
const (
	MinShutdownTimeout = time.Second
	MaxShutdownTimeout = 10 * time.Minute
)

// Postgres connection pool bounds.
const (
	MinPostgresMaxConns = 1
	MaxPostgresMaxConns = 100
)

// NATS connection bounds.
const (
	MinNATSConnectTimeout = time.Second
	MaxNATSConnectTimeout = time.Minute
	MinNATSReconnectWait  = 100 * time.Millisecond
	MaxNATSReconnectWait  = time.Minute
	MinNATSMaxReconnects  = 1
	MaxNATSMaxReconnects  = 10000
)

// Outbox publisher bounds (role outbox).
const (
	MinOutboxBatchSize      = 1
	MaxOutboxBatchSize      = 500
	MinOutboxPollInterval   = 100 * time.Millisecond
	MaxOutboxPollInterval   = time.Minute
	MinOutboxPublishTimeout = 500 * time.Millisecond
	MaxOutboxPublishTimeout = time.Minute
	MinOutboxClaimTTL       = 5 * time.Second
	MinOutboxMaxAttempts    = 1
	MaxOutboxMaxAttempts    = 1000
	MinOutboxBackoff        = 100 * time.Millisecond
	MaxOutboxBackoffBase    = time.Minute
	// MaxOutboxClaimTTL and MaxOutboxBackoffCap bound the time between two
	// publishes of the same message ID: a retry happens at most
	// max(claim_ttl, backoff_max) + publish_timeout + poll_interval (+ the
	// relay's store timeout) after the previous attempt. With these caps
	// that stays below the 10-minute JetStream duplicate window of the jobs
	// stream (natsjs.DuplicateWindow, enforced by a unit test), so a
	// republish of a message the broker already stored is deduplicated.
	// Consumers must still tolerate duplicates (redelivery, operator
	// replays, broker state loss).
	MaxOutboxClaimTTL   = 5 * time.Minute
	MaxOutboxBackoffCap = 5 * time.Minute
)

// Coordinator bounds (role coordinator). Limits that the coordinator module
// and the domain enforce again are taken from internal/core/jobs (single
// source of truth), so a configuration that passes validation is always
// accepted by coordinator.New. The batch limit matches the PostgreSQL
// adapter's postgres.MaxScheduleBatch and postgres.MaxReclaimBatch (an
// adapter this package must not import; a unit test there checks it).
const (
	MinCoordinatorPollInterval       = 100 * time.Millisecond
	MaxCoordinatorPollInterval       = time.Minute
	MinCoordinatorBatchSize          = 1
	MaxCoordinatorBatchSize          = 1000
	MinCoordinatorStaleDispatchAfter = 30 * time.Second
	MaxCoordinatorStaleDispatchAfter = jobs.MaxStaleDispatchAfter
	MaxCoordinatorRedispatches       = jobs.MaxRedispatches
	MinCoordinatorRetryBackoff       = 100 * time.Millisecond
	MaxCoordinatorRetryBackoffBase   = time.Hour
	MaxCoordinatorRetryBackoffMax    = jobs.MaxRetryDelay
)

// Worker bounds (role worker-embedding). They are tied to the provisioned
// JetStream consumer contract (natsjs.EmbeddingConsumerConfig: AckWait 60s,
// MaxDeliver 10, MaxAckPending 64, MaxRequestBatch 64, MaxRequestExpires
// 30s), which this package must not import; a unit test in the natsjs
// package checks the relationship:
//   - MaxWorkerConcurrency <= MaxAckPending and MaxRequestBatch (a fetch
//     never asks for more than the consumer allows in flight);
//   - MaxWorkerRenewInterval <= AckWait/2 (InProgress is sent at least twice
//     per ack window, so a running attempt is never redelivered);
//   - MaxWorkerFetchMaxWait <= MaxRequestExpires;
//   - WorkerConsumerAckWait == AckWait (fetch_max_wait + renew_interval +
//     store_timeout must stay below it);
//   - MaxWorkerHandlerTimeout <= AckWait x MaxDeliver (the broker's whole
//     redelivery span; also well below the coordinator's default stale
//     dispatch threshold).
const (
	MinWorkerConcurrency      = 1
	MaxWorkerConcurrency      = 64
	MinWorkerLeaseDuration    = 5 * time.Second
	MaxWorkerLeaseDuration    = 10 * time.Minute
	MinWorkerRenewInterval    = 500 * time.Millisecond
	MaxWorkerRenewInterval    = 30 * time.Second
	MinWorkerHandlerTimeout   = time.Second
	MaxWorkerHandlerTimeout   = 10 * time.Minute
	MinWorkerStoreTimeout     = 500 * time.Millisecond
	MaxWorkerStoreTimeout     = time.Minute
	MinWorkerFetchMaxWait     = 500 * time.Millisecond
	MaxWorkerFetchMaxWait     = 30 * time.Second
	MinWorkerNakDelay         = 100 * time.Millisecond
	MaxWorkerNakDelay         = 5 * time.Minute
	MinWorkerDrainDeadline    = time.Second
	MaxWorkerDrainDeadline    = 5 * time.Minute
	MinWorkerRetryBackoff     = 100 * time.Millisecond
	MaxWorkerRetryBackoffBase = time.Hour
	MaxWorkerRetryBackoffMax  = jobs.MaxRetryDelay
	// WorkerConsumerAckWait is the AckWait of the provisioned embedding
	// consumer. A delivery's ack timer is restarted (InProgress) on
	// receipt and then at every renewal; fetch_max_wait + renew_interval +
	// store_timeout must stay below it so a delivery is never redelivered
	// while it is being fetched, claimed or worked on.
	WorkerConsumerAckWait = 60 * time.Second
	// DefaultWorkerFixtureRoot is where the Compose deployment mounts the
	// read-only fixture volume.
	DefaultWorkerFixtureRoot = "/var/lib/booeluo/fixtures"
	MinWorkerMaxInputBytes   = 1
	MaxWorkerMaxInputBytes   = 1 << 30
)

// Config is the validated configuration shared by every processing role.
//
// The final design is per-service: each role defines its own configuration
// schema, defaults and validation (and its own file, e.g. configs/api.yaml)
// in the feature branch that introduces it, reusing this package's loader for
// YAML decoding, environment overrides and secret resolution. This shared
// structure holds only the settings common to all roles.
//
// Postgres and NATS are populated only when Role requires them (see
// Role.Dependencies) or the caller explicitly asks for them
// (LoadOptions.AlsoRequire). Sections that are not required are neither
// resolved nor validated, and Load returns them zeroed so a role cannot use
// an unvalidated dependency.
//
// Outbox, Coordinator, Worker and API are role-specific sections: each is
// validated and populated only for its role (RoleOutbox, RoleCoordinator,
// RoleWorkerEmbedding, RoleAPI) and zeroed for every other role. API bearer
// tokens are read from their token files only for RoleAPI.
//
// Module PostgreSQL overrides (api.postgres, coordinator.postgres,
// outbox.postgres, embedding.postgres; see PostgresOverride) are merged by
// Load into Postgres for the role they belong to, so Postgres is always the
// role's effective connection; Load returns the override blocks, Embedding
// and Booru zeroed.
type Config struct {
	// BooruConfigured records availability before role-specific secret stripping.
	BooruConfigured bool           `yaml:"-"`
	Role            Role           `yaml:"-"`
	Log             LogConfig      `yaml:"log"`
	Shutdown        ShutdownConfig `yaml:"shutdown"`
	Postgres        PostgresConfig `yaml:"postgres"`
	NATS            NATSConfig     `yaml:"nats"`
	Outbox          OutboxConfig   `yaml:"outbox"`
	// NATSBackends are the optional named independent messaging backends
	// and the single step route plan (config_nats_backends.go; S2).
	NATSBackends map[string]NATSBackendConfig `yaml:"nats_backends"`

	Coordinator CoordinatorConfig `yaml:"coordinator"`
	Worker      WorkerConfig      `yaml:"worker"`
	API         APIConfig         `yaml:"api"`
	// Federation configures integrated Security/Core peers (config_federation.go).
	Federation FederationConfig `yaml:"federation"`
	// Embedding holds module settings of the worker-embedding role
	// (embedding.postgres); see PostgresOverride.
	Embedding EmbeddingConfig `yaml:"embedding"`
	// Booru holds the Booru integration settings (booru.postgres: Moebooru's
	// native database, used by the deployment layer only).
	Booru BooruConfig `yaml:"booru"`
	// Ingestion configures the worker-ingestion role (P1 storage plan).
	Ingestion IngestionConfig `yaml:"ingestion"`
	// Metadata configures the worker-metadata role (P1 B4).
	Metadata MetadataConfig `yaml:"metadata"`
	// Security configures the upload security gate (worker-ingestion) and
	// the isolated decoder bounds (worker-ingestion, worker-attributes).
	Security SecurityConfig `yaml:"security"`
	// Attributes configures the worker-attributes role.
	Attributes AttributesConfig `yaml:"attributes"`
	// Providers configures provider-backed steps and search ports
	// (worker-vision, worker-embedding, api).
	Providers ProvidersConfig `yaml:"providers"`
	// Vision configures the worker-vision role.
	Vision VisionConfig `yaml:"vision"`
	// Writeback (tag writeback ledger, off by default) and Lifecycle (the
	// integrity watchdog) configure S5 (api, worker-metadata).
	Writeback WritebackConfig `yaml:"writeback"`
	Lifecycle LifecycleConfig `yaml:"lifecycle"`
	// Health is the heartbeat of every long-running role and the loopback
	// readiness listener of the roles without an HTTP API (coordinator,
	// outbox, worker-embedding). The api keeps the heartbeat settings only
	// (it serves /health/* on its own listener); migrate gets a zero value.
	Health HealthConfig `yaml:"health"`

	// extra holds dependencies required in addition to the role's own
	// (LoadOptions.AlsoRequire).
	extra []Dependency
	// crossRole holds violations of rules spanning two roles' sections,
	// found by Load before it drops the other roles' sections.
	crossRole []error
	// warnings are non-fatal findings of Load (e.g. a secret configured
	// both as a file and directly).
	warnings []string
	// overrideErrs holds invalid module PostgreSQL overrides found by Load
	// (reported by Validate together with every other problem).
	overrideErrs []error
	// postgresSources is the provenance of each effective postgres
	// setting and postgresModule the <module>.postgres block merged into
	// Postgres ("" when the role used the top-level block only); see
	// PostgresSources.
	postgresSources PostgresSources
	postgresModule  string

	// natsBackend is the backend of the role's NATS connection and
	// resolvedBackends the named backends whose connections the role
	// resolved (config_nats_backends.go).
	natsBackend      string
	resolvedBackends []string
}

// Warnings returns non-fatal findings of Load, such as a secret configured
// both as a file and as a direct value (the file is used). They name
// settings, never values; roles log them at startup.
func (c *Config) Warnings() []string { return append([]string(nil), c.warnings...) }

// crossRoleErrors checks rules that relate the sections of two roles. They
// apply only when one file configures both (as the shared Compose file
// does) and are reported to both roles. With separate files per role the
// operator must keep them by hand:
//
//   - worker.max_input_bytes >= api.uploads.max_bytes when the api accepts
//     uploads (api.uploads.enabled) and the worker reads staged inputs
//     (worker.staging_root set); otherwise an accepted upload could never be
//     read by the worker.
//   - ingestion.worker.max_input_bytes >= api.uploads.max_bytes, the same
//     rule for the ingestion worker (ingestionCrossRoleErrors).
func crossRoleErrors(c *Config) []error {
	errs := ingestionCrossRoleErrors(c)
	errs = append(errs, securityCrossRoleErrors(c)...)
	if c.Role != RoleAPI && c.Role != RoleWorkerEmbedding {
		return errs
	}
	u, w := c.API.Uploads, c.Worker
	if u.Enabled && w.StagingRoot != "" && w.MaxInputBytes < u.MaxBytes {
		errs = append(errs, fmt.Errorf("worker.max_input_bytes %d must be at least api.uploads.max_bytes %d: the worker could not read accepted uploads",
			w.MaxInputBytes, u.MaxBytes))
	}
	return errs
}

// CoreNativeOnlyWorker selects the existing worker role's Core-native
// runtime without a legacy Booru client. Standalone and explicitly enabled
// Booru deployments retain their original validation and runtime.
func(c *Config) CoreNativeOnlyWorker()bool{
    if !c.Federation.IsIntegrated()||!c.Federation.Core.Enabled||c.Booru.Enabled{return false}
    for _,d:=range c.extra{if d==DependencyBooru{return false}}
    return c.Role==RoleWorkerAttributes||c.Role==RoleWorkerIngestion
}

// Requires reports whether this configuration resolved and validated
// dependency d, either because the role requires it or because the caller
// asked for it explicitly.
func (c *Config) Requires(d Dependency) bool {
	if c.Role.Requires(d) {
		return true
	}
	for _, x := range c.extra {
		if x == d {
			return true
		}
	}
	return false
}

// HealthConfig configures the readiness listener of the coordinator,
// outbox and worker-embedding roles (GET /health/live and /health/ready,
// used by the container health check `<role> -healthcheck`) and the
// heartbeat every long-running role (also the api) records in PostgreSQL
// for the admin system health view (GET /v1/system/health). Each role
// process reads its own values, so roles may differ (e.g. per-container
// BOOELUO_HEALTH_* variables).
type HealthConfig struct {
	// ListenAddress is a loopback host:port (127.0.0.0/8, ::1 or
	// localhost). Empty (the default) disables the listener. Non-loopback
	// addresses are rejected: the endpoints are unauthenticated. Not used
	// by the api, which serves /health/* on its own listener.
	ListenAddress string `yaml:"listen_address"`
	// HeartbeatInterval is how often the role records its readiness
	// (default 10s, MinHeartbeatInterval..MaxHeartbeatInterval).
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	// StaleAfter is how long a heartbeat may age before the instance is
	// shown as stale. Zero (the default) means 3 x heartbeat_interval; it
	// must be at least 2 x heartbeat_interval and at most MaxStaleAfter.
	StaleAfter time.Duration `yaml:"stale_after"`
	// Retention is how long rows of instances that stopped or went stale
	// are kept (default 24h, MinHeartbeatRetention..MaxHeartbeatRetention,
	// at least 2 x stale_after). The coordinator deletes older rows.
	Retention time.Duration `yaml:"retention"`
	// InstanceLabel is an optional operator-provided label recorded with
	// the heartbeat (InstanceLabelPattern). Host names are never recorded
	// by default.
	InstanceLabel string `yaml:"instance_label"`
}

// Heartbeat bounds of HealthConfig.
const (
	DefaultHeartbeatInterval  = 10 * time.Second
	MinHeartbeatInterval      = time.Second
	MaxHeartbeatInterval      = 5 * time.Minute
	MaxStaleAfter             = time.Hour
	DefaultHeartbeatRetention = 24 * time.Hour
	MinHeartbeatRetention     = 10 * time.Minute
	MaxHeartbeatRetention     = 30 * 24 * time.Hour
)

// InstanceLabelPattern is the form of health.instance_label.
var InstanceLabelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// usesHealthListener reports whether r uses HealthConfig.ListenAddress.
func (r Role) usesHealthListener() bool {
	return r == RoleCoordinator || r == RoleOutbox || r == RoleWorkerEmbedding || r == RoleWorkerIngestion ||
		r == RoleWorkerMetadata || r == RoleWorkerAttributes || r == RoleWorkerVision
}

// writesHeartbeat reports whether r records heartbeats (HealthConfig
// heartbeat settings).
func (r Role) writesHeartbeat() bool {
	return r == RoleAPI || r.usesHealthListener()
}

func (h HealthConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if h.HeartbeatInterval < MinHeartbeatInterval || h.HeartbeatInterval > MaxHeartbeatInterval {
		add("health.heartbeat_interval %s must be between %s and %s", h.HeartbeatInterval, MinHeartbeatInterval, MaxHeartbeatInterval)
	} else if h.StaleAfter < 2*h.HeartbeatInterval || h.StaleAfter > MaxStaleAfter {
		add("health.stale_after %s must be between 2 x health.heartbeat_interval (%s) and %s", h.StaleAfter, 2*h.HeartbeatInterval, MaxStaleAfter)
	}
	if h.Retention < MinHeartbeatRetention || h.Retention > MaxHeartbeatRetention {
		add("health.retention %s must be between %s and %s", h.Retention, MinHeartbeatRetention, MaxHeartbeatRetention)
	} else if h.Retention < 2*h.StaleAfter {
		add("health.retention %s must be at least 2 x health.stale_after (%s)", h.Retention, 2*h.StaleAfter)
	}
	if h.InstanceLabel != "" && !InstanceLabelPattern.MatchString(h.InstanceLabel) {
		add("health.instance_label must match %s", InstanceLabelPattern)
	}
	if h.ListenAddress == "" {
		return errs
	}
	host, port, err := net.SplitHostPort(h.ListenAddress)
	if err != nil {
		return append(errs, fmt.Errorf("health.listen_address %q must be host:port", h.ListenAddress))
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return append(errs, fmt.Errorf("health.listen_address %q must have a port between 1 and 65535", h.ListenAddress))
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return append(errs, fmt.Errorf("health.listen_address %q must use a loopback host (127.0.0.1, ::1 or localhost): the endpoints are unauthenticated", h.ListenAddress))
	}
	return errs
}

// LogConfig controls structured logging.
type LogConfig struct {
	// Level is one of debug, info, warn, error.
	Level string `yaml:"level"`
	// Format is json or text.
	Format string `yaml:"format"`
}

// SlogLevel returns the parsed slog level. It is only meaningful on a
// validated Config.
func (l LogConfig) SlogLevel() slog.Level {
	lvl, _ := parseLogLevel(l.Level)
	return lvl
}

// ShutdownConfig bounds graceful shutdown.
type ShutdownConfig struct {
	// Timeout is the maximum time allowed to drain after a stop signal.
	Timeout time.Duration `yaml:"timeout"`
}

// PostgresConfig describes how to reach the processing PostgreSQL database.
// No connection is opened by this package.
//
// Credentials: Password (YAML password, BOOELUO_POSTGRES_PASSWORD) or
// PasswordFile (password_file, BOOELUO_POSTGRES_PASSWORD_FILE; wins when
// both are set). CNPGSecretDir names a CloudNativePG-style application
// secret directory (username, password, host, port, dbname) that fills
// host, port, database, user and password where they are not set
// explicitly (YAML or environment).
type PostgresConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Database string `yaml:"database"`
	User     string `yaml:"user"`
	// Schema is the PostgreSQL schema (namespace) holding the processing
	// tables (default public). Every connection uses the search_path
	// "<schema>", public, so the pgvector extension installed in public
	// stays resolvable. Several environments can share one database with
	// one schema each. It must match ^[a-z_][a-z0-9_]{0,62}$ and must not
	// be a system schema (pg_*, information_schema); see ValidPostgresSchema.
	Schema string `yaml:"schema"`
	// SSLMode follows libpq: disable (default), allow, prefer, require,
	// verify-ca, verify-full. TLS is off unless configured.
	SSLMode string `yaml:"sslmode"`
	// SSLRootCert is a CA bundle file used to verify the server
	// (SSLRootCertPEM: the same inline). Optional: without a CA,
	// verify-ca/verify-full use the system trust store.
	SSLRootCert    string `yaml:"sslrootcert"`
	SSLRootCertPEM Secret `yaml:"sslrootcert_pem"`
	// SSLCert and SSLKey are a client certificate and its (unencrypted)
	// private key file for certificate authentication (SSLCertPEM and
	// SSLKeyPEM: the same inline); set both or neither.
	SSLCert    string `yaml:"sslcert"`
	SSLCertPEM Secret `yaml:"sslcert_pem"`
	SSLKey     string `yaml:"sslkey"`
	SSLKeyPEM  Secret `yaml:"sslkey_pem"`
	// TLSDir is a TLS directory (ca.crt -> sslrootcert, tls.crt -> sslcert,
	// tls.key -> sslkey); each file setting wins over its key, each key
	// over the inline value.
	TLSDir        string `yaml:"tls_dir"`
	MaxConns      int    `yaml:"max_conns"`
	PasswordFile  string `yaml:"password_file"`
	Password      Secret `yaml:"password"`
	CNPGSecretDir string `yaml:"cnpg_secret_dir"`
	// TLS is the resolved TLS material (filled by Load).
	TLS TLSMaterial `yaml:"-"`
}

// NATSConfig describes how to reach NATS JetStream. No connection is opened by
// this package.
//
// TLS rule: TLS is enabled exactly when the URL scheme is tls://. A tls://
// URL without a tls block verifies the server against the system trust
// store. Setting any tls.* field with a nats:// URL is rejected, so TLS
// settings can never be silently ignored. (A server that itself requires
// TLS still upgrades a nats:// connection; the client then verifies it with
// the system trust store.)
type NATSConfig struct {
	URL  string `yaml:"url"`
	User string `yaml:"user"`
	// Password (YAML password, BOOELUO_NATS_PASSWORD) or PasswordFile
	// (password_file, BOOELUO_NATS_PASSWORD_FILE; wins when both are set).
	PasswordFile string        `yaml:"password_file"`
	Password     Secret        `yaml:"password"`
	TLS          NATSTLSConfig `yaml:"tls"`
	// ConnectTimeout bounds a single connection attempt.
	ConnectTimeout time.Duration `yaml:"connect_timeout"`
	// ReconnectWait is the base wait between reconnection attempts (the
	// client adds jitter).
	ReconnectWait time.Duration `yaml:"reconnect_wait"`
	// MaxReconnects bounds consecutive reconnection attempts after a lost
	// connection; afterwards the connection is closed and the role exits
	// non-zero so the container runtime restarts it.
	MaxReconnects int `yaml:"max_reconnects"`
}

// NATSTLSConfig holds optional TLS material: per item a file, an inline PEM
// value or a key of the TLS directory Dir (ca.crt, tls.crt, tls.key). A
// file wins over the directory key, which wins over the inline value.
// Everything is read and checked by Load; a missing or invalid file fails
// startup.
type NATSTLSConfig struct {
	// CAFile / CA is a PEM CA bundle used to verify the server. Optional:
	// the system trust store is used without it.
	CAFile string `yaml:"ca_file"`
	CA     Secret `yaml:"ca"`
	// CertFile/Cert and KeyFile/Key are a client certificate and its
	// unencrypted PEM private key for mutual TLS; set both or neither.
	CertFile string `yaml:"cert_file"`
	Cert     Secret `yaml:"cert"`
	KeyFile  string `yaml:"key_file"`
	Key      Secret `yaml:"key"`
	Dir      string `yaml:"dir"`
	// ServerName overrides the host name verified in the server
	// certificate (default: the URL host).
	ServerName string `yaml:"server_name"`
	// Material is the resolved TLS material (filled by Load).
	Material TLSMaterial `yaml:"-"`
}

// Configured reports whether any TLS setting is present.
func (t NATSTLSConfig) Configured() bool {
	return t.CAFile != "" || t.CertFile != "" || t.KeyFile != "" || t.Dir != "" || t.ServerName != "" ||
		!t.CA.Empty() || !t.Cert.Empty() || !t.Key.Empty() || !t.Material.Empty()
}

// TLSEnabled reports whether the connection uses TLS (tls:// URL).
func (n NATSConfig) TLSEnabled() bool {
	u, err := url.Parse(n.URL)
	return err == nil && u.Scheme == "tls"
}

// OutboxConfig configures the outbox publisher role.
//
// Every claimed batch is published sequentially, each publish bounded by
// PublishTimeout, so ClaimTTL must exceed BatchSize * PublishTimeout; a
// claim that still expires mid-batch only causes a republish with the same
// message ID (deduplicated by JetStream within its duplicate window).
type OutboxConfig struct {
	// Postgres optionally overrides the top-level postgres baseline for this
	// role; see PostgresOverride.
	Postgres PostgresOverride `yaml:"postgres"`
	// BatchSize bounds the rows claimed per iteration.
	BatchSize int `yaml:"batch_size"`
	// PollInterval is the idle wait when no row is due.
	PollInterval time.Duration `yaml:"poll_interval"`
	// PublishTimeout bounds one publish including the wait for PubAck.
	PublishTimeout time.Duration `yaml:"publish_timeout"`
	// ClaimTTL is the claim lifetime (database time); expired claims are
	// claimable again.
	ClaimTTL time.Duration `yaml:"claim_ttl"`
	// MaxAttempts bounds failed publish attempts per row; the row is then
	// marked dead.
	MaxAttempts int `yaml:"max_attempts"`
	// BackoffBase and BackoffMax configure the capped exponential retry
	// backoff (with jitter) between failed attempts. BackoffMax is capped
	// (MaxOutboxBackoffCap) so retries stay within the broker's duplicate
	// window.
	BackoffBase time.Duration `yaml:"backoff_base"`
	BackoffMax  time.Duration `yaml:"backoff_max"`
}

// CoordinatorConfig configures the coordinator role (scheduling ticks).
type CoordinatorConfig struct {
	// Postgres optionally overrides the top-level postgres baseline for this
	// role; see PostgresOverride.
	Postgres PostgresOverride `yaml:"postgres"`
	// PollInterval is the wait between ticks when no phase hit its batch
	// limit (and after a failed tick).
	PollInterval time.Duration `yaml:"poll_interval"`
	// BatchSize bounds the candidates of each scheduling phase per tick
	// (queue, dependency settlement, dispatch recovery).
	BatchSize int `yaml:"batch_size"`
	// ReclaimBatchSize bounds expired leases reclaimed per tick.
	ReclaimBatchSize int `yaml:"reclaim_batch_size"`
	// StaleDispatchAfter is the base time a published dispatch may stay
	// unclaimed before the step is redispatched; it doubles with every
	// redispatch of the step (up to 16x). Keep it above the broker's
	// redelivery span (jobs consumer AckWait 60s x MaxDeliver 10 = 10m)
	// plus normal queueing delay; the default is 15m.
	StaleDispatchAfter time.Duration `yaml:"stale_dispatch_after"`
	// MaxRedispatches is the redispatch budget per step (lost dispatches;
	// reset only by an explicit job retry). 0 fails a step at its first
	// lost dispatch.
	MaxRedispatches int `yaml:"max_redispatches"`
	// RetryBackoffBase and RetryBackoffMax configure the capped exponential
	// backoff with full jitter before a step whose lease expired is due
	// again.
	RetryBackoffBase time.Duration `yaml:"retry_backoff_base"`
	RetryBackoffMax  time.Duration `yaml:"retry_backoff_max"`
}

// WorkerConfig configures the embedding worker role (shared worker runtime
// and input adapter).
type WorkerConfig struct {
	// Concurrency bounds attempts in flight and messages fetched (default
	// 1).
	Concurrency int `yaml:"concurrency"`
	// LeaseDuration is the database lease of an attempt (database time).
	LeaseDuration time.Duration `yaml:"lease_duration"`
	// RenewInterval is the period of lease renewal and broker InProgress;
	// at most half of lease_duration.
	RenewInterval time.Duration `yaml:"renew_interval"`
	// HandlerTimeout bounds one handler call.
	HandlerTimeout time.Duration `yaml:"handler_timeout"`
	// StoreTimeout bounds each database call and broker acknowledgement;
	// at most lease_duration - renew_interval.
	StoreTimeout time.Duration `yaml:"store_timeout"`
	// FetchMaxWait bounds one pull request.
	FetchMaxWait time.Duration `yaml:"fetch_max_wait"`
	// NakDelay is the redelivery delay after a database or commit error.
	NakDelay time.Duration `yaml:"nak_delay"`
	// DrainDeadline bounds in-flight work after a stop signal; then the
	// attempts are canceled and recorded as retryable. shutdown.timeout
	// must exceed drain_deadline + 2 x store_timeout.
	DrainDeadline time.Duration `yaml:"drain_deadline"`
	// RetryBackoffBase and RetryBackoffMax configure the capped exponential
	// backoff with full jitter before a transiently failed step is retried.
	RetryBackoffBase time.Duration `yaml:"retry_backoff_base"`
	RetryBackoffMax  time.Duration `yaml:"retry_backoff_max"`
	// FixtureRoot is the directory of registered fixture inputs (read
	// only). Default DefaultWorkerFixtureRoot.
	FixtureRoot string `yaml:"fixture_root"`
	// StagingRoot is the directory of staged mock inputs (read only).
	// Optional: empty disables staged_mock inputs.
	StagingRoot string `yaml:"staging_root"`
	// MaxInputBytes bounds one input read.
	MaxInputBytes int64 `yaml:"max_input_bytes"`
}

// defaults returns the baseline values applied before the YAML file.
// Values with security impact (credentials, hosts) have no default. TLS to
// PostgreSQL is off by default (sslmode disable) and enabled by configuration.
func defaults() Config {
	c := Config{
		Log:      LogConfig{Level: "info", Format: "json"},
		Shutdown: ShutdownConfig{Timeout: 30 * time.Second},
		Health:   HealthConfig{HeartbeatInterval: DefaultHeartbeatInterval, Retention: DefaultHeartbeatRetention},
		Postgres: PostgresConfig{Port: 5432, Schema: DefaultPostgresSchema, MaxConns: 10, SSLMode: "disable"},
		NATS:     NATSConfig{ConnectTimeout: 5 * time.Second, ReconnectWait: 2 * time.Second, MaxReconnects: 60},
		Outbox: OutboxConfig{
			BatchSize: 16, PollInterval: time.Second, PublishTimeout: 5 * time.Second,
			ClaimTTL: 2 * time.Minute, MaxAttempts: 20, BackoffBase: time.Second, BackoffMax: 5 * time.Minute,
		},
		Coordinator: CoordinatorConfig{
			PollInterval: time.Second, BatchSize: 64, ReclaimBatchSize: 64, StaleDispatchAfter: 15 * time.Minute,
			MaxRedispatches: 3, RetryBackoffBase: 2 * time.Second, RetryBackoffMax: 5 * time.Minute,
		},
		Worker: WorkerConfig{
			Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
			HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
			NakDelay: 5 * time.Second, DrainDeadline: 15 * time.Second,
			RetryBackoffBase: 2 * time.Second, RetryBackoffMax: 5 * time.Minute, MaxInputBytes: 64 << 20,
			FixtureRoot: DefaultWorkerFixtureRoot,
		},
		Ingestion:  defaultIngestion(),
		Metadata:   defaultMetadata(),
		Security:   defaultSecurity(),
		Attributes: defaultAttributes(),
		Providers:  defaultProviders(),
		Vision:     defaultVision(),
		Writeback:  defaultWriteback(),
		Lifecycle:  defaultLifecycle(),
		API: APIConfig{
			RateLimitRPM:  600,
			ListenAddress: DefaultAPIListenAddress, MaxBodyBytes: 16 << 10,
			ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second,
			IdleTimeout: time.Minute, RequestTimeout: 10 * time.Second, DefaultPageSize: 20, MaxPageSize: 100,
			MetadataRefreshMinInterval: DefaultAPIMetadataRefreshMinInterval,
			SSE: APISSEConfig{PollInterval: time.Second, KeepaliveInterval: 15 * time.Second,
				MaxDuration: 30 * time.Minute, MaxConnections: 64, BatchSize: 100},
			Uploads: APIUploadsConfig{
				MaxBytes: 16 << 20, MaxPixels: 4096 * 4096, AllowedFormats: []string{"png", "jpeg", "ppm"},
				QuotaBytes: 1 << 30,
				Cleanup: APIStagingCleanupConfig{Interval: time.Minute, OrphanGrace: time.Hour,
					Retention: 24 * time.Hour, FailedUnsentRetention: DefaultAPICleanupFailedUnsentRetention, BatchSize: 100},
			},
		},
	}
	defaultAPIWeb(&c.API)
	return c
}

// DefaultPostgresSchema is the default postgres.schema.
const DefaultPostgresSchema = "public"

var (
	identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_\-]{0,62}$`)

	// postgresSchemaRe is deliberately stricter than PostgreSQL: lowercase
	// only, so the configured name and the catalog name (an unquoted
	// identifier is folded to lowercase) can never differ.
	postgresSchemaRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

	validSSLModes = map[string]bool{
		"disable": true, "allow": true, "prefer": true,
		"require": true, "verify-ca": true, "verify-full": true,
	}
)

// ValidPostgresSchema reports whether name may be used as postgres.schema:
// a lowercase identifier of at most 63 bytes (^[a-z_][a-z0-9_]{0,62}$) that
// is not a system schema (pg_* is reserved by PostgreSQL;
// information_schema is the SQL-standard catalog).
func ValidPostgresSchema(name string) error {
	switch {
	case !postgresSchemaRe.MatchString(name):
		return fmt.Errorf("%q must match %s", name, postgresSchemaRe)
	case strings.HasPrefix(name, "pg_"), name == "information_schema":
		return fmt.Errorf("%q is a system schema", name)
	}
	return nil
}

// Validate checks every field and returns all problems joined together.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if !c.Role.Valid() {
		add("role %q is not a known role", c.Role)
	}
	errs = append(errs, c.crossRole...)
	errs = append(errs, c.overrideErrs...)

	if _, err := parseLogLevel(c.Log.Level); err != nil {
		add("log.level: %w", err)
	}
	switch c.Log.Format {
	case "json", "text":
	default:
		add("log.format %q must be json or text", c.Log.Format)
	}

	if c.Shutdown.Timeout < MinShutdownTimeout || c.Shutdown.Timeout > MaxShutdownTimeout {
		add("shutdown.timeout %s must be between %s and %s", c.Shutdown.Timeout, MinShutdownTimeout, MaxShutdownTimeout)
	}

	if c.Requires(DependencyPostgres) {
		errs = append(errs, c.Postgres.validate()...)
	}
	if c.Requires(DependencyBooru) && !c.CoreNativeOnlyWorker() {
		errs = append(errs, c.Booru.validateClient()...)
	}
	if c.Requires(DependencyNATS) {
		errs = append(errs, c.NATS.validate()...)
	}
	errs = append(errs, c.validateNATSBackends()...)
	if c.Role == RoleOutbox {
		errs = append(errs, c.Outbox.validate()...)
	}
	if c.Role == RoleCoordinator {
		errs = append(errs, c.Coordinator.validate()...)
	}
	if c.Role.writesHeartbeat() {
		errs = append(errs, c.Health.validate()...)
	}
	if c.Role == RoleAPI {
		errs = append(errs, c.API.validateWithMode(c.Federation.IsIntegrated())...)
		errs = append(errs, c.API.validateWeb(c.Writeback.IsProduction())...)
	}
	errs = append(errs, c.Federation.validate(c.Role, c.API)...)
	if c.Role == RoleWorkerMetadata {
		errs = append(errs, c.validateMetadata()...)
	}
	if c.Role == RoleWorkerIngestion {
		errs = append(errs, c.validateIngestion()...)
		if !c.CoreNativeOnlyWorker(){errs = append(errs, c.Security.validateGate()...)}
	}
	if c.Role == RoleWorkerAttributes {
		errs = append(errs, c.validateAttributes()...)
	}
	if c.Role.usesProviders() {
		requireProviders := c.Role == RoleWorkerVision && !c.Federation.IsIntegrated()
		errs = append(errs, c.Providers.validate(requireProviders)...)
	}
	if c.Role == RoleWorkerVision {
		errs = append(errs, c.validateVision()...)
	}
	if c.Role.usesS5() {
		errs = append(errs, c.Writeback.validate()...)
		errs = append(errs, c.Lifecycle.validate()...)
	}
	if c.Role == RoleWorkerEmbedding {
		errs = append(errs, c.Worker.validate()...)
		if c.Worker.DrainDeadline > 0 && c.Worker.StoreTimeout > 0 &&
			c.Shutdown.Timeout <= c.Worker.DrainDeadline+2*c.Worker.StoreTimeout {
			add("shutdown.timeout %s must exceed worker.drain_deadline + 2 x worker.store_timeout (%s)",
				c.Shutdown.Timeout, c.Worker.DrainDeadline+2*c.Worker.StoreTimeout)
		}
		if c.Postgres.MaxConns > 0 && c.Postgres.MaxConns < 2*c.Worker.Concurrency+1 {
			add("%s %d must be at least 2 x worker.concurrency + 1 (%d): each attempt renews its lease while its handler reads",
				c.postgresSettingName("max_conns"), c.Postgres.MaxConns, 2*c.Worker.Concurrency+1)
		}
	}

	return errors.Join(errs...)
}

func (p PostgresConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if !secrets.ValidHost(p.Host) {
		add("postgres.host %q must be a single host name or address (no lists, spaces or URL delimiters)", p.Host)
	}
	if p.Port < 1 || p.Port > 65535 {
		add("postgres.port %d must be between 1 and 65535", p.Port)
	}
	if !identRe.MatchString(p.Database) {
		add("postgres.database %q must match %s", p.Database, identRe)
	}
	if !identRe.MatchString(p.User) {
		add("postgres.user %q must match %s", p.User, identRe)
	}
	if err := ValidPostgresSchema(p.Schema); err != nil {
		add("postgres.schema: %w", err)
	}
	if !validSSLModes[p.SSLMode] {
		add("postgres.sslmode %q must be one of disable, allow, prefer, require, verify-ca, verify-full", p.SSLMode)
	}
	for _, f := range []struct{ key, val string }{
		{"sslrootcert", p.SSLRootCert}, {"sslcert", p.SSLCert}, {"sslkey", p.SSLKey},
		{"tls_dir", p.TLSDir}, {"cnpg_secret_dir", p.CNPGSecretDir}, {"password_file", p.PasswordFile},
	} {
		if strings.ContainsAny(f.val, "\x00\n\r") {
			add("postgres.%s must be a single path", f.key)
		}
	}
	if !p.TLS.paired() {
		add("postgres client certificate and key must be set together (sslcert/sslcert_pem/tls_dir tls.crt and sslkey/sslkey_pem/tls_dir tls.key)")
	}
	if p.SSLMode == "disable" && !p.TLS.Empty() {
		add("postgres TLS material is configured but postgres.sslmode is disable; set require, verify-ca or verify-full")
	}
	if p.MaxConns < MinPostgresMaxConns || p.MaxConns > MaxPostgresMaxConns {
		add("postgres.max_conns %d must be between %d and %d", p.MaxConns, MinPostgresMaxConns, MaxPostgresMaxConns)
	}
	hasClientCert := len(p.TLS.Cert) > 0 && !p.TLS.Key.Empty()
	if p.Password.Empty() && !(p.SSLMode == "verify-full" && hasClientCert) {
		add("postgres password is required unless sslmode=verify-full with client certificate and key (postgres.password_file / BOOELUO_POSTGRES_PASSWORD_FILE, postgres.cnpg_secret_dir, or postgres.password / BOOELUO_POSTGRES_PASSWORD)")
	}

	return errs
}

func (n NATSConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if err := validateNATSURL(n.URL); err != nil {
		add("nats.url: %w", err)
	}
	hasClientCert := n.TLSEnabled() && len(n.TLS.Material.Cert) > 0 && !n.TLS.Material.Key.Empty()
	if !hasClientCert {
		if !identRe.MatchString(n.User) {
			add("nats.user %q must match %s", n.User, identRe)
		}
		if n.Password.Empty() {
			add("nats password is required unless TLS client cert auth is configured (nats.password_file / BOOELUO_NATS_PASSWORD_FILE, or nats.password / BOOELUO_NATS_PASSWORD)")
		}
	} else if n.User != "" && !identRe.MatchString(n.User) {
		add("nats.user %q must match %s", n.User, identRe)
	}
	t := n.TLS
	for _, f := range []struct{ key, val string }{
		{"tls.ca_file", t.CAFile}, {"tls.cert_file", t.CertFile}, {"tls.key_file", t.KeyFile}, {"tls.dir", t.Dir},
		{"password_file", n.PasswordFile},
	} {
		if strings.ContainsAny(f.val, "\x00\n\r") {
			add("nats.%s must be a single path", f.key)
		}
	}
	if t.ServerName != "" && (strings.ContainsAny(t.ServerName, " /?#@:\x00\n\r") || len(t.ServerName) > 253) {
		add("nats.tls.server_name %q must be a host name", t.ServerName)
	}
	if !t.Material.paired() {
		add("nats.tls client certificate and key must be set together (cert/cert_file/dir tls.crt and key/key_file/dir tls.key)")
	}
	if t.Configured() && !n.TLSEnabled() {
		add("nats TLS settings are configured but nats.url does not use the tls:// scheme; use tls://host:port to enable TLS")
	}
	if n.ConnectTimeout < MinNATSConnectTimeout || n.ConnectTimeout > MaxNATSConnectTimeout {
		add("nats.connect_timeout %s must be between %s and %s", n.ConnectTimeout, MinNATSConnectTimeout, MaxNATSConnectTimeout)
	}
	if n.ReconnectWait < MinNATSReconnectWait || n.ReconnectWait > MaxNATSReconnectWait {
		add("nats.reconnect_wait %s must be between %s and %s", n.ReconnectWait, MinNATSReconnectWait, MaxNATSReconnectWait)
	}
	if n.MaxReconnects < MinNATSMaxReconnects || n.MaxReconnects > MaxNATSMaxReconnects {
		add("nats.max_reconnects %d must be between %d and %d", n.MaxReconnects, MinNATSMaxReconnects, MaxNATSMaxReconnects)
	}
	return errs
}

func (o OutboxConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	durationIn := func(key string, v, lo, hi time.Duration) {
		if v < lo || v > hi {
			add("outbox.%s %s must be between %s and %s", key, v, lo, hi)
		}
	}
	if o.BatchSize < MinOutboxBatchSize || o.BatchSize > MaxOutboxBatchSize {
		add("outbox.batch_size %d must be between %d and %d", o.BatchSize, MinOutboxBatchSize, MaxOutboxBatchSize)
	}
	durationIn("poll_interval", o.PollInterval, MinOutboxPollInterval, MaxOutboxPollInterval)
	durationIn("publish_timeout", o.PublishTimeout, MinOutboxPublishTimeout, MaxOutboxPublishTimeout)
	durationIn("claim_ttl", o.ClaimTTL, MinOutboxClaimTTL, MaxOutboxClaimTTL)
	if o.MaxAttempts < MinOutboxMaxAttempts || o.MaxAttempts > MaxOutboxMaxAttempts {
		add("outbox.max_attempts %d must be between %d and %d", o.MaxAttempts, MinOutboxMaxAttempts, MaxOutboxMaxAttempts)
	}
	durationIn("backoff_base", o.BackoffBase, MinOutboxBackoff, MaxOutboxBackoffBase)
	if o.BackoffMax < max(o.BackoffBase, MinOutboxBackoff) || o.BackoffMax > MaxOutboxBackoffCap {
		add("outbox.backoff_max %s must be between backoff_base and %s (retries of a message must stay within the broker duplicate window)", o.BackoffMax, MaxOutboxBackoffCap)
	}
	if o.BatchSize >= MinOutboxBatchSize && o.BatchSize <= MaxOutboxBatchSize &&
		o.ClaimTTL <= time.Duration(o.BatchSize)*o.PublishTimeout {
		add("outbox.claim_ttl %s must exceed batch_size * publish_timeout (%s)", o.ClaimTTL, time.Duration(o.BatchSize)*o.PublishTimeout)
	}
	return errs
}

func (o CoordinatorConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	durationIn := func(key string, v, lo, hi time.Duration) {
		if v < lo || v > hi {
			add("coordinator.%s %s must be between %s and %s", key, v, lo, hi)
		}
	}
	intIn := func(key string, v, lo, hi int) {
		if v < lo || v > hi {
			add("coordinator.%s %d must be between %d and %d", key, v, lo, hi)
		}
	}
	durationIn("poll_interval", o.PollInterval, MinCoordinatorPollInterval, MaxCoordinatorPollInterval)
	intIn("batch_size", o.BatchSize, MinCoordinatorBatchSize, MaxCoordinatorBatchSize)
	intIn("reclaim_batch_size", o.ReclaimBatchSize, MinCoordinatorBatchSize, MaxCoordinatorBatchSize)
	durationIn("stale_dispatch_after", o.StaleDispatchAfter, MinCoordinatorStaleDispatchAfter, MaxCoordinatorStaleDispatchAfter)
	intIn("max_redispatches", o.MaxRedispatches, 0, MaxCoordinatorRedispatches)
	durationIn("retry_backoff_base", o.RetryBackoffBase, MinCoordinatorRetryBackoff, MaxCoordinatorRetryBackoffBase)
	if o.RetryBackoffMax < max(o.RetryBackoffBase, MinCoordinatorRetryBackoff) || o.RetryBackoffMax > MaxCoordinatorRetryBackoffMax {
		add("coordinator.retry_backoff_max %s must be between retry_backoff_base and %s", o.RetryBackoffMax, MaxCoordinatorRetryBackoffMax)
	}
	return errs
}

func (w WorkerConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	durationIn := func(key string, v, lo, hi time.Duration) {
		if v < lo || v > hi {
			add("worker.%s %s must be between %s and %s", key, v, lo, hi)
		}
	}
	if w.Concurrency < MinWorkerConcurrency || w.Concurrency > MaxWorkerConcurrency {
		add("worker.concurrency %d must be between %d and %d", w.Concurrency, MinWorkerConcurrency, MaxWorkerConcurrency)
	}
	durationIn("lease_duration", w.LeaseDuration, MinWorkerLeaseDuration, MaxWorkerLeaseDuration)
	durationIn("renew_interval", w.RenewInterval, MinWorkerRenewInterval, MaxWorkerRenewInterval)
	if w.RenewInterval > 0 && 2*w.RenewInterval > w.LeaseDuration {
		add("worker.renew_interval %s must be at most half of worker.lease_duration %s", w.RenewInterval, w.LeaseDuration)
	}
	durationIn("handler_timeout", w.HandlerTimeout, MinWorkerHandlerTimeout, MaxWorkerHandlerTimeout)
	durationIn("store_timeout", w.StoreTimeout, MinWorkerStoreTimeout, MaxWorkerStoreTimeout)
	if w.StoreTimeout > w.LeaseDuration-w.RenewInterval {
		add("worker.store_timeout %s must be at most worker.lease_duration - worker.renew_interval (%s)", w.StoreTimeout, w.LeaseDuration-w.RenewInterval)
	}
	durationIn("fetch_max_wait", w.FetchMaxWait, MinWorkerFetchMaxWait, MaxWorkerFetchMaxWait)
	if sum := w.FetchMaxWait + w.RenewInterval + w.StoreTimeout; sum >= WorkerConsumerAckWait {
		add("worker.fetch_max_wait + worker.renew_interval + worker.store_timeout (%s) must be below the consumer AckWait %s", sum, WorkerConsumerAckWait)
	}
	durationIn("nak_delay", w.NakDelay, MinWorkerNakDelay, MaxWorkerNakDelay)
	durationIn("drain_deadline", w.DrainDeadline, MinWorkerDrainDeadline, MaxWorkerDrainDeadline)
	durationIn("retry_backoff_base", w.RetryBackoffBase, MinWorkerRetryBackoff, MaxWorkerRetryBackoffBase)
	if w.RetryBackoffMax < max(w.RetryBackoffBase, MinWorkerRetryBackoff) || w.RetryBackoffMax > MaxWorkerRetryBackoffMax {
		add("worker.retry_backoff_max %s must be between retry_backoff_base and %s", w.RetryBackoffMax, MaxWorkerRetryBackoffMax)
	}
	if strings.TrimSpace(w.FixtureRoot) == "" {
		add("worker.fixture_root is required")
	}
	for _, f := range []struct{ key, val string }{{"fixture_root", w.FixtureRoot}, {"staging_root", w.StagingRoot}} {
		if strings.ContainsAny(f.val, "\x00\n\r") {
			add("worker.%s must be a single directory path", f.key)
		}
	}
	if w.MaxInputBytes < MinWorkerMaxInputBytes || w.MaxInputBytes > MaxWorkerMaxInputBytes {
		add("worker.max_input_bytes %d must be between %d and %d", w.MaxInputBytes, MinWorkerMaxInputBytes, MaxWorkerMaxInputBytes)
	}
	return errs
}

func parseLogLevel(s string) (slog.Level, error) {
	switch s {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("%q must be one of debug, info, warn, error", s)
}

func validateNATSURL(raw string) error {
	if raw == "" {
		return errors.New("must not be empty")
	}
	if strings.Contains(raw, ",") {
		return errors.New("multiple server URLs are not supported in P0")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("is not a valid URL")
	}
	if u.Scheme != "nats" && u.Scheme != "tls" {
		return fmt.Errorf("scheme %q must be nats or tls", u.Scheme)
	}
	if u.User != nil {
		return errors.New("must not embed credentials; use nats.user and a password file")
	}
	if u.Hostname() == "" {
		return errors.New("must include a host")
	}
	if u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("must not include a path, query or fragment")
	}
	return nil
}
