package config

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// DefaultAPIListenAddress binds the API to the loopback interface. A
// container sets BOOELUO_API_LISTEN_ADDRESS=0.0.0.0:8080 and publishes the
// port on the host loopback only.
const DefaultAPIListenAddress = "127.0.0.1:8080"

// API role bounds.
const (
	MinAPIMaxBodyBytes      = 1 << 10
	MaxAPIMaxBodyBytes      = 1 << 20
	MinAPITimeout           = time.Second
	MaxAPIReadHeaderTimeout = time.Minute
	MaxAPIReadTimeout       = 5 * time.Minute
	MaxAPIWriteTimeout      = 5 * time.Minute
	MaxAPIIdleTimeout       = 10 * time.Minute
	MaxAPIRequestTimeout    = 2 * time.Minute
	MinAPIPageSize          = 1
	// MaxAPIPageSize matches the job listing limit of the persistence
	// adapter (postgres.MaxJobPage; checked by a unit test there).
	MaxAPIPageSize          = 500
	MinAPISSEPollInterval   = 100 * time.Millisecond
	MaxAPISSEPollInterval   = 30 * time.Second
	MinAPISSEKeepalive      = time.Second
	MaxAPISSEKeepalive      = 5 * time.Minute
	MinAPISSEMaxDuration    = time.Minute
	MaxAPISSEMaxDuration    = 24 * time.Hour
	MinAPISSEMaxConnections = 1
	MaxAPISSEMaxConnections = 10000
	MinAPISSEBatchSize      = 1
	// MaxAPISSEBatchSize matches postgres.MaxEventPage.
	MaxAPISSEBatchSize = 1000
	MaxAPIPrincipals   = 32
	// MinAPITokenLen and MaxAPITokenLen bound bearer tokens read from token
	// files (printable ASCII without spaces). 32 characters of a random
	// alphanumeric token carry about 190 bits.
	MinAPITokenLen = 32
	MaxAPITokenLen = 1024

	// Staged upload bounds (api.uploads). MaxAPIUploadMaxBytes stays well
	// below the worker's input read bound limit (MaxWorkerMaxInputBytes);
	// worker.max_input_bytes must be at least api.uploads.max_bytes.
	MinAPIUploadMaxBytes  = 64
	MaxAPIUploadMaxBytes  = 256 << 20
	MinAPIUploadMaxPixels = 1
	MaxAPIUploadMaxPixels = 1 << 28
	MaxAPIUploadQuota     = 1 << 40
	// Cleanup bounds (api.uploads.cleanup). MinAPICleanupOrphanGrace
	// exceeds the longest possible upload (MaxAPIReadTimeout +
	// MaxAPIRequestTimeout), so a file that is still being committed is
	// never taken for an orphan. MaxAPICleanupBatchSize matches
	// cleanup.MaxBatchSize and postgres.MaxStagedLookup (checked by a unit
	// test in cmd/api).
	MinAPICleanupInterval    = time.Second
	MaxAPICleanupInterval    = time.Hour
	MinAPICleanupOrphanGrace = 10 * time.Minute
	MaxAPICleanupOrphanGrace = 7 * 24 * time.Hour
	MinAPICleanupRetention   = time.Minute
	MaxAPICleanupRetention   = 90 * 24 * time.Hour
	// api.uploads.cleanup.failed_unsent_retention: at least
	// cleanup.retention (checked against it, not a constant), at most a
	// year; 0 is not allowed (no "never": an input kept forever pins its
	// owner's staging share).
	DefaultAPICleanupFailedUnsentRetention = 7 * 24 * time.Hour
	MaxAPICleanupFailedUnsentRetention     = 365 * 24 * time.Hour
	MinAPICleanupBatchSize                 = 1
	MaxAPICleanupBatchSize                 = 1000
	// DefaultStagingRoot is where the Compose deployment mounts the staging
	// volume (read-write in api, read-only in worker-embedding).
	DefaultStagingRoot = "/var/lib/booeluo/staging"
)

// API principal roles.
const (
	APIRoleClient = "client"
	APIRoleAdmin  = "admin"
)

var (
	// principalNameRe is also a valid jobs principal (stored with every
	// accepted job) and maps to an environment variable name.
	principalNameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	tokenRe         = regexp.MustCompile(`^[\x21-\x7e]+$`)
)

// APIConfig configures the HTTP API role.
type APIConfig struct {
	// RateLimitRPM bounds process-local HTTP admission per principal and route
	// class (API, media, stream). Zero disables request-rate throttling, never
	// auth or distributed PostgreSQL quotas.
	RateLimitRPM int                   `yaml:"rate_limit_rpm"`
	AIManagement APIAIManagementConfig `yaml:"ai_management"`
	// Postgres optionally overrides the top-level postgres baseline for this
	// role; see PostgresOverride.
	Postgres PostgresOverride `yaml:"postgres"`
	// ListenAddress is host:port (default 127.0.0.1:8080).
	ListenAddress string `yaml:"listen_address"`
	// Principals are the callers allowed to use the API. Each has a role
	// and a bearer token (token_file recommended, or token).
	Principals []APIPrincipal `yaml:"principals"`
	// TLS optionally serves HTTPS directly (off by default; a TLS
	// terminating reverse proxy is the alternative).
	TLS APITLSConfig `yaml:"tls"`
	// MaxBodyBytes bounds request bodies.
	MaxBodyBytes int64 `yaml:"max_body_bytes"`
	// Server timeouts (net/http). WriteTimeout is lifted per request for
	// SSE streams, which are bounded by SSE.MaxDuration instead.
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ReadTimeout       time.Duration `yaml:"read_timeout"`
	WriteTimeout      time.Duration `yaml:"write_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	// RequestTimeout bounds the handling (database work) of one non-stream
	// request; it must be below WriteTimeout.
	RequestTimeout time.Duration `yaml:"request_timeout"`
	// DefaultPageSize and MaxPageSize bound job listings.
	DefaultPageSize int          `yaml:"default_page_size"`
	MaxPageSize     int          `yaml:"max_page_size"`
	SSE             APISSEConfig `yaml:"sse"`
	// Uploads configures POST /v1/uploads (staged mock inputs) and the
	// staging cleanup loop this role runs.
	Uploads APIUploadsConfig `yaml:"uploads"`
	// MetadataStaleAfter is the age of the last successful source metadata
	// observation after which job snapshots report available metadata as
	// stale (informational; nothing is refreshed automatically). Unset:
	// DefaultAPIMetadataStaleAfter. The api role has its own setting
	// because the metadata section is loaded by worker-metadata only
	// (environment: BOOELUO_API_METADATA_STALE_AFTER).
	MetadataStaleAfter time.Duration `yaml:"metadata_stale_after"`
	// MetadataRefreshMinInterval is the cooldown of POST
	// /v1/jobs/{id}/metadata/refresh for non-admin principals: a refresh
	// of an asset revision whose last metadata attempt (or refresh
	// request) is younger is refused with 429 metadata_refresh_too_soon.
	// Default DefaultAPIMetadataRefreshMinInterval; 0 disables it
	// (environment: BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL).
	MetadataRefreshMinInterval time.Duration `yaml:"metadata_refresh_min_interval"`
	// S7a (config_api_web.go): browser sessions, CORS, static UI, the Booru
	// BFF, media artifact reads and admin system views. All off by default.
	Docs    APIDocsConfig    `yaml:"docs"`
	Session APISessionConfig `yaml:"session"`
	CORS    APICORSConfig    `yaml:"cors"`
	UI      APIUIConfig      `yaml:"ui"`
	Booru   APIBooruConfig   `yaml:"booru"`
	Media   APIMediaConfig   `yaml:"media"`
	System  APISystemConfig  `yaml:"system"`
}

// Bounds and default of api.metadata_refresh_min_interval.
const (
	DefaultAPIMetadataRefreshMinInterval = time.Minute
	MaxAPIMetadataRefreshMinInterval     = 24 * time.Hour
)

// Bounds and default of api.metadata_stale_after.
const (
	DefaultAPIMetadataStaleAfter = 30 * 24 * time.Hour
	MinAPIMetadataStaleAfter     = time.Minute
	MaxAPIMetadataStaleAfter     = 10 * 365 * 24 * time.Hour
)

// MetadataStale returns the effective api.metadata_stale_after.
func (a APIConfig) MetadataStale() time.Duration {
	if a.MetadataStaleAfter == 0 {
		return DefaultAPIMetadataStaleAfter
	}
	return a.MetadataStaleAfter
}

// APIUploadsConfig configures staged mock uploads. Staging is bounded
// scratch storage for mock inputs, never permanent image storage.
type APIUploadsConfig struct {
	// DefaultPlan is the plan of an upload that does not select one with
	// ?plan= (default p0-embedding-v1, so existing clients are unchanged).
	DefaultPlan string `yaml:"default_plan"`
	// Enabled turns POST /v1/uploads and the cleanup loop on (default
	// off).
	Enabled bool `yaml:"enabled"`
	// StagingRoot is the staging directory (absolute; must exist and be
	// writable). Workers mount the same directory read-only as
	// worker.staging_root.
	StagingRoot string `yaml:"staging_root"`
	// MaxBytes bounds one upload body.
	MaxBytes int64 `yaml:"max_bytes"`
	// MaxPixels bounds width x height read from the image header.
	MaxPixels int64 `yaml:"max_pixels"`
	// AllowedFormats lists accepted formats: png, jpeg, ppm.
	AllowedFormats []string `yaml:"allowed_formats"`
	// QuotaBytes bounds the staged bytes (finalized files plus uploads in
	// progress); at least MaxBytes.
	QuotaBytes int64 `yaml:"quota_bytes"`
	// MaxBytesPerPrincipal bounds the staged bytes one non-admin principal
	// holds (its retained inputs plus its uploads in progress), so one
	// client cannot fill the global quota. 0 (default) derives it:
	// max(MaxBytes, QuotaBytes/4). Otherwise MaxBytes..QuotaBytes.
	// Admins are bound by the global quota only.
	MaxBytesPerPrincipal int64 `yaml:"max_bytes_per_principal"`
	// MaxFilesPerPrincipal bounds the number of staged inputs one non-admin
	// principal holds. 0 (default): DefaultAPIUploadMaxFilesPerPrincipal.
	MaxFilesPerPrincipal int                     `yaml:"max_files_per_principal"`
	Cleanup              APIStagingCleanupConfig `yaml:"cleanup"`
}

// Per-principal staging bounds (api.uploads.max_files_per_principal).
const (
	DefaultAPIUploadMaxFilesPerPrincipal = 10000
	MaxAPIUploadMaxFilesPerPrincipal     = 1 << 20
	// apiUploadPrincipalShare is the default per-principal share of the
	// global quota (1/apiUploadPrincipalShare).
	apiUploadPrincipalShare = 4
)

// PrincipalMaxBytes returns the effective api.uploads.max_bytes_per_principal.
func (u APIUploadsConfig) PrincipalMaxBytes() int64 {
	if u.MaxBytesPerPrincipal == 0 {
		return max(u.MaxBytes, u.QuotaBytes/apiUploadPrincipalShare)
	}
	return u.MaxBytesPerPrincipal
}

// PrincipalMaxFiles returns the effective api.uploads.max_files_per_principal.
func (u APIUploadsConfig) PrincipalMaxFiles() int {
	if u.MaxFilesPerPrincipal == 0 {
		return DefaultAPIUploadMaxFilesPerPrincipal
	}
	return u.MaxFilesPerPrincipal
}

// APIStagingCleanupConfig configures the staging reconciliation loop.
type APIStagingCleanupConfig struct {
	// ReleaseTransformed allows releasing the staged original of a
	// staged_upload whose stored bytes differ from the submitted bytes
	// (default false: kept until a retention policy is approved).
	ReleaseTransformed bool `yaml:"release_transformed"`
	// Interval is the wait between cleanup ticks.
	Interval time.Duration `yaml:"interval"`
	// OrphanGrace is the minimum age of an unregistered file or a stale
	// temporary file before removal.
	OrphanGrace time.Duration `yaml:"orphan_grace"`
	// Retention keeps an input after its last job activity (so a failed
	// job can still be retried) before it is released and its file removed.
	Retention time.Duration `yaml:"retention"`
	// FailedUnsentRetention keeps a storage-plan input that never sent
	// anything to the Booru but has a failed job (Booru misconfigured,
	// ingestion worker absent until the attempts ran out) after its last
	// job activity before it is discarded, so the operator can fix the
	// cause and retry. Inputs whose jobs were all canceled use Retention.
	// Retention .. MaxAPICleanupFailedUnsentRetention (default
	// DefaultAPICleanupFailedUnsentRetention).
	FailedUnsentRetention time.Duration `yaml:"failed_unsent_retention"`
	// BatchSize bounds removals plus releases per tick.
	BatchSize int `yaml:"batch_size"`
}

// APIPrincipal is one API caller.
type APIPrincipal struct {
	// Name identifies the caller; it is stored with the jobs it submits.
	Name string `yaml:"name"`
	// Role is client (own jobs) or admin (all jobs, management endpoints).
	Role string `yaml:"role"`
	// TokenFile holds the bearer token (a single line). Override with
	// BOOELUO_API_PRINCIPAL_<NAME>_TOKEN_FILE.
	TokenFile string `yaml:"token_file"`
	// Token is the bearer token given directly (YAML token or
	// BOOELUO_API_PRINCIPAL_<NAME>_TOKEN). TokenFile wins when both are
	// set. After Load it holds the resolved token.
	Token Secret `yaml:"token"`
}

// APITLSConfig enables HTTPS on the listener: a certificate (chain) and its
// key, each from a file, an inline PEM value or the TLS directory Dir
// (tls.crt, tls.key; a file wins over the directory key, which wins over the
// inline value). Set both or neither.
type APITLSConfig struct {
	CertFile          string `yaml:"cert_file"`
	Cert              Secret `yaml:"cert"`
	KeyFile           string `yaml:"key_file"`
	Key               Secret `yaml:"key"`
	ClientCAFile      string `yaml:"client_ca_file"`
	ClientCA          Secret `yaml:"client_ca"`
	RequireClientCert bool   `yaml:"require_client_cert"`
	// HealthcheckCertFile and HealthcheckKeyFile are the client identity
	// `api -healthcheck` presents to this listener. RequireClientCert has no
	// loopback exemption, so the probe needs one (clientAuth, issued by the
	// client CA). The serving process never reads them. Set both or neither.
	HealthcheckCertFile string `yaml:"healthcheck_cert_file"`
	HealthcheckKeyFile  string `yaml:"healthcheck_key_file"`
	Dir                 string `yaml:"dir"`
	// Material is the resolved certificate and key (filled by Load).
	Material TLSMaterial `yaml:"-"`
}

// Enabled reports whether the listener serves TLS.
func (t APITLSConfig) Enabled() bool {
	return t.CertFile != "" || t.KeyFile != "" || t.Dir != "" || !t.Cert.Empty() || !t.Key.Empty() || !t.Material.Empty()
}

// APISSEConfig bounds the server-sent event streams.
type APISSEConfig struct {
	// PollInterval is the database polling interval per stream.
	PollInterval time.Duration `yaml:"poll_interval"`
	// KeepaliveInterval is the silence after which a comment line is sent
	// (checked at each poll, so at least PollInterval).
	KeepaliveInterval time.Duration `yaml:"keepalive_interval"`
	// MaxDuration closes a stream after this time; clients reconnect with
	// Last-Event-ID.
	MaxDuration time.Duration `yaml:"max_duration"`
	// MaxConnections bounds concurrent streams of the process.
	MaxConnections int `yaml:"max_connections"`
	// BatchSize bounds events read per poll.
	BatchSize int `yaml:"batch_size"`
}

// principalEnvName returns the token file override variable (without the
// BOOELUO_ prefix) of a principal.
func principalEnvName(name string) string {
	return principalTokenEnvName(name) + "_FILE"
}

// principalTokenEnvName returns the direct token variable (without the
// BOOELUO_ prefix) of a principal.
func principalTokenEnvName(name string) string {
	return "API_PRINCIPAL_" + strings.ToUpper(name) + "_TOKEN"
}

func (a APIConfig) validate() []error {
	return a.validateWithMode(false)
}

func (a APIConfig) validateWithMode(integrated bool) []error {
	var errs []error
	if a.RateLimitRPM < 0 || a.RateLimitRPM > 600000 {
		errs = append(errs, fmt.Errorf("api.rate_limit_rpm must be between 0 and 600000"))
	}
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	durationIn := func(key string, v, lo, hi time.Duration) {
		if v < lo || v > hi {
			add("api.%s %s must be between %s and %s", key, v, lo, hi)
		}
	}
	intIn := func(key string, v, lo, hi int) {
		if v < lo || v > hi {
			add("api.%s %d must be between %d and %d", key, v, lo, hi)
		}
	}

	if err := validateListenAddress(a.ListenAddress); err != nil {
		add("api.listen_address %q: %v", a.ListenAddress, err)
	}
	if !integrated && (len(a.Principals) == 0 || len(a.Principals) > MaxAPIPrincipals) {
		add("api.principals must list 1..%d principals", MaxAPIPrincipals)
	}
	names := map[string]bool{}
	tokens := map[string]string{}
	for i, p := range a.Principals {
		if !principalNameRe.MatchString(p.Name) {
			add("api.principals[%d].name %q must match %s", i, p.Name, principalNameRe)
		} else if names[p.Name] {
			add("api.principals[%d].name %q is duplicated", i, p.Name)
		}
		names[p.Name] = true
		if p.Role != APIRoleClient && p.Role != APIRoleAdmin {
			add("api.principals[%d].role %q must be client or admin", i, p.Role)
		}
		if strings.ContainsAny(p.TokenFile, "\x00\n\r") {
			add("api.principals[%d].token_file must be a single file path", i)
		}
		if p.Token.Empty() {
			add("api.principals[%d] (%s) has no token (token_file / BOOELUO_%s, or token / BOOELUO_%s)",
				i, p.Name, principalEnvName(p.Name), principalTokenEnvName(p.Name))
			continue
		}
		if prev, dup := tokens[p.Token.Reveal()]; dup {
			add("api.principals %q and %q share a token; every principal needs its own", prev, p.Name)
		}
		tokens[p.Token.Reveal()] = p.Name
	}
	t := a.TLS
	for _, f := range []struct{ key, val string }{{"cert_file", t.CertFile}, {"key_file", t.KeyFile}, {"dir", t.Dir}} {
		if strings.ContainsAny(f.val, "\x00\n\r") {
			add("api.tls.%s must be a single path", f.key)
		}
	}
	if !t.Material.paired() || t.Enabled() && t.Material.Empty() {
		add("api.tls certificate and key must be set together (cert/cert_file/dir tls.crt and key/key_file/dir tls.key)")
	}
	if a.MaxBodyBytes < MinAPIMaxBodyBytes || a.MaxBodyBytes > MaxAPIMaxBodyBytes {
		add("api.max_body_bytes %d must be between %d and %d", a.MaxBodyBytes, MinAPIMaxBodyBytes, MaxAPIMaxBodyBytes)
	}
	durationIn("read_header_timeout", a.ReadHeaderTimeout, MinAPITimeout, MaxAPIReadHeaderTimeout)
	durationIn("read_timeout", a.ReadTimeout, MinAPITimeout, MaxAPIReadTimeout)
	durationIn("write_timeout", a.WriteTimeout, MinAPITimeout, MaxAPIWriteTimeout)
	durationIn("idle_timeout", a.IdleTimeout, MinAPITimeout, MaxAPIIdleTimeout)
	durationIn("request_timeout", a.RequestTimeout, MinAPITimeout, MaxAPIRequestTimeout)
	if a.ReadHeaderTimeout > a.ReadTimeout {
		add("api.read_header_timeout %s must not exceed api.read_timeout %s", a.ReadHeaderTimeout, a.ReadTimeout)
	}
	if a.RequestTimeout >= a.WriteTimeout {
		add("api.request_timeout %s must be below api.write_timeout %s so errors can still be written", a.RequestTimeout, a.WriteTimeout)
	}
	intIn("max_page_size", a.MaxPageSize, MinAPIPageSize, MaxAPIPageSize)
	intIn("default_page_size", a.DefaultPageSize, MinAPIPageSize, MaxAPIPageSize)
	if a.DefaultPageSize > a.MaxPageSize {
		add("api.default_page_size %d must not exceed api.max_page_size %d", a.DefaultPageSize, a.MaxPageSize)
	}
	s := a.SSE
	durationIn("sse.poll_interval", s.PollInterval, MinAPISSEPollInterval, MaxAPISSEPollInterval)
	durationIn("sse.keepalive_interval", s.KeepaliveInterval, MinAPISSEKeepalive, MaxAPISSEKeepalive)
	durationIn("sse.max_duration", s.MaxDuration, MinAPISSEMaxDuration, MaxAPISSEMaxDuration)
	// Keepalives are checked at each poll, so a shorter keepalive interval
	// could never be honored.
	if s.KeepaliveInterval < s.PollInterval {
		add("api.sse.keepalive_interval %s must be at least api.sse.poll_interval %s", s.KeepaliveInterval, s.PollInterval)
	}
	intIn("sse.max_connections", s.MaxConnections, MinAPISSEMaxConnections, MaxAPISSEMaxConnections)
	intIn("sse.batch_size", s.BatchSize, MinAPISSEBatchSize, MaxAPISSEBatchSize)
	if a.MetadataStaleAfter != 0 {
		durationIn("metadata_stale_after", a.MetadataStaleAfter, MinAPIMetadataStaleAfter, MaxAPIMetadataStaleAfter)
	}
	durationIn("metadata_refresh_min_interval", a.MetadataRefreshMinInterval, 0, MaxAPIMetadataRefreshMinInterval)
	errs = append(errs, a.Uploads.validate()...)
	return errs
}

func (u APIUploadsConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	durationIn := func(key string, v, lo, hi time.Duration) {
		if v < lo || v > hi {
			add("api.uploads.cleanup.%s %s must be between %s and %s", key, v, lo, hi)
		}
	}
	if u.Enabled && (!filepath.IsAbs(u.StagingRoot) || filepath.Clean(u.StagingRoot) == "/") {
		add("api.uploads.staging_root %q must be an absolute directory path (not /) when uploads are enabled", u.StagingRoot)
	}
	if strings.ContainsAny(u.StagingRoot, "\x00\n\r") {
		add("api.uploads.staging_root must be a single directory path")
	}
	if u.MaxBytes < MinAPIUploadMaxBytes || u.MaxBytes > MaxAPIUploadMaxBytes {
		add("api.uploads.max_bytes %d must be between %d and %d", u.MaxBytes, MinAPIUploadMaxBytes, MaxAPIUploadMaxBytes)
	}
	if u.MaxPixels < MinAPIUploadMaxPixels || u.MaxPixels > MaxAPIUploadMaxPixels {
		add("api.uploads.max_pixels %d must be between %d and %d", u.MaxPixels, MinAPIUploadMaxPixels, MaxAPIUploadMaxPixels)
	}
	if u.QuotaBytes < max(u.MaxBytes, MinAPIUploadMaxBytes) || u.QuotaBytes > MaxAPIUploadQuota {
		add("api.uploads.quota_bytes %d must be between api.uploads.max_bytes and %d", u.QuotaBytes, int64(MaxAPIUploadQuota))
	}
	if v := u.MaxBytesPerPrincipal; v != 0 && (v < u.MaxBytes || v > u.QuotaBytes) {
		add("api.uploads.max_bytes_per_principal %d must be 0 (derived: max(max_bytes, quota_bytes/%d)) or between api.uploads.max_bytes and api.uploads.quota_bytes",
			v, apiUploadPrincipalShare)
	}
	if v := u.MaxFilesPerPrincipal; v < 0 || v > MaxAPIUploadMaxFilesPerPrincipal {
		add("api.uploads.max_files_per_principal %d must be 0 (default %d) or between 1 and %d",
			v, DefaultAPIUploadMaxFilesPerPrincipal, MaxAPIUploadMaxFilesPerPrincipal)
	}
	formats, err := u.Formats()
	if err != nil {
		add("api.uploads.allowed_formats: %v", err)
	}
	if !jobs.IsUploadPlan(u.Plan()) {
		add("api.uploads.default_plan %q must be %s", u.DefaultPlan, uploadPlanList)
	} else if err == nil && jobs.StoresPermanently(u.Plan()) &&
		!slices.Contains(formats, media.PNG) && !slices.Contains(formats, media.JPEG) {
		add("api.uploads.default_plan %s accepts png and jpeg only; api.uploads.allowed_formats lists neither", u.Plan())
	}
	c := u.Cleanup
	durationIn("interval", c.Interval, MinAPICleanupInterval, MaxAPICleanupInterval)
	durationIn("orphan_grace", c.OrphanGrace, MinAPICleanupOrphanGrace, MaxAPICleanupOrphanGrace)
	durationIn("retention", c.Retention, MinAPICleanupRetention, MaxAPICleanupRetention)
	if v := c.FailedUnsentRetention; v < max(c.Retention, MinAPICleanupRetention) || v > MaxAPICleanupFailedUnsentRetention {
		add("api.uploads.cleanup.failed_unsent_retention %s must be between api.uploads.cleanup.retention (%s) and %s",
			v, c.Retention, MaxAPICleanupFailedUnsentRetention)
	}
	if c.BatchSize < MinAPICleanupBatchSize || c.BatchSize > MaxAPICleanupBatchSize {
		add("api.uploads.cleanup.batch_size %d must be between %d and %d", c.BatchSize, MinAPICleanupBatchSize, MaxAPICleanupBatchSize)
	}
	return errs
}

// uploadPlanList names the plans api.uploads.default_plan accepts
// (jobs.IsUploadPlan; never the metadata refresh plan).
var uploadPlanList = strings.Join(jobs.UploadPlanVersions(), ", ")

// DefaultUploadPlan is the default api.uploads.default_plan: the P0 plan,
// so clients that do not select a plan keep the P0 behavior.
const DefaultUploadPlan = jobs.P0PlanVersion

// Plan returns the effective default upload plan: DefaultPlan, or
// DefaultUploadPlan when it is unset.
func (u APIUploadsConfig) Plan() string {
	if u.DefaultPlan == "" {
		return DefaultUploadPlan
	}
	return u.DefaultPlan
}

// uploadsStorageEnv returns the environment bindings of the storage
// settings of api.uploads: BOOELUO_API_UPLOADS_DEFAULT_PLAN and
// BOOELUO_API_UPLOADS_CLEANUP_RELEASE_TRANSFORMED.
// applyEnv (load.go) appends them; an empty DefaultPlan means
// DefaultUploadPlan.
func uploadsStorageEnv(u *APIUploadsConfig) []envBinding {
	return []envBinding{
		{"API_UPLOADS_DEFAULT_PLAN", func(v string) error {
			if !jobs.IsUploadPlan(v) {
				return fmt.Errorf("must be %s", uploadPlanList)
			}
			u.DefaultPlan = v
			return nil
		}},
		{"API_UPLOADS_CLEANUP_RELEASE_TRANSFORMED", func(v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return errors.New("must be true or false")
			}
			u.Cleanup.ReleaseTransformed = b
			return nil
		}},
	}
}

// Formats returns the allowed formats: a non-empty list of distinct known
// formats.
func (u APIUploadsConfig) Formats() ([]media.Format, error) {
	if len(u.AllowedFormats) == 0 {
		return nil, fmt.Errorf("at least one format is required (%s)", formatNames())
	}
	out := make([]media.Format, 0, len(u.AllowedFormats))
	for _, s := range u.AllowedFormats {
		f := media.Format(s)
		if !f.Valid() {
			return nil, fmt.Errorf("%q is not one of %s", s, formatNames())
		}
		if slices.Contains(out, f) {
			return nil, fmt.Errorf("%q is listed twice", s)
		}
		out = append(out, f)
	}
	return out, nil
}

func formatNames() string {
	names := make([]string, len(media.Formats))
	for i, f := range media.Formats {
		names[i] = string(f)
	}
	return strings.Join(names, ", ")
}

func validateListenAddress(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("must be host:port")
	}
	if strings.ContainsAny(host, " /?#@") {
		return fmt.Errorf("invalid host")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	return nil
}

// resolveAPITokens resolves every principal's bearer token (token_file >
// token; each overridable by its BOOELUO_API_PRINCIPAL_<NAME>_TOKEN[_FILE]
// variable) and checks its format.
func resolveAPITokens(cfg *Config, r *secrets.Resolver) error {
	var errs []error
	for i := range cfg.API.Principals {
		p := &cfg.API.Principals[i]
		label := "api.principals[" + strconv.Itoa(i) + "] (" + strconv.Quote(p.Name) + ") token"
		src := secrets.Source{Name: label, Value: p.Token, File: p.TokenFile}
		if principalNameRe.MatchString(p.Name) {
			src.Env = EnvPrefix + principalTokenEnvName(p.Name)
		}
		v, err := r.Resolve(src, secrets.ModeLine)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if v.Empty() {
			p.Token = Secret{}
			continue // reported by validation
		}
		if s := v.Reveal(); len(s) < MinAPITokenLen || len(s) > MaxAPITokenLen || !tokenRe.MatchString(s) {
			errs = append(errs, fmt.Errorf("%s must hold %d..%d printable ASCII characters without spaces", label, MinAPITokenLen, MaxAPITokenLen))
			continue
		}
		p.Token = v
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	t := &cfg.API.TLS
	caItem := tlsItem{}
	if t.ClientCAFile != "" || !t.ClientCA.Empty() || t.RequireClientCert {
		caItem = tlsItem{name: "api.tls.client_ca", file: t.ClientCAFile, value: t.ClientCA, env: "API_TLS_CLIENT_CA", dirKey: secrets.TLSKeyCA}
	}
	m, err := resolveTLS(r, "api.tls", t.Dir, caItem,
		tlsItem{name: "api.tls.cert", file: t.CertFile, value: t.Cert, env: "API_TLS_CERT", dirKey: secrets.TLSKeyCert},
		tlsItem{name: "api.tls.key", file: t.KeyFile, value: t.Key, env: "API_TLS_KEY", dirKey: secrets.TLSKeyKey})
	if err != nil {
		return err
	}
	if (t.HealthcheckCertFile == "") != (t.HealthcheckKeyFile == "") {
		return errors.New("api.tls.healthcheck_cert_file and api.tls.healthcheck_key_file must be set together")
	}
	if t.RequireClientCert && len(m.CA) == 0 {
		return errors.New("api.tls.require_client_cert requires api.tls.client_ca_file, api.tls.client_ca, or ca.crt in api.tls.dir")
	}
	if t.Enabled() && len(m.Cert) == 0 {
		// e.g. a TLS directory with only ca.crt: the listener needs a
		// certificate and key, a CA alone is never used.
		return errors.New("api.tls is configured but yields no certificate and key: set cert_file/key_file, cert/key, or a dir containing tls.crt and tls.key (ca.crt is not used by the api)")
	}
	t.Material = m
	return nil
}
