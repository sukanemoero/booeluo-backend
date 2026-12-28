package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// IngestionConfig configures the worker-ingestion role (P1 storage plan):
// it uploads staged_upload inputs to the Booru through its HTTP API,
// verifies the stored original and binds the asset revision to the post.
// The Booru client itself is configured in the booru section
// (DependencyBooru).
type IngestionConfig struct {
	// Postgres optionally overrides the top-level postgres baseline for
	// this role (ingestion.postgres; see PostgresOverride).
	Postgres PostgresOverride `yaml:"postgres"`
	// Worker holds the shared worker runtime settings of this role (same
	// keys, defaults and rules as the embedding worker section; fixture_root
	// is unused; staging_root is required).
	Worker WorkerConfig `yaml:"worker"`
	// VisibilityWindow is how long, after the upload timeout of an
	// uncertain send has passed, the worker still only reconciles by
	// lookup before it may re-send the identical bytes (Moebooru commits a
	// post that was still in flight about a second later). A re-send never
	// happens before last_send_at + booru.http.upload_timeout +
	// visibility_window.
	VisibilityWindow time.Duration `yaml:"visibility_window"`
	// MaxSends bounds the sends of one upload operation across all
	// attempts (first send + tagless re-sends); afterwards the storage
	// becomes unresolved.
	MaxSends int `yaml:"max_sends"`
}

// Ingestion bounds and defaults (role worker-ingestion). The worker
// runtime settings (ingestion.worker.*) share the embedding worker's bounds
// (MinWorker*/MaxWorker*): the ingestion consumer has the same JetStream
// contract.
const (
	DefaultIngestionVisibilityWindow = 30 * time.Second
	MinIngestionVisibilityWindow     = time.Second
	MaxIngestionVisibilityWindow     = 10 * time.Minute
	DefaultIngestionMaxSends         = 3
	MinIngestionMaxSends             = 1
	MaxIngestionMaxSends             = 10
	// DefaultIngestionHandlerTimeout is longer than the embedding worker's
	// (2m): one attempt may upload (booru.http.upload_timeout, default 5m)
	// and then read the post and its stored original back
	// (booru.http.request_timeout, default 30s). worker-ingestion refuses
	// to start unless handler_timeout > upload_timeout + request_timeout.
	// S2: plus the security gate (security.clamav.scan_timeout + 2 x
	// connect_timeout + security.decoder.timeout, default 1m40s): 8m.
	DefaultIngestionHandlerTimeout = 8 * time.Minute
	// DefaultIngestionRetryBackoffBase is larger than the embedding
	// worker's (2s) to space out transient Booru failures. The wait before
	// re-sending an uncertain upload (booru.http.upload_timeout +
	// ingestion.visibility_window) does not depend on it: the waiting
	// attempt (booru_reconcile_wait) sets the retry delay to at least the
	// remaining wait (worker.TransientAfter).
	DefaultIngestionRetryBackoffBase = 30 * time.Second
)

// defaultIngestion returns the ingestion defaults applied before the YAML
// file: the embedding worker's runtime defaults except handler_timeout,
// retry_backoff_base and fixture_root (unused), no staging_root (required,
// deployment specific).
func defaultIngestion() IngestionConfig {
	return IngestionConfig{
		Worker: WorkerConfig{
			Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
			HandlerTimeout: DefaultIngestionHandlerTimeout, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
			NakDelay: 5 * time.Second, DrainDeadline: 15 * time.Second,
			RetryBackoffBase: DefaultIngestionRetryBackoffBase, RetryBackoffMax: 5 * time.Minute, MaxInputBytes: 64 << 20,
		},
		VisibilityWindow: DefaultIngestionVisibilityWindow,
		MaxSends:         DefaultIngestionMaxSends,
	}
}

// ingestionEnvBindings returns the BOOELUO_INGESTION_* overrides of the
// ingestion section (ingestion.postgres is bound by the module resolver as
// BOOELUO_INGESTION_POSTGRES_*). They are applied for every role, like the
// other sections' bindings; only worker-ingestion keeps the section.
func ingestionEnvBindings(c *IngestionConfig) []envBinding {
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
	w := &c.Worker
	return []envBinding{
		{"INGESTION_WORKER_CONCURRENCY", integer(&w.Concurrency)},
		{"INGESTION_WORKER_LEASE_DURATION", duration(&w.LeaseDuration)},
		{"INGESTION_WORKER_RENEW_INTERVAL", duration(&w.RenewInterval)},
		{"INGESTION_WORKER_HANDLER_TIMEOUT", duration(&w.HandlerTimeout)},
		{"INGESTION_WORKER_STORE_TIMEOUT", duration(&w.StoreTimeout)},
		{"INGESTION_WORKER_FETCH_MAX_WAIT", duration(&w.FetchMaxWait)},
		{"INGESTION_WORKER_NAK_DELAY", duration(&w.NakDelay)},
		{"INGESTION_WORKER_DRAIN_DEADLINE", duration(&w.DrainDeadline)},
		{"INGESTION_WORKER_RETRY_BACKOFF_BASE", duration(&w.RetryBackoffBase)},
		{"INGESTION_WORKER_RETRY_BACKOFF_MAX", duration(&w.RetryBackoffMax)},
		{"INGESTION_WORKER_STAGING_ROOT", str(&w.StagingRoot)},
		{"INGESTION_WORKER_MAX_INPUT_BYTES", integer64(&w.MaxInputBytes)},
		{"INGESTION_VISIBILITY_WINDOW", duration(&c.VisibilityWindow)},
		{"INGESTION_MAX_SENDS", integer(&c.MaxSends)},
	}
}

// validate checks the ingestion section on its own: the worker runtime
// rules of the embedding worker (reported as ingestion.worker.*), a
// required staging_root, and the send policy.
func (c IngestionConfig) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	// The shared worker rules require fixture_root, which this role does
	// not use: validate with a placeholder and report every finding under
	// the ingestion.worker prefix.
	w := c.Worker
	if strings.TrimSpace(w.FixtureRoot) == "" {
		w.FixtureRoot = DefaultWorkerFixtureRoot
	}
	for _, err := range w.validate() {
		errs = append(errs, errors.New(strings.ReplaceAll(err.Error(), "worker.", "ingestion.worker.")))
	}
	if strings.TrimSpace(c.Worker.StagingRoot) == "" {
		add("ingestion.worker.staging_root is required (the staging volume, read-only)")
	}
	if c.VisibilityWindow < MinIngestionVisibilityWindow || c.VisibilityWindow > MaxIngestionVisibilityWindow {
		add("ingestion.visibility_window %s must be between %s and %s", c.VisibilityWindow, MinIngestionVisibilityWindow, MaxIngestionVisibilityWindow)
	}
	if c.MaxSends < MinIngestionMaxSends || c.MaxSends > MaxIngestionMaxSends {
		add("ingestion.max_sends %d must be between %d and %d", c.MaxSends, MinIngestionMaxSends, MaxIngestionMaxSends)
	}
	return errs
}

// validateIngestion checks the ingestion section together with the
// settings of other sections it depends on (shutdown budget, connection
// pool), exactly like the embedding worker's rules.
func (c *Config) validateIngestion() []error {
	settings:=c.Ingestion
	// The verify-only runtime never opens an upload staging directory.
	if c.CoreNativeOnlyWorker(){settings.Worker.StagingRoot=DefaultWorkerFixtureRoot}
	errs := settings.validate()
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	w := c.Ingestion.Worker
	if w.DrainDeadline > 0 && w.StoreTimeout > 0 && c.Shutdown.Timeout <= w.DrainDeadline+2*w.StoreTimeout {
		add("shutdown.timeout %s must exceed ingestion.worker.drain_deadline + 2 x ingestion.worker.store_timeout (%s)",
			c.Shutdown.Timeout, w.DrainDeadline+2*w.StoreTimeout)
	}
	if c.Postgres.MaxConns > 0 && c.Postgres.MaxConns < 2*w.Concurrency+1 {
		add("%s %d must be at least 2 x ingestion.worker.concurrency + 1 (%d): each attempt renews its lease while its handler works",
			c.postgresSettingName("max_conns"), c.Postgres.MaxConns, 2*w.Concurrency+1)
	}
	return errs
}

// ingestionCrossRoleErrors is the ingestion part of crossRoleErrors (roles
// api and worker-ingestion, one file configuring both):
// ingestion.worker.max_input_bytes >= api.uploads.max_bytes when the api
// accepts uploads and the ingestion worker reads staged inputs; otherwise
// an accepted upload could never be stored.
func ingestionCrossRoleErrors(c *Config) []error {
	if c.Role != RoleAPI && c.Role != RoleWorkerIngestion {
		return nil
	}
	u, w := c.API.Uploads, c.Ingestion.Worker
	if u.Enabled && w.StagingRoot != "" && w.MaxInputBytes < u.MaxBytes {
		return []error{fmt.Errorf("ingestion.worker.max_input_bytes %d must be at least api.uploads.max_bytes %d: the ingestion worker could not read accepted uploads",
			w.MaxInputBytes, u.MaxBytes)}
	}
	return nil
}
