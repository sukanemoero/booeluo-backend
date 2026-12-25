package config

// Integration C1 block (lead): sections `providers` (provider connection
// file, derivative artifact root, campaign budget ledger) and `vision`
// (worker-vision runtime), role worker-vision.
//
// The provider connection itself (endpoint, dialect, key file, TLS,
// models, routing) is validated by internal/infrastructure/providers
// (LoadConfig) from providers.config_file; this package only checks the
// shape so the config root never depends on adapter packages.

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"
)

// RoleWorkerVision runs the vision step of the p2 semantic plans.
const RoleWorkerVision Role = "worker-vision"

// ProvidersConfig configures provider-backed steps (worker-vision; the
// embed_image and index steps of worker-embedding) and the API's query
// embedder and text reranker.
type ProvidersConfig struct {
	// Managed enables database-owned configuration for new admissions and
	// exact-version runtime dispatch. A legacy config_file is optional;
	// when present it continues to serve existing legacy jobs.
	Managed ManagedProvidersConfig `yaml:"managed"`
	// Enabled is the global AI switch. Unset: AI is enabled exactly when
	// config_file is set (the behavior before the switch existed). false
	// disables every provider-backed feature even when a provider file is
	// configured, so the file can stay in place; true requires
	// config_file. Enabling AI never authorizes a paid call or an
	// external image transfer by itself: the budget account and the
	// per-asset transfer approval still decide.
	Enabled *bool `yaml:"enabled"`
	// ConfigFile is the provider YAML: the version-2 registry
	// (connections, profiles, budget accounts) or the legacy
	// single-connection file. Required for worker-vision.
	ConfigFile string `yaml:"config_file"`
	// SecretsDir anchors relative api_key_file and TLS file paths of the
	// provider file (default: the directory of config_file).
	SecretsDir string `yaml:"secrets_dir"`
	// ArtifactRoot is the read-only root of preprocessing derivatives
	// (the same directory as attributes.artifact_root).
	ArtifactRoot string `yaml:"artifact_root"`
	// Ledger is the legacy external campaign budget ledger. It is used
	// only with the legacy (unversioned) provider file; a version-2 file
	// uses the native PostgreSQL ledger and rejects ledger.script/dir.
	Ledger LedgerConfig `yaml:"ledger"`
}

// LedgerConfig locates the campaign ledger CLI.
type LedgerConfig struct {
	// Script is the ledger CLI (ledger.py). Required with a legacy
	// provider file.
	Script string `yaml:"script"`
	// Dir is passed as --ledger-dir. It is for local mocks only: the
	// workers refuse it unless the provider endpoint is loopback.
	Dir string `yaml:"dir"`
	// Python is the interpreter (default python3).
	Python string `yaml:"python"`
	// Phase is smoke (default) or campaign.
	Phase string `yaml:"phase"`
	// Timeout bounds one ledger call (default 30s).
	Timeout time.Duration `yaml:"timeout"`
}

// VisionConfig configures the worker-vision role.
type VisionConfig struct {
	// Postgres holds optional per-module PostgreSQL overrides for worker-vision.
	Postgres PostgresOverride `yaml:"postgres"`
	// Worker holds the shared worker runtime settings (fixture_root,
	// staging_root and max_input_bytes unused).
	Worker WorkerConfig `yaml:"worker"`
	// RegionMode selects when the p2-semantic-v3 region_detect and
	// compare_select steps run: always, characters (default: only when
	// the vision classification reports an ACG/mixed domain or a
	// character subject) or never.
	RegionMode string `yaml:"region_mode"`
	// CompareCandidates bounds the image-origin retrieval compare_select
	// plans pairs from (1..8, default 8; at most 8 pairs are planned).
	CompareCandidates int `yaml:"compare_candidates"`
}

func defaultProviders() ProvidersConfig {
	return ProvidersConfig{Ledger: LedgerConfig{Python: "python3", Phase: "smoke", Timeout: 30 * time.Second}}
}

func defaultVision() VisionConfig {
	return VisionConfig{RegionMode: "characters", CompareCandidates: 8, Worker: WorkerConfig{
		Concurrency: 1, LeaseDuration: 60 * time.Second, RenewInterval: 20 * time.Second,
		HandlerTimeout: 4 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
		NakDelay: 5 * time.Second, DrainDeadline: 15 * time.Second,
		RetryBackoffBase: 30 * time.Second, RetryBackoffMax: 10 * time.Minute, MaxInputBytes: 4 << 20,
	}}
}

// usesProviders reports whether role r reads the providers section. The
// migrate role reads the provider file only (to provision profiles, vector
// spaces and budget accounts); it never reads a provider key.
func (r Role) usesProviders() bool {
	return r == RoleWorkerVision || r == RoleWorkerEmbedding || r == RoleAPI || r == RoleMigrate
}

// ProvidersEnabled reports whether provider-backed features (AI) are
// enabled for this role.
func (c *Config) ProvidersEnabled() bool { return c.Providers.IsEnabled() }

// IsEnabled resolves the global AI switch (see Enabled).
func (p ProvidersConfig) IsEnabled() bool {
	if p.Enabled != nil {
		return *p.Enabled
	}
	return p.ConfigFile != "" || p.Managed.Enabled
}

func (p ProvidersConfig) validate(required bool) []error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if !p.IsEnabled() {
		if required {
			add("AI is disabled, but this role only runs provider steps: set providers.config_file or providers.managed.enabled (and not providers.enabled: false), or do not start this role")
		}
		return errs
	}
	if p.ConfigFile == "" && !p.Managed.Enabled {
		add("providers.enabled is true but neither config_file nor managed.enabled is set")
		return errs
	}
	if p.Managed.Enabled && p.ConfigFile == "" && (p.Ledger.Script != "" || p.Ledger.Dir != "") {
		add("managed AI uses the native PostgreSQL budget ledger")
	}
	if p.Managed.Enabled && p.Managed.CredentialKeyFile != "" && !filepath.IsAbs(p.Managed.CredentialKeyFile) {
		add("providers.managed.credential_key_file must be absolute")
	}
	for k, v := range map[string]string{"providers.config_file": p.ConfigFile, "providers.secrets_dir": p.SecretsDir,
		"providers.artifact_root": p.ArtifactRoot, "providers.ledger.script": p.Ledger.Script, "providers.ledger.dir": p.Ledger.Dir} {
		if v != "" && !filepath.IsAbs(v) {
			add("%s must be an absolute path", k)
		}
	}
	if p.Ledger.Phase != "smoke" && p.Ledger.Phase != "campaign" {
		add("providers.ledger.phase must be smoke or campaign")
	}
	if p.Ledger.Python == "" {
		add("providers.ledger.python is required")
	}
	if p.Ledger.Timeout < time.Second || p.Ledger.Timeout > 5*time.Minute {
		add("providers.ledger.timeout must be between 1s and 5m")
	}
	return errs
}

func (c *Config) validateVision() []error {
	var errs []error
	w := c.Vision.Worker
	w.FixtureRoot, w.StagingRoot = DefaultWorkerFixtureRoot, ""
	for _, err := range w.validate() {
		errs = append(errs, fmt.Errorf("vision.%v", err))
	}
	if w.DrainDeadline > 0 && w.StoreTimeout > 0 && c.Shutdown.Timeout <= w.DrainDeadline+2*w.StoreTimeout {
		errs = append(errs, fmt.Errorf("shutdown.timeout %s must exceed vision.worker.drain_deadline + 2 x vision.worker.store_timeout",
			c.Shutdown.Timeout))
	}
	if c.Providers.ArtifactRoot == "" {
		errs = append(errs, errors.New("providers.artifact_root is required for worker-vision (model inputs are stored derivatives)"))
	}
	switch c.Vision.RegionMode {
	case "always", "characters", "never":
	default:
		errs = append(errs, errors.New("vision.region_mode must be always, characters or never"))
	}
	if c.Vision.CompareCandidates < 1 || c.Vision.CompareCandidates > 8 {
		errs = append(errs, errors.New("vision.compare_candidates must be between 1 and 8"))
	}
	return errs
}
