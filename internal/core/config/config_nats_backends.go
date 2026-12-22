package config

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Named NATS JetStream backends (S2 runtime proposal; additive).
//
//	nats:                 # backend "default" (unchanged, legacy)
//	  url: nats://nats-a:4222
//	  ...
//	nats_backends:        # optional independent backends
//	  ai:
//	    url: nats://nats-b:4222
//	    user: booeluo-ai
//	    password_file: /run/secrets/nats_ai_password
//	    tls: {...}                 # same shape as nats.tls
//	    route_revision: 1          # bump when the meaning of the route changes
//	    account: ""                # optional expected NATS account (in the fingerprint)
//	    steps: [vision, embed_image]
//
// Rules:
//   - nats_backends is the single route plan: a step listed under a named
//     backend is dispatched there; every other step uses the default
//     backend (top-level nats). A role's backend is the backend of its
//     steps (roleSteps); a worker role whose steps span two backends is
//     invalid. There is no second per-role map that could disagree.
//   - A named backend is a complete, independent connection: url, user,
//     password and TLS material are never inherited from nats (or from
//     another backend), and only its own environment variables apply
//     (BOOELUO_NATS_BACKENDS_<NAME>_PASSWORD / _PASSWORD_FILE, with <NAME>
//     upper-cased and '-' replaced by '_'). Timeouts default to the
//     built-in defaults, not to nats.*.
//   - A worker role whose steps are routed to a named backend connects
//     only to that backend: its effective nats section is that backend and
//     the top-level nats credentials are neither read nor resolved. The
//     outbox resolves every backend (one connection each). Coordinator and
//     api read only the routing shape (no credentials).
//   - An invalid backend reference is a startup error; nothing silently
//     falls back to default.
//   - Without nats_backends every behaviour is the legacy single backend
//     (route default/1), which keeps NATS_INSTANCES=0|1 deployments valid.

// NATSBackendConfig is one named backend.
type NATSBackendConfig struct {
	NATSConfig `yaml:",inline"`
	// RouteRevision identifies the immutable meaning of this backend's
	// route (registered with its fingerprint in messaging_route_revisions).
	RouteRevision int `yaml:"route_revision"`
	// Account optionally names the NATS account the backend is expected
	// to authenticate into (part of the route fingerprint).
	Account string `yaml:"account"`
	// Steps lists the step dispatch subjects routed to this backend.
	Steps []string `yaml:"steps"`
}

// MaxNATSBackends bounds the named backends.
const MaxNATSBackends = 8

var natsAccountRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// roleSteps lists the unconditional step subjects of each worker role; it
// decides the role's backend. Optional representation steps are validated
// against that backend by aiwire after loading the effective provider file.
// worker-ingestion also hosts verify_stored.
// worker-attributes also hosts snapshot; worker-embedding also hosts
// embed_image and index (integration C1). p2-semantic-v3 (S4):
// worker-vision also hosts the provider-backed region_detect and
// compare_pair steps and compare_select (image-origin retrieval over the
// stored vectors, no provider call); worker-attributes also hosts the
// local region_analyze crops (it already reads stored originals in the
// isolated decoder).
var roleSteps = map[Role][]string{
	RoleWorkerEmbedding:  {jobs.P0EmbeddingStep, jobs.P2EmbedImageStep, jobs.P2IndexStep},
	RoleWorkerIngestion:  {jobs.P1IngestionStep, jobs.P2VerifyStoredStep},
	RoleWorkerMetadata:   {jobs.P1MetadataStep},
	RoleWorkerAttributes: {jobs.P2AttributesStep, jobs.P2SnapshotStep, jobs.P2RegionAnalyzeStep},
	RoleWorkerVision:     {jobs.P2VisionStep, jobs.P2RegionDetectStep, jobs.P2CompareSelectStep, jobs.P2ComparePairStep},
}

// RoleSteps returns the step subjects role consumes (nil for non-workers).
func RoleSteps(r Role) []string { return slices.Clone(roleSteps[r]) }

// NATSBackend returns the name of the backend the role's connection
// (cfg.NATS) belongs to: "default" unless the role's steps are routed to
// a named backend. Empty for a role without NATS.
func (c *Config) NATSBackend() string { return c.natsBackend }

// RoutePlan returns the route plan of the configuration (valid after Load).
func (c *Config) RoutePlan() (messaging.RoutePlan, error) {
	specs := []messaging.RouteSpec{messaging.LegacyDefaultSpec()}
	for _, name := range c.backendNames() {
		b := c.NATSBackends[name]
		specs = append(specs, messaging.RouteSpec{
			Route:  messaging.Route{Backend: name, Revision: b.RouteRevision},
			Stream: messaging.LegacyJobsStream, SubjectPrefix: messaging.LegacySubjectPrefix,
			Account: b.Account, Steps: slices.Clone(b.Steps),
		})
	}
	return messaging.NewRoutePlan(specs)
}

// NamedBackend returns a resolved named backend connection (only for the
// backends the role resolved: every backend for the outbox, the role's
// own for a worker).
func (c *Config) NamedBackend(name string) (NATSConfig, bool) {
	if !slices.Contains(c.resolvedBackends, name) {
		return NATSConfig{}, false
	}
	b, ok := c.NATSBackends[name]
	return b.NATSConfig, ok
}

// ResolvedBackends lists the named backends whose connections the role
// resolved, sorted.
func (c *Config) ResolvedBackends() []string { return slices.Clone(c.resolvedBackends) }

func (c *Config) backendNames() []string {
	names := make([]string, 0, len(c.NATSBackends))
	for n := range c.NATSBackends {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// roleBackend returns the backend of the role's steps.
func (c *Config) roleBackend() (string, error) {
	steps := roleSteps[c.Role]
	backend := ""
	for _, st := range steps {
		b := messaging.DefaultBackend
		for _, name := range c.backendNames() {
			if slices.Contains(c.NATSBackends[name].Steps, st) {
				b = name
			}
		}
		if backend != "" && b != backend {
			return "", fmt.Errorf("role %s consumes steps routed to two backends (%s and %s); route %s together",
				c.Role, backend, b, strings.Join(steps, ", "))
		}
		backend = b
	}
	if backend == "" {
		backend = messaging.DefaultBackend
	}
	return backend, nil
}

// applyBackendDefaults fills the built-in connection defaults (never the
// top-level nats values) and the default route revision.
func applyBackendDefaults(cfg *Config) {
	d := defaults().NATS
	for name, b := range cfg.NATSBackends {
		if b.ConnectTimeout == 0 {
			b.ConnectTimeout = d.ConnectTimeout
		}
		if b.ReconnectWait == 0 {
			b.ReconnectWait = d.ReconnectWait
		}
		if b.MaxReconnects == 0 {
			b.MaxReconnects = d.MaxReconnects
		}
		if b.RouteRevision == 0 {
			b.RouteRevision = messaging.DefaultRouteRevision
		}
		cfg.NATSBackends[name] = b
	}
}

// backendEnv returns the environment variable prefix of a backend.
func backendEnv(name string) string {
	return "NATS_BACKENDS_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_"
}

// resolveNATSBackends resolves the NATS connections the role uses and
// sets cfg.natsBackend. It replaces the default NATS resolution of
// resolveSecrets (called only when the role requires NATS).
func resolveNATSBackends(cfg *Config, r *secrets.Resolver, resolveDefault func() error) error {
	var names []string
	switch {
	case cfg.Role == RoleOutbox || slices.Contains(cfg.extra, DependencyNATS):
		names = cfg.backendNames()
		cfg.natsBackend = messaging.DefaultBackend
	case len(roleSteps[cfg.Role]) > 0:
		b, err := cfg.roleBackend()
		if err != nil {
			return err
		}
		cfg.natsBackend = b
		if b != messaging.DefaultBackend {
			names = []string{b}
		}
	default:
		cfg.natsBackend = messaging.DefaultBackend
	}
	if cfg.natsBackend == messaging.DefaultBackend {
		if err := resolveDefault(); err != nil {
			return err
		}
	}
	for _, name := range names {
		b := cfg.NATSBackends[name]
		group := "nats_backends." + name
		env := backendEnv(name)
		pw, err := r.Resolve(secrets.Source{Name: group + ".password", Value: b.Password, Env: EnvPrefix + env + "PASSWORD",
			File: b.PasswordFile, FileEnv: EnvPrefix + env + "PASSWORD_FILE"}, secrets.ModeLine)
		if err != nil {
			return err
		}
		b.Password = pw
		t := &b.TLS
		m, err := resolveTLS(r, group+".tls", t.Dir,
			tlsItem{name: group + ".tls.ca", file: t.CAFile, value: t.CA, env: env + "TLS_CA", dirKey: secrets.TLSKeyCA},
			tlsItem{name: group + ".tls.cert", file: t.CertFile, value: t.Cert, env: env + "TLS_CERT", dirKey: secrets.TLSKeyCert},
			tlsItem{name: group + ".tls.key", file: t.KeyFile, value: t.Key, env: env + "TLS_KEY", dirKey: secrets.TLSKeyKey})
		if err != nil {
			return err
		}
		t.Material = m
		cfg.NATSBackends[name] = b
		cfg.resolvedBackends = append(cfg.resolvedBackends, name)
	}
	slices.Sort(cfg.resolvedBackends)
	if cfg.natsBackend != messaging.DefaultBackend {
		// A worker on a named backend uses exactly that connection; the
		// top-level nats settings (and their credentials) are not used.
		cfg.NATS = cfg.NATSBackends[cfg.natsBackend].NATSConfig
	}
	return nil
}

// validateNATSBackends checks the routing shape for every role and the
// connections the role resolved.
func (c *Config) validateNATSBackends() []error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if len(c.NATSBackends) > MaxNATSBackends {
		add("nats_backends: at most %d backends", MaxNATSBackends)
	}
	owner := map[string]string{}
	for _, name := range c.backendNames() {
		b := c.NATSBackends[name]
		p := "nats_backends." + name
		if !messaging.ValidBackendName(name) || name == messaging.DefaultBackend {
			add("%s: name must match ^[a-z][a-z0-9_-]{0,62}$ and must not be %q (the top-level nats section)", p, messaging.DefaultBackend)
		}
		if b.RouteRevision < 1 {
			add("%s.route_revision must be positive", p)
		}
		if b.Account != "" && !natsAccountRe.MatchString(b.Account) {
			add("%s.account %q is invalid", p, b.Account)
		}
		if len(b.Steps) == 0 {
			add("%s.steps must list at least one step (a backend without steps is not used)", p)
		}
		for _, st := range b.Steps {
			if !jobs.ValidStepName(st) {
				add("%s.steps: %q is not a valid step name", p, st)
				continue
			}
			if o, ok := owner[st]; ok {
				add("%s.steps: step %q is already routed to backend %s", p, st, o)
				continue
			}
			owner[st] = name
		}
		if slices.Contains(c.resolvedBackends, name) {
			for _, err := range b.NATSConfig.validate() {
				errs = append(errs, fmt.Errorf("%s: %w", p, err))
			}
		}
	}
	if len(roleSteps[c.Role]) > 0 {
		if _, err := c.roleBackend(); err != nil {
			errs = append(errs, err)
		}
	}
	if _, err := c.RoutePlan(); err != nil && len(errs) == 0 {
		errs = append(errs, fmt.Errorf("nats_backends: %w", err))
	}
	return errs
}

// dropUnresolvedBackends removes the connection settings of backends the
// role did not resolve, so an unvalidated connection can never be used
// (the routing shape stays for RoutePlan).
func dropUnresolvedBackends(cfg *Config) {
	for name, b := range cfg.NATSBackends {
		if !slices.Contains(cfg.resolvedBackends, name) {
			cfg.NATSBackends[name] = NATSBackendConfig{RouteRevision: b.RouteRevision, Account: b.Account, Steps: b.Steps}
		}
	}
}

// errNoBackendSection is returned for a NamedBackend misuse.
var errNoBackendSection = errors.New("config: backend not resolved for this role")

// RequireNamedBackend is NamedBackend returning an error.
func (c *Config) RequireNamedBackend(name string) (NATSConfig, error) {
	if name == messaging.DefaultBackend {
		return c.NATS, nil
	}
	n, ok := c.NamedBackend(name)
	if !ok {
		return NATSConfig{}, fmt.Errorf("%w: %s", errNoBackendSection, name)
	}
	return n, nil
}
