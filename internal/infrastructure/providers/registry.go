package providers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"go.yaml.in/yaml/v3"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// RegistryVersion is the provider file format with named connections,
// per-capability profiles and budget accounts. A file without `version`
// is the legacy single-connection format (Config).
const RegistryVersion = 2

// Billing says how the spending of a connection is settled.
type Billing string

// Billing modes.
const (
	// BillingReported: the provider reports the cost of every call
	// (usage.cost; only the openrouter dialect does).
	BillingReported Billing = "reported"
	// BillingEstimated: calls are settled with the configured price
	// estimate.
	BillingEstimated Billing = "estimated"
	// BillingFree: calls cost nothing and reserve nothing.
	BillingFree Billing = "free"
)

// AuthMode is the explicit authentication of a version-2 connection.
type AuthMode string

// Authentication modes.
const (
	// AuthAPIKey sends a bearer key read from api_key_file or api_key_env.
	AuthAPIKey AuthMode = "api_key"
	// AuthNone sends no credentials. It is never inferred from a missing
	// key.
	AuthNone AuthMode = "none"
)

// Capability names of the profile blocks (Registry.UsedConnections,
// Registry.Binding).
const (
	ProfileVision        = "vision"
	ProfileContentRating = "content_rating"
	ProfileEmbedding     = "embedding"
	ProfileRerank        = "rerank"
	ProfileRegions       = "regions"
	ProfileCompare       = "compare"
)

// ProfileCapabilities lists the profile block names in file order.
var ProfileCapabilities = []string{ProfileVision, ProfileEmbedding, ProfileRerank, ProfileRegions, ProfileCompare, ProfileContentRating}

// Reviewed identities a legacy file is bound to.
const (
	// LegacyRerankProfileID is the pinned text reranker profile a legacy
	// file serves when rerank.id is empty.
	LegacyRerankProfileID = "or-nemotron-rerank-text-v1"
	// LegacyCompareProfileID is the pinned comparison profile.
	LegacyCompareProfileID = jobs.P2CompareProfileID
)

// ConnectionSpec is one named connection of a version-2 file.
type ConnectionSpec struct {
	// Connection.Name is filled from the map key (a differing `name:` is
	// an error).
	Connection `yaml:",inline"`
	Auth       AuthMode `yaml:"auth"`
	// APIKeyEnv names the environment variable holding the bearer key
	// (alternative to api_key_file).
	APIKeyEnv     string  `yaml:"api_key_env"`
	BudgetAccount string  `yaml:"budget_account"`
	Billing       Billing `yaml:"billing"`
}

// VisionProfile binds the vision capability.
type VisionProfile struct {
	ID           string `yaml:"id"`
	Connection   string `yaml:"connection"`
	VisionConfig `yaml:",inline"`
}

// EmbeddingProfile binds the embedding capability and names its vector
// space.
type EmbeddingProfile struct {
	ID              string `yaml:"id"`
	Connection      string `yaml:"connection"`
	Space           string `yaml:"space"`
	EmbeddingConfig `yaml:",inline"`
}

// RerankProfile binds the text reranker (RerankConfig carries the id).
type RerankProfile struct {
	Connection   string `yaml:"connection"`
	RerankConfig `yaml:",inline"`
}

// RegionsProfile binds the region detector (VLMDetectorConfig carries the
// id).
type RegionsProfile struct {
	Connection        string `yaml:"connection"`
	VLMDetectorConfig `yaml:",inline"`
}

// CompareProfile binds the comparison capability.
type CompareProfile struct {
	ID            string `yaml:"id"`
	Connection    string `yaml:"connection"`
	CompareConfig `yaml:",inline"`
}

// ContentRatingProfile is a dedicated moderation profile over the vision
// transport. The presence of this block opts into the independent step.
type ContentRatingProfile struct {
	ID             string `yaml:"id"`
	Connection     string `yaml:"connection"`
	DetailContract string `yaml:"detail_contract,omitempty"`
	ChatJSONConfig `yaml:",inline"`
}

// Profiles are the capability bindings; every block is optional.
type Profiles struct {
	Vision        *VisionProfile        `yaml:"vision"`
	ContentRating *ContentRatingProfile `yaml:"content_rating"`
	Embedding     *EmbeddingProfile     `yaml:"embedding"`
	Rerank        *RerankProfile        `yaml:"rerank"`
	Regions       *RegionsProfile       `yaml:"regions"`
	Compare       *CompareProfile       `yaml:"compare"`
}

// Registry is a loaded provider file of either format.
type Registry struct {
	// Version is RegistryVersion, or 0 for a legacy file.
	Version int
	// AnalysisPreprocessing is opt-in and only available in registry v2.
	AnalysisPreprocessing string
	Budget                struct{ Accounts map[string]budget.AccountSpec }
	Connections           map[string]ConnectionSpec
	Profiles              Profiles
	Representations       []RepresentationProfile

	legacy    Config
	lookupEnv func(string) (string, bool)
}

// RegistryOptions parameterize LoadRegistry.
type RegistryOptions struct {
	// SecretsDir anchors relative api_key_file and tls file paths ("" =
	// the directory of the provider file). Legacy files are not anchored:
	// their paths are used as written, as before.
	SecretsDir string
	// LookupEnv resolves api_key_env (default os.LookupEnv).
	LookupEnv func(string) (string, bool)
}

// registryFile is the YAML shape of a version-2 file.
type registryFile struct {
	Version               int    `yaml:"version"`
	AnalysisPreprocessing string `yaml:"analysis_preprocessing"`
	Budget                struct {
		Accounts map[string]budget.AccountSpec `yaml:"accounts"`
	} `yaml:"budget"`
	Connections     map[string]ConnectionSpec        `yaml:"connections"`
	Profiles        Profiles                         `yaml:"profiles"`
	Defaults        ProviderDefaults                 `yaml:"defaults"`
	Representations map[string]RepresentationOptions `yaml:"representations"`
}

const maxProviderFileBytes = 64 << 10

var (
	// envNameRe is deliberately upper-case only: a key pasted into
	// api_key_env by mistake then fails the shape check and is never
	// echoed as a "variable name".
	envNameRe = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,127}$`)
	// yamlValueRe matches the scalar a YAML type error quotes.
	yamlValueRe = regexp.MustCompile("`[^`]*`")
	yamlTypeRe  = regexp.MustCompile(` in type [A-Za-z0-9_.*\[\]{} ]+`)
	// legacyKeys are the top-level keys of the unversioned format.
	legacyKeys = []string{"connection", "vision", "embedding", "rerank", "regions", "compare"}
)

// LoadRegistry reads a provider file of either format, normalizes it
// (connection names, default auth mode, anchored secret paths) and
// validates it. It never reads a key: keys are resolved by NewClient.
func LoadRegistry(path string, o RegistryOptions) (*Registry, error) {
	raw, err := secrets.ReadFileLimited(path, maxProviderFileBytes)
	if err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	versioned, top, err := probeVersion(raw)
	if err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	lookup := o.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	if !versioned {
		var c Config
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&c); err != nil {
			return nil, fmt.Errorf("provider config: %w", err)
		}
		r := registryFromLegacy(c)
		r.lookupEnv = lookup
		if err := r.Validate(); err != nil {
			return nil, err
		}
		return r, nil
	}
	var mixed []error
	for _, k := range legacyKeys {
		if top[k] {
			mixed = append(mixed, fmt.Errorf("%s: this is a setting of the legacy unversioned format; in a version %d file "+
				"declare the endpoint under connections.<name> and the capability under profiles.<capability>", k, RegistryVersion))
		}
	}
	if len(mixed) > 0 {
		return nil, fmt.Errorf("provider config: %w", errors.Join(mixed...))
	}
	// Resolve the auto syntax before strict decoding, but do not contact a
	// provider here: migration, dry-run and every role must agree offline.
	raw, explicitAuto, err := normalizeVisionAuto(raw)
	if err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	var f registryFile
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("provider config: %w", sanitizeYAMLError(err))
	}
	applyProviderDefaults(&f.Profiles, f.Defaults)
	if explicitAuto && (f.Profiles.Vision == nil || f.Profiles.Vision.ProviderMaxTokens < 16) {
		return nil, errors.New("provider config: profiles.vision.max_tokens: auto requires a reviewed provider_max_tokens >= 16")
	}
	reps, err := resolveRepresentations(f.Profiles, f.Representations)
	if err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	r := &Registry{Version: f.Version, AnalysisPreprocessing: f.AnalysisPreprocessing, Connections: f.Connections, Profiles: f.Profiles, Representations: reps, lookupEnv: lookup}
	r.Budget.Accounts = f.Budget.Accounts
	dir := o.SecretsDir
	if dir == "" {
		dir = filepath.Dir(path)
	}
	nameErrs := r.normalize(dir)
	if err := errors.Join(append(nameErrs, r.problems()...)...); err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	return r, nil
}

// probeVersion is the lenient first pass: it reads only `version` and the
// set of top-level keys. A file without `version` is legacy.
func probeVersion(raw []byte) (versioned bool, top map[string]bool, err error) {
	var doc map[string]yaml.Node
	if yaml.Unmarshal(raw, &doc) != nil {
		// Not a readable mapping: the strict legacy decoder reports the
		// syntax error exactly as before.
		return false, nil, nil
	}
	top = map[string]bool{}
	for k := range doc {
		top[k] = true
	}
	v, ok := doc["version"]
	if !ok {
		return false, top, nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!int" || v.Value != fmt.Sprint(RegistryVersion) {
		return false, top, fmt.Errorf("version: must be %d (the only supported provider file version); "+
			"remove the line only for a legacy single-connection file", RegistryVersion)
	}
	return true, top, nil
}

// sanitizeYAMLError removes quoted scalar values and Go type names from a
// YAML decoding error: a value may be a credential pasted into the wrong
// field.
func sanitizeYAMLError(err error) error {
	msg := yamlValueRe.ReplaceAllString(err.Error(), "a value")
	msg = yamlTypeRe.ReplaceAllString(msg, "")
	return errors.New(msg)
}

// registryFromLegacy converts the unversioned single-connection Config:
// one connection under its own name, authentication derived as before
// (key file, or unauthenticated), reported billing, no budget accounts,
// and the pinned profile ids.
func registryFromLegacy(c Config) *Registry {
	r := &Registry{Version: 0, legacy: c, Connections: map[string]ConnectionSpec{}}
	name := c.Connection.Name
	auth := AuthNone
	if c.Connection.APIKeyFile != "" {
		auth = AuthAPIKey
	}
	r.Connections[name] = ConnectionSpec{Connection: c.Connection, Auth: auth, Billing: BillingReported}
	if c.Vision.Model != "" {
		r.Profiles.Vision = &VisionProfile{ID: jobs.P2VisionProfileID, Connection: name, VisionConfig: c.Vision}
	}
	if c.Embedding.Model != "" {
		r.Profiles.Embedding = &EmbeddingProfile{ID: jobs.P2EmbeddingProfileID, Connection: name,
			Space: jobs.P2VisualSpaceID, EmbeddingConfig: c.Embedding}
	}
	if c.Rerank.Model != "" {
		rc := c.Rerank
		if rc.ID == "" {
			rc.ID = LegacyRerankProfileID
		}
		r.Profiles.Rerank = &RerankProfile{Connection: name, RerankConfig: rc}
	}
	if c.Regions.Model != "" {
		r.Profiles.Regions = &RegionsProfile{Connection: name, VLMDetectorConfig: c.Regions}
	}
	if c.Compare.Model != "" {
		r.Profiles.Compare = &CompareProfile{ID: LegacyCompareProfileID, Connection: name, CompareConfig: c.Compare}
	}
	return r
}

// normalize fills connection names from the map keys, the default auth
// mode, and anchors relative secret paths to dir. It returns the
// name-mismatch problems (which cannot be seen after normalization).
func (r *Registry) normalize(dir string) []error {
	var errs []error
	anchor := func(p string) string {
		if p == "" || filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(dir, p)
	}
	for _, name := range sortedKeys(r.Connections) {
		c := r.Connections[name]
		if c.Name != "" && c.Name != name {
			errs = append(errs, fmt.Errorf("connections.%s.name: remove this field (the connection name is the map key %q)", name, name))
		}
		c.Name = name
		if c.Auth == "" {
			c.Auth = AuthAPIKey
		}
		c.APIKeyFile = anchor(c.APIKeyFile)
		c.TLS.CAFile = anchor(c.TLS.CAFile)
		c.TLS.CertFile = anchor(c.TLS.CertFile)
		c.TLS.KeyFile = anchor(c.TLS.KeyFile)
		r.Connections[name] = c
	}
	for id, a := range r.Budget.Accounts {
		r.Budget.Accounts[id] = a.WithDefaults()
	}
	return errs
}

// Legacy reports whether the registry came from an unversioned file.
func (r *Registry) Legacy() bool { return r.Version == 0 }

// LegacyConfig returns the original single-connection Config of a legacy
// file (the zero Config for a version-2 registry).
func (r *Registry) LegacyConfig() Config { return r.legacy }

// Connection returns the named connection.
func (r *Registry) Connection(name string) (ConnectionSpec, bool) {
	c, ok := r.Connections[name]
	return c, ok
}

// Binding returns the profile id and connection name bound to a profile
// block (ProfileVision, ...); ok is false when the block is absent.
func (r *Registry) Binding(capability string) (id, connection string, ok bool) {
	p := r.Profiles
	switch {
	case capability == ProfileVision && p.Vision != nil:
		return p.Vision.ID, p.Vision.Connection, true
	case capability == ProfileContentRating && p.ContentRating != nil:
		return p.ContentRating.ID, p.ContentRating.Connection, true
	case capability == ProfileEmbedding && p.Embedding != nil:
		return p.Embedding.ID, p.Embedding.Connection, true
	case capability == ProfileRerank && p.Rerank != nil:
		return p.Rerank.ID, p.Rerank.Connection, true
	case capability == ProfileRegions && p.Regions != nil:
		return p.Regions.ID, p.Regions.Connection, true
	case capability == ProfileCompare && p.Compare != nil:
		return p.Compare.ID, p.Compare.Connection, true
	}
	return "", "", false
}

// UsedConnections returns the sorted names of the connections bound by
// the given profile blocks ("vision", "embedding", "rerank", "regions",
// "compare"); without arguments, by any block. Unbound or unknown
// capabilities contribute nothing.
func (r *Registry) UsedConnections(caps ...string) []string {
	if len(caps) == 0 {
		caps = ProfileCapabilities
	}
	seen := map[string]bool{}
	for _, cp := range caps {
		if _, conn, ok := r.Binding(cp); ok {
			seen[conn] = true
		}
		if cp == ProfileEmbedding {
			for _, rep := range r.Representations {
				seen[rep.Connection] = true
			}
		}
	}
	return sortedKeys(seen)
}

// NewClient builds the sending client of one connection. Only now, and
// only for this connection, is the key resolved (file or environment).
func (r *Registry) NewClient(name string) (*Client, error) {
	spec, ok := r.Connections[name]
	if !ok {
		return nil, fmt.Errorf("provider connection %q is not configured", name)
	}
	if r.Legacy() {
		return NewClient(spec.Connection)
	}
	if errs := r.connectionProblems(name, spec); len(errs) > 0 {
		return nil, fmt.Errorf("provider config: %w", errors.Join(errs...))
	}
	key, err := r.resolveKey(name, spec)
	if err != nil {
		return nil, fmt.Errorf("provider config: %w", err)
	}
	spec.Name = name
	return newResolvedClient(spec.Connection, key, false)
}

// NewPlanOnlyClient builds a client that only plans requests: it never
// reads a key (nor, for a version-2 connection, any TLS file) and refuses
// to send.
func (r *Registry) NewPlanOnlyClient(name string) (*Client, error) {
	spec, ok := r.Connections[name]
	if !ok {
		return nil, fmt.Errorf("provider connection %q is not configured", name)
	}
	if r.Legacy() {
		return NewPlanOnlyClient(spec.Connection)
	}
	spec.Name = name
	return newResolvedClient(spec.Connection, secrets.Secret{}, true)
}

// resolveKey reads the key of one connection. Errors name the setting
// (and, for the environment, the variable), never a value or a path.
func (r *Registry) resolveKey(name string, spec ConnectionSpec) (secrets.Secret, error) {
	path := "connections." + name
	switch {
	case spec.Auth == AuthNone:
		return secrets.Secret{}, nil
	case spec.APIKeyEnv != "":
		lookup := r.lookupEnv
		if lookup == nil {
			lookup = os.LookupEnv
		}
		v, ok := lookup(spec.APIKeyEnv)
		if !ok {
			return secrets.Secret{}, fmt.Errorf("%s.api_key_env: environment variable %s is not set; export it for this process "+
				"or use api_key_file", path, spec.APIKeyEnv)
		}
		norm, err := secrets.Normalize([]byte(v), secrets.ModeLine)
		if err != nil {
			return secrets.Secret{}, fmt.Errorf("%s.api_key_env: environment variable %s must hold one non-empty line",
				path, spec.APIKeyEnv)
		}
		return secrets.New(norm), nil
	default:
		raw, err := secrets.ReadFileLimited(spec.APIKeyFile, maxAPIKeyBytes)
		if err != nil {
			reason := "it could not be read"
			switch {
			case errors.Is(err, fs.ErrNotExist):
				reason = "it does not exist (relative paths are resolved against the provider secrets directory)"
			case errors.Is(err, fs.ErrPermission):
				reason = "permission denied"
			}
			return secrets.Secret{}, fmt.Errorf("%s.api_key_file: the key file cannot be used: %s", path, reason)
		}
		norm, err := secrets.Normalize(raw, secrets.ModeLine)
		if err != nil {
			return secrets.Secret{}, fmt.Errorf("%s.api_key_file: the key file must hold one non-empty line", path)
		}
		return secrets.New(norm), nil
	}
}

// Validate checks the registry and reports every problem, each prefixed
// with its YAML path. It reads no key and no TLS file. A legacy registry
// only binds the original pinned vision profile.
func (r *Registry) Validate() error {
	if r.Legacy() {
		if r.legacy.Vision.ContentRating {
			return errors.New("vision: content_rating requires a versioned provider file and a new profile id")
		}
		if r.legacy.Vision.AnalysisVersion == VisionAnalysisV2 || r.legacy.Vision.AnalysisVersion == VisionAnalysisV3 {
			return errors.New("vision: v2 requires a versioned provider file and a new profile id")
		}
		_, err := BuildPlanOnly(r.legacy)
		return err
	}
	if err := errors.Join(r.problems()...); err != nil {
		return fmt.Errorf("provider config: %w", err)
	}
	return nil
}

func (r *Registry) problems() []error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if r.AnalysisPreprocessing != "" && r.AnalysisPreprocessing != content.AnalysisConditionalV2 {
		bad("analysis_preprocessing must be omitted or %q", content.AnalysisConditionalV2)
	}
	if r.Version != RegistryVersion {
		bad("version: must be %d", RegistryVersion)
		return errs
	}
	for _, id := range sortedKeys(r.Budget.Accounts) {
		if !budget.ValidAccountID(id) {
			bad("budget.accounts.%s: the account id must match ^[a-z][a-z0-9_-]{0,62}$", safeToken(id))
			continue
		}
		for _, e := range flatten(r.Budget.Accounts[id].WithDefaults().Validate()) {
			bad("budget.accounts.%s: %v", id, e)
		}
	}
	if len(r.Connections) == 0 {
		bad("connections: declare at least one connection (connections.<name> with dialect, target, base_url, auth, budget_account, billing)")
	}
	connOK := map[string]bool{}
	for _, name := range sortedKeys(r.Connections) {
		ce := r.connectionProblems(name, r.Connections[name])
		connOK[name] = len(ce) == 0
		errs = append(errs, ce...)
	}
	errs = append(errs, r.profileProblems(connOK)...)
	errs = append(errs, r.representationProblems(connOK)...)
	return errs
}

// connectionProblems validates one connection (no file is read).
func (r *Registry) connectionProblems(name string, spec ConnectionSpec) []error {
	var errs []error
	path := "connections." + safeToken(name)
	bad := func(format string, a ...any) {
		errs = append(errs, fmt.Errorf("%s%s", path, fmt.Sprintf(format, a...)))
	}
	if spec.Name != "" && spec.Name != name {
		bad(".name: remove this field (the connection name is the map key)")
	}
	conn := spec.Connection
	conn.Name = name
	// The shared connection checks quote these three settings; here they
	// are reported by path without the value (it may be a credential in
	// the wrong field).
	quoted := map[string]string{
		fmt.Sprintf("unknown dialect %q", conn.Dialect): ".dialect: must be openrouter or openai_compatible",
		fmt.Sprintf("unknown target %q", conn.Target):   ".target: must be one of " + strings.Join(Targets, ", "),
	}
	for _, cp := range conn.Capabilities {
		quoted[fmt.Sprintf("unknown capability %q", cp)] = ".capabilities: every entry must be one of vision, embedding.text, " +
			"embedding.image, embedding.mixed, rerank.text"
	}
	reported := map[string]bool{}
	for _, e := range conn.problems(false) {
		if msg, ok := quoted[e.Error()]; ok {
			if !reported[msg] {
				reported[msg] = true
				bad("%s", msg)
			}
			continue
		}
		bad(": %v", e)
	}
	switch spec.Auth {
	case AuthNone:
		if spec.APIKeyFile != "" || spec.APIKeyEnv != "" {
			bad(".auth: none conflicts with api_key_file/api_key_env; remove the key source, or set auth: api_key")
		}
	case AuthAPIKey, "":
		switch {
		case spec.APIKeyFile != "" && spec.APIKeyEnv != "":
			bad(": set exactly one of api_key_file and api_key_env, not both")
		case spec.APIKeyFile == "" && spec.APIKeyEnv == "":
			bad(": no key is configured; set api_key_file or api_key_env, or set auth: none explicitly " +
				"if this endpoint really takes no credentials")
		}
	default:
		// The value is not echoed: it may be a key pasted into the wrong field.
		bad(".auth: must be api_key or none")
	}
	if spec.APIKeyEnv != "" && !envNameRe.MatchString(spec.APIKeyEnv) {
		bad(".api_key_env: must be the NAME of an environment variable (upper-case letters, digits and _), not the key itself")
	}
	switch {
	case spec.BudgetAccount == "":
		bad(".budget_account: is required; name one of budget.accounts")
	default:
		if _, ok := r.Budget.Accounts[spec.BudgetAccount]; !ok {
			bad(".budget_account: account %q is not declared under budget.accounts", safeToken(spec.BudgetAccount))
		}
	}
	switch spec.Billing {
	case BillingReported:
		if spec.Dialect != DialectOpenRouter {
			bad(".billing: reported needs dialect openrouter (the only dialect that reports the cost of a call); " +
				"use estimated with prices, or free")
		}
	case BillingEstimated, BillingFree:
	case "":
		bad(".billing: is required; choose reported (openrouter), estimated (settle with the configured prices) or free")
	default:
		bad(".billing: must be reported, estimated or free")
	}
	return errs
}

// profileNeeds maps a profile block to the capabilities its connection
// must declare.
var profileNeeds = map[string][]Capability{
	ProfileVision:        {CapVision},
	ProfileContentRating: {CapVision},
	ProfileRegions:       {CapVision},
	ProfileCompare:       {CapVision},
	ProfileEmbedding:     {CapEmbeddingImage, CapEmbeddingText},
	ProfileRerank:        {CapRerankText},
}

// adapterPrefixes are the adapters' own error prefixes, dropped in favor
// of the YAML path.
var adapterPrefixes = []string{"vision: ", "embeddings: ", "rerank: ", "vlm detector: ", "compare: ", "content rating: "}

// profileProblems validates the profile blocks. connOK says which
// connections are themselves valid (their adapters can be constructed).
func (r *Registry) profileProblems(connOK map[string]bool) []error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if r.Profiles == (Profiles{}) {
		bad("profiles: bind at least one capability (vision, embedding, rerank, regions or compare) to a connection")
		return errs
	}
	ids := map[string]string{}
	for _, cp := range ProfileCapabilities {
		id, connName, ok := r.Binding(cp)
		if !ok {
			continue
		}
		path := "profiles." + cp
		idOK := true
		switch {
		case id == "":
			bad("%s.id: is required (an immutable profile id; choose a new id whenever the model, routing or parameters change)", path)
			idOK = false
		case !jobs.ValidProfileID(id):
			bad("%s.id: must match ^[a-z0-9][a-z0-9._-]{0,63}$", path)
			idOK = false
		default:
			if other, dup := ids[id]; dup {
				bad("%s.id: %q is already used by profiles.%s; every capability needs its own profile id", path, id, other)
				idOK = false
			} else {
				ids[id] = cp
			}
		}
		spec, found := r.Connections[connName]
		switch {
		case connName == "":
			bad("%s.connection: is required; name one of connections", path)
			continue
		case !found:
			bad("%s.connection: connection %q is not declared under connections", path, safeToken(connName))
			continue
		}
		conn := spec.Connection
		conn.Name = connName
		declared := true
		for _, need := range profileNeeds[cp] {
			if !conn.Supports(need) {
				declared = false
				bad("%s.connection: connection %q does not declare capability %s; add it to connections.%s.capabilities "+
					"if the endpoint really serves it, or bind %s to another connection", path, connName, need, connName, cp)
			}
		}
		if cp == ProfileEmbedding {
			e := r.Profiles.Embedding
			if !content.ValidID(e.Space) {
				bad("%s.space: is required: the id of the vector space this profile writes to (^[a-z0-9][a-z0-9._-]{0,63}$); "+
					"use a new space id for a new model or dimension", path)
			} else if e.Space == jobs.P2VisualSpaceID && e.Dimensions != 0 && e.Dimensions != reviewedSpaceDimension {
				bad("%s.space: %q is the reviewed %d-dimensional space; use a new space id for %d dimensions",
					path, e.Space, reviewedSpaceDimension, e.Dimensions)
			}
			if e.Dimensions <= 0 {
				bad("%s.dimensions: is required: the vector length the model returns (it must equal the dimension of the space)", path)
			}
		}
		if !connOK[connName] || !declared {
			continue
		}
		model, params, err := r.definition(cp, conn)
		if err != nil {
			msg := err.Error()
			for _, p := range adapterPrefixes {
				msg = strings.TrimPrefix(msg, p)
			}
			bad("%s: %s", path, msg)
			continue
		}
		if spec.Billing == BillingEstimated && !r.priced(cp) {
			bad("%s.prices: connection %q uses billing: estimated, but this profile sets no price, so every call would settle "+
				"at zero; set prices (prompt_per_m, completion_per_m, image_per_m or request_usd), or bind a free model to a "+
				"connection with billing: free", path, connName)
		}
		if !idOK {
			continue
		}
		if rev, ok := reviewedDefinitions()[id]; ok {
			got := definition{capability: cp, connection: connName, target: conn.Target, model: model, params: params}
			if got != rev {
				bad("%s.id: %q is a reviewed profile id and its definition here differs from the reviewed one "+
					"(capability %s on connection %q, target %s, model %s, and the reviewed routing and request parameters); "+
					"use a new id", path, id, rev.capability, rev.connection, rev.target, rev.model)
			}
		}
	}
	return errs
}

// priced reports whether the profile block sets any price.
func (r *Registry) priced(capability string) bool {
	var p Prices
	switch capability {
	case ProfileVision:
		p = r.Profiles.Vision.Prices
	case ProfileContentRating:
		p = r.Profiles.ContentRating.Prices
	case ProfileEmbedding:
		p = r.Profiles.Embedding.Prices
	case ProfileRerank:
		p = r.Profiles.Rerank.Prices
	case ProfileRegions:
		p = r.Profiles.Regions.Prices
	case ProfileCompare:
		p = r.Profiles.Compare.Prices
	}
	return p.PromptPerM != "" || p.CompletionPerM != "" || p.ImagePerM != "" || p.RequestUSD != ""
}

// definition is the comparable identity of a profile block.
type definition struct {
	capability, connection, target, model, params string
}

// validationClient is a plan-only client without transport: adapters only
// read its connection when they are constructed.
func validationClient(conn Connection) *Client {
	return &Client{conn: conn.withDefaults(), planOnly: true}
}

// definition constructs the adapter of a profile block on a plan-only
// client and returns its model and canonical request parameters.
func (r *Registry) definition(capability string, conn Connection) (model, params string, err error) {
	cl := validationClient(conn)
	var p map[string]any
	switch capability {
	case ProfileContentRating:
		a, err := NewContentRatingWithContract(cl, r.Profiles.ContentRating.ChatJSONConfig, r.Profiles.ContentRating.DetailContract)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	case ProfileVision:
		a, err := NewVision(cl, r.Profiles.Vision.VisionConfig)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	case ProfileEmbedding:
		a, err := NewEmbeddings(cl, r.Profiles.Embedding.EmbeddingConfig)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	case ProfileRerank:
		cfg := r.Profiles.Rerank.RerankConfig
		if !jobs.ValidProfileID(cfg.ID) {
			cfg.ID = "unset" // reported once, under profiles.rerank.id
		}
		a, err := NewRerank(cl, cfg)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	case ProfileRegions:
		cfg := r.Profiles.Regions.VLMDetectorConfig
		if !jobs.ValidProfileID(cfg.ID) {
			cfg.ID = "unset" // reported once, under profiles.regions.id
		}
		a, err := NewVLMDetector(cl, cfg)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	case ProfileCompare:
		a, err := NewCompare(cl, r.Profiles.Compare.CompareConfig)
		if err != nil {
			return "", "", err
		}
		model, p = a.cfg.Model, a.Params()
	default:
		return "", "", fmt.Errorf("unknown capability %q", capability)
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", "", err
	}
	return model, string(b), nil
}

// reviewedSpaceDimension is the dimension of jobs.P2VisualSpaceID.
const reviewedSpaceDimension = 1536

var (
	reviewedOnce sync.Once
	reviewedDefs map[string]definition
)

// reviewedDefinitions are the six reviewed pinned profiles (the reviewed
// OpenRouter defaults plus the ZDR reranker), keyed by profile id. A
// version-2 file may reuse one of these ids only with this definition.
func reviewedDefinitions() map[string]definition {
	reviewedOnce.Do(func() {
		reviewedDefs = map[string]definition{}
		cfg := OpenRouterDefaults("")
		add := func(r *Registry) {
			conn := r.Connections[cfg.Connection.Name].Connection
			for _, cp := range ProfileCapabilities {
				id, _, ok := r.Binding(cp)
				if !ok {
					continue
				}
				model, params, err := r.definition(cp, conn)
				if err != nil {
					continue
				}
				reviewedDefs[id] = definition{capability: cp, connection: conn.Name, target: conn.Target, model: model, params: params}
			}
		}
		add(registryFromLegacy(cfg))
		cfg.Rerank = QwenZDRRerank()
		add(registryFromLegacy(cfg))
	})
	return reviewedDefs
}

// flatten returns the leaves of a (possibly joined) error.
func flatten(err error) []error {
	if err == nil {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, e := range j.Unwrap() {
			out = append(out, flatten(e)...)
		}
		return out
	}
	return []error{err}
}

var tokenRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,63}$`)

// safeToken returns s for use in a message when it looks like a name, and
// a placeholder otherwise (never echo arbitrary operator text: it may be
// a credential in the wrong field).
func safeToken(s string) string {
	if tokenRe.MatchString(s) && !looksLikeKey(s) {
		return s
	}
	return "<invalid>"
}

func looksLikeKey(s string) bool {
	return len(s) > 40 || strings.HasPrefix(s, "sk-")
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
