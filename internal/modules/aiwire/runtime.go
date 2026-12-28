package aiwire

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

// Deps are what Open needs from the role besides the configuration.
type Deps struct {
	// Recorder persists provider request records (postgres.ProviderRequestStore).
	Recorder budget.Recorder
	// Ledger returns the native ledger of a budget account
	// (postgres.NewBudgetLedger). Required for a version-2 provider file.
	Ledger func(account string) (budget.Ledger, error)
	// AccountMatches reports whether the account exists in the database
	// with exactly the configured limits (postgres.BudgetAccountMatches).
	// A missing account is jobs.ErrNotFound.
	AccountMatches func(ctx context.Context, account string, spec budget.AccountSpec) (bool, error)
	Log            *slog.Logger
}

// Conn is one opened provider connection with the gate of its budget
// account. Connections that share an account share one gate.
type Conn struct {
	Spec     providers.ConnectionSpec
	Client   *providers.Client
	Gate     *budget.Gate
	Recorder budget.Recorder
	Loopback bool
}

// Guard returns the step guard of the connection.
func (c *Conn) Guard() providerstep.Guard {
	return providerstep.Guard{Gate: c.Gate, Recorder: c.Recorder, Connection: c.Spec.Name,
		Dialect: string(c.Spec.Dialect), Billing: budget.Billing(c.Spec.Billing)}
}

// Binding is one capability bound to a connection and an immutable
// profile.
type Binding struct {
	Profile jobs.Profile
	// Conn has no budget gate in a Catalog (plan-only: nothing can be sent).
	Conn *Conn
}

// VisionBinding is the bound vision capability.
type VisionBinding struct {
	Binding
	Adapter *providers.Vision
	Config  providers.VisionConfig
}

// ContentRatingBinding is the independent moderation contract using a
// vision-capable connection and its own immutable profile.
type ContentRatingBinding struct {
	Binding
	Adapter *providers.ContentRating
	Config  providers.ChatJSONConfig
}

// EmbeddingBinding is the bound embedding capability with its vector
// space: the profile is both the image document and the text query member.
type EmbeddingBinding struct {
	Binding
	Adapter *providers.Embeddings
	Config  providers.EmbeddingConfig
	Space   vectors.Space
	Member  vectors.Member
}

// RerankBinding is the bound text reranker.
type RerankBinding struct {
	Binding
	Adapter *providers.Rerank
	Config  providers.RerankConfig
}

// RegionsBinding is the bound region detector.
type RegionsBinding struct {
	Binding
	Adapter *providers.VLMDetector
	Config  providers.VLMDetectorConfig
}

// CompareBinding is the bound image comparison.
type CompareBinding struct {
	Binding
	Adapter *providers.Compare
	Config  providers.CompareConfig
}

// Runtime is the AI configuration of one role: the provider registry and
// the capabilities bound from it. A capability the provider file does not
// configure is nil.
type Runtime struct {
	Registry        *providers.Registry
	Vision          *VisionBinding
	ContentRating   *ContentRatingBinding
	Embedding       *EmbeddingBinding
	Representations []RepresentationBinding
	Rerank          *RerankBinding
	Regions         *RegionsBinding
	Compare         *CompareBinding
	// Phase is the ledger phase of the gates (campaign for the native
	// ledger).
	Phase budget.Phase
	conns map[string]*Conn
	gates map[string]*budget.Gate
}

// Legacy reports whether the provider file is the unversioned
// single-connection format (legacy campaign ledger).
func (r *Runtime) Legacy() bool { return r.Registry.Legacy() }

// Bindings returns the profile ids newly admitted jobs are bound to.
// Capabilities without a profile stay empty: a plan that needs one is
// unavailable (jobs.PlanWithBindings refuses it).
func (r *Runtime) Bindings() jobs.SemanticBindings {
	var b jobs.SemanticBindings
	if r.Vision != nil {
		b.Vision = r.Vision.Profile.ID
	}
	if r.ContentRating != nil {
		b.ContentRating = r.ContentRating.Profile.ID
	}
	if r.Embedding != nil {
		b.Embedding = r.Embedding.Profile.ID
	}
	if r.Regions != nil {
		b.Detect = r.Regions.Profile.ID
	}
	if r.Compare != nil {
		b.Compare = r.Compare.Profile.ID
	}
	for _, rep := range r.Representations {
		switch rep.Name {
		case "semantic":
			b.Semantic = rep.Profile.ID
		case "affective":
			b.Affective = rep.Profile.ID
		case "subject":
			b.Subject = rep.Profile.ID
		case "region":
			b.RegionEmbedding = rep.Profile.ID
		case "enriched":
			b.Enriched = rep.Profile.ID
		}
	}
	return b
}

// Profiles lists the bound profiles in a stable order (vision, embedding,
// rerank, regions, compare).
func (r *Runtime) Profiles() []jobs.Profile {
	var out []jobs.Profile
	if r.Vision != nil {
		out = append(out, r.Vision.Profile)
	}
	if r.ContentRating != nil {
		out = append(out, r.ContentRating.Profile)
	}
	if r.Embedding != nil {
		out = append(out, r.Embedding.Profile)
	}
	if r.Rerank != nil {
		out = append(out, r.Rerank.Profile)
	}
	if r.Regions != nil {
		out = append(out, r.Regions.Profile)
	}
	if r.Compare != nil {
		out = append(out, r.Compare.Profile)
	}
	for _, rep := range r.Representations {
		out = append(out, rep.Profile)
	}
	return out
}

// Accounts returns the budget accounts used by the opened connections,
// sorted.
func (r *Runtime) Accounts() []string {
	out := make([]string, 0, len(r.gates))
	for a := range r.gates {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

// Gate returns the gate of an opened budget account.
func (r *Runtime) Gate(account string) *budget.Gate { return r.gates[account] }

// LoadRegistry loads the provider file named by the providers section.
// It never reads a key.
func LoadRegistry(pc config.ProvidersConfig) (*providers.Registry, error) {
	if pc.ConfigFile == "" {
		return nil, errors.New("aiwire: providers.config_file is not set")
	}
	reg, err := providers.LoadRegistry(pc.ConfigFile, providers.RegistryOptions{SecretsDir: pc.SecretsDir})
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) {
		return nil, fmt.Errorf("providers.config_file (BOOELUO_PROVIDERS_CONFIG_FILE): mount the AI provider file there, "+
			"or set providers.enabled: false for roles that can run without AI: %w", err)
	}
	if err != nil {
		return nil, err
	}
	if err := checkLedgerChoice(pc, reg); err != nil {
		return nil, err
	}
	return reg, nil
}

// checkLedgerChoice refuses ambiguous combinations of the legacy and the
// version-2 AI configuration instead of silently choosing one budget
// authority.
func checkLedgerChoice(pc config.ProvidersConfig, reg *providers.Registry) error {
	legacyLedger := pc.Ledger.Script != "" || pc.Ledger.Dir != ""
	switch {
	case reg.Legacy() && pc.Ledger.Script == "":
		return errors.New("aiwire: the provider file has no `version` (legacy single-connection format), which requires the " +
			"legacy campaign ledger (providers.ledger.script); convert the file to `version: 2` to use the built-in " +
			"PostgreSQL budget ledger (see deploy/config/providers.example.yaml)")
	case !reg.Legacy() && legacyLedger:
		return errors.New("aiwire: conflicting AI configuration: a version-2 provider file uses the built-in PostgreSQL " +
			"budget ledger, but providers.ledger.script/dir (legacy campaign ledger) is also set; remove providers.ledger " +
			"(BOOELUO_PROVIDERS_LEDGER_SCRIPT, BOOELUO_PROVIDERS_LEDGER_DIR), or keep the legacy provider file")
	}
	return nil
}

// Catalog binds every configured capability on plan-only clients: profile
// identities, the vector space and request plans are available, no key is
// read and nothing can be sent (migrate provisioning, -ai-check, the API's
// status of capabilities it does not serve).
func Catalog(reg *providers.Registry) (*Runtime, error) {
	return bind(reg, providers.ProfileCapabilities, func(name string) (*Conn, error) {
		spec, _ := reg.Connection(name)
		cl, err := reg.NewPlanOnlyClient(name)
		if err != nil {
			return nil, err
		}
		return &Conn{Spec: spec, Client: cl, Loopback: IsLoopbackURL(spec.BaseURL)}, nil
	})
}

// Open loads the provider file, opens the connections bound by the given
// capabilities (providers.ProfileVision, ...; none = all) and their budget
// gates. Only the keys of those connections are read. It fails when the
// budget authority is not usable: every later provider call would be
// refused anyway, and a role that starts must be able to account for what
// it sends.
func Open(ctx context.Context, pc config.ProvidersConfig, d Deps, caps ...string) (*Runtime, error) {
	reg, err := LoadRegistry(pc)
	if err != nil {
		return nil, err
	}
	if len(caps) == 0 {
		caps = providers.ProfileCapabilities
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	phase := budget.PhaseCampaign
	ledgerFor := d.Ledger
	if reg.Legacy() {
		phase = budget.Phase(pc.Ledger.Phase)
		cli := &budget.CLI{Python: pc.Ledger.Python, Script: pc.Ledger.Script, Dir: pc.Ledger.Dir, Timeout: pc.Ledger.Timeout}
		ledgerFor = func(string) (budget.Ledger, error) { return cli, nil }
	} else if ledgerFor == nil || d.AccountMatches == nil {
		return nil, errors.New("aiwire: the native budget ledger is not wired for this role")
	}
	gates := map[string]*budget.Gate{}
	gateFor := func(spec providers.ConnectionSpec) (*budget.Gate, error) {
		if g, ok := gates[spec.BudgetAccount]; ok {
			return g, nil
		}
		led, err := ledgerFor(spec.BudgetAccount)
		if err != nil {
			return nil, err
		}
		slots := 1
		if !reg.Legacy() {
			acct := reg.Budget.Accounts[spec.BudgetAccount].WithDefaults()
			same, err := d.AccountMatches(ctx, spec.BudgetAccount, acct)
			switch {
			case errors.Is(err, jobs.ErrNotFound):
				return nil, fmt.Errorf("aiwire: budget account %q is not provisioned in the database (run migrate; with Compose: make compose-up)", spec.BudgetAccount)
			case err != nil:
				return nil, fmt.Errorf("aiwire: budget account %q: %w", spec.BudgetAccount, err)
			case !same:
				return nil, fmt.Errorf("aiwire: budget account %q has other limits in the database than in the provider file "+
					"(run migrate to apply the configured limits; with Compose: make compose-up)", spec.BudgetAccount)
			}
			slots = acct.MaxConcurrentPaid
		}
		if _, err := led.Status(ctx); err != nil {
			return nil, fmt.Errorf("aiwire: budget ledger of account %q unavailable: %w", spec.BudgetAccount, err)
		}
		g, err := budget.NewGate(led, phase, d.Log)
		if err != nil {
			return nil, err
		}
		gates[spec.BudgetAccount] = g.WithPaidSlots(slots)
		return gates[spec.BudgetAccount], nil
	}
	rt, err := bind(reg, caps, func(name string) (*Conn, error) {
		spec, _ := reg.Connection(name)
		loop := IsLoopbackURL(spec.BaseURL)
		if reg.Legacy() && pc.Ledger.Dir != "" && !loop {
			return nil, errors.New("aiwire: providers.ledger.dir (test ledger) is only allowed for a loopback provider endpoint")
		}
		cl, err := reg.NewClient(name)
		if err != nil {
			return nil, err
		}
		g, err := gateFor(spec)
		if err != nil {
			return nil, err
		}
		return &Conn{Spec: spec, Client: cl, Gate: g, Recorder: d.Recorder, Loopback: loop}, nil
	})
	if err != nil {
		return nil, err
	}
	rt.Phase, rt.gates = phase, gates
	return rt, nil
}

func wants(caps []string, c string) bool {
	for _, x := range caps {
		if x == c {
			return true
		}
	}
	return false
}

// bind builds the adapters and profiles of the requested capability
// blocks; open is called once per connection.
func bind(reg *providers.Registry, caps []string, open func(name string) (*Conn, error)) (*Runtime, error) {
	rt := &Runtime{Registry: reg, Phase: budget.PhaseCampaign, conns: map[string]*Conn{}, gates: map[string]*budget.Gate{}}
	conn := func(name string) (*Conn, error) {
		if c, ok := rt.conns[name]; ok {
			return c, nil
		}
		if _, ok := reg.Connection(name); !ok {
			return nil, fmt.Errorf("aiwire: provider connection %q is not configured", name)
		}
		c, err := open(name)
		if err != nil {
			return nil, err
		}
		rt.conns[name] = c
		return c, nil
	}
	p := reg.Profiles
	wholeFingerprint := "remote-whole-1536"
	conditional := reg.AnalysisPreprocessing == content.AnalysisConditionalV2
	if conditional {
		wholeFingerprint = content.WholeConditionalProfile
	}
	if b := p.Vision; b != nil && wants(caps, providers.ProfileVision) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewVision(c.Client, b.VisionConfig)
		if err != nil {
			return nil, err
		}
		if ad.PromptID() != providers.VisionPromptID && b.ID == jobs.P2VisionProfileID {
			return nil, errors.New("aiwire: vision v2 requires a new profile id")
		}
		pr, err := newProfile(b.ID, jobs.CapabilityVision, c.Spec, b.Model, 0, wholeFingerprint, ad.PromptID(), ad.Params())
		if err != nil {
			return nil, err
		}
		rt.Vision = &VisionBinding{Binding{pr, c}, ad, ad.Config()}
	}
	if b := p.ContentRating; b != nil && wants(caps, providers.ProfileContentRating) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewContentRatingWithContract(c.Client, b.ChatJSONConfig, b.DetailContract)
		if err != nil {
			return nil, err
		}
		pr, err := newProfile(b.ID, jobs.CapabilityVision, c.Spec, b.Model, 0, wholeFingerprint, ad.ContractVersion(), ad.Params())
		if err != nil {
			return nil, err
		}
		rt.ContentRating = &ContentRatingBinding{Binding{pr, c}, ad, ad.Config()}
	}
	if b := p.Embedding; b != nil && wants(caps, providers.ProfileEmbedding) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewEmbeddings(c.Client, b.EmbeddingConfig)
		if err != nil {
			return nil, err
		}
		pr, err := newProfile(b.ID, jobs.CapabilityEmbedding, c.Spec, b.Model, b.Dimensions, wholeFingerprint,
			embeddingContract(c.Spec.Dialect), ad.Params())
		if err != nil {
			return nil, err
		}
		sp, m, err := embeddingSpace(b.Space, pr)
		if err != nil {
			return nil, err
		}
		rt.Embedding = &EmbeddingBinding{Binding{pr, c}, ad, b.EmbeddingConfig, sp, m}
	}
	if wants(caps, providers.ProfileEmbedding) {
		for _, b := range reg.Representations {
			c, err := conn(b.Connection)
			if err != nil {
				return nil, err
			}
			rep, err := bindRepresentationWithPreprocessing(b, c, conditional)
			if err != nil {
				return nil, err
			}
			rt.Representations = append(rt.Representations, rep)
		}
	}
	if b := p.Rerank; b != nil && wants(caps, providers.ProfileRerank) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewRerank(c.Client, b.RerankConfig)
		if err != nil {
			return nil, err
		}
		id := b.ID
		if id == "" {
			id = RerankProfileID
		}
		pr, err := newProfile(id, jobs.CapabilityRerank, c.Spec, b.Model, 0, "text-only", "rerank-text.v1", ad.Params())
		if err != nil {
			return nil, err
		}
		rt.Rerank = &RerankBinding{Binding{pr, c}, ad, b.RerankConfig}
	}
	if b := p.Regions; b != nil && wants(caps, providers.ProfileRegions) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewVLMDetector(c.Client, b.VLMDetectorConfig)
		if err != nil {
			return nil, err
		}
		pr, err := newProfile(b.ID, jobs.CapabilityDetection, c.Spec, b.Model, 0, wholeFingerprint,
			providers.RegionDetectPromptID, ad.Params())
		if err != nil {
			return nil, err
		}
		rt.Regions = &RegionsBinding{Binding{pr, c}, ad, b.VLMDetectorConfig}
	}
	if b := p.Compare; b != nil && wants(caps, providers.ProfileCompare) {
		c, err := conn(b.Connection)
		if err != nil {
			return nil, err
		}
		ad, err := providers.NewCompare(c.Client, b.CompareConfig)
		if err != nil {
			return nil, err
		}
		pr, err := newProfile(b.ID, jobs.CapabilityComparison, c.Spec, b.Model, 0, wholeFingerprint,
			providers.ComparePromptID, ad.Params())
		if err != nil {
			return nil, err
		}
		rt.Compare = &CompareBinding{Binding{pr, c}, ad, b.CompareConfig}
	}
	for _, pr := range rt.Profiles() {
		if err := checkReviewed(pr); err != nil {
			return nil, err
		}
	}
	return rt, nil
}

// embeddingContract names the embeddings wire contract of a dialect.
func embeddingContract(d providers.Dialect) string {
	if d==providers.DialectOllamaNative{return "ollama-native-embed.v1"}
	if d == providers.DialectOpenRouter {
		return "openrouter-embeddings.v1"
	}
	return "openai-embeddings.v1"
}

// newProfile builds the immutable identity of a bound capability: the
// provider target, model, dimension, preprocessing, output contract,
// connection and the canonical request parameters (which include routing
// and privacy restrictions).
func newProfile(id string, capability jobs.Capability, conn providers.ConnectionSpec, model string, dim int,
	preprocessing, contract string, params map[string]any) (jobs.Profile, error) {
	canon, err := jobs.CanonicalParams(params)
	if err != nil {
		return jobs.Profile{}, err
	}
	pr := jobs.Profile{ID: id, Capability: capability, Provider: conn.Target, Model: model, ModelRevision: "unpinned",
		Dimension: dim, PreprocessingFingerprint: preprocessing, Connection: conn.Name, ContractVersion: contract, Params: canon}
	if err := pr.Validate(); err != nil {
		return jobs.Profile{}, fmt.Errorf("aiwire: profile %q: %w", id, err)
	}
	return pr, nil
}

// embeddingSpace is the vector space of an embedding profile: cosine, the
// profile's dimension, the profile as image document and text query
// member. The reviewed space id keeps its reviewed definition; any other
// model or dimension needs its own space id, so vectors of different
// models are never compared.
func embeddingSpace(id string, pr jobs.Profile) (vectors.Space, vectors.Member, error) {
	sp := vectors.Space{ID: id, Dimension: pr.Dimension, Metric: vectors.Cosine, Normalization: vectors.NormNone,
		Description: fmt.Sprintf("whole-image visual space of profile %s (%d): image documents and text queries", pr.ID, pr.Dimension)}
	if id == jobs.P2VisualSpaceID {
		if pr.ID != jobs.P2EmbeddingProfileID {
			return vectors.Space{}, vectors.Member{}, fmt.Errorf("aiwire: vector space %q is the reviewed space of profile %q; "+
				"give embedding profile %q its own space id (profiles.embedding.space)", id, jobs.P2EmbeddingProfileID, pr.ID)
		}
		sp = VisualSpace()
	}
	if err := sp.Validate(); err != nil {
		return vectors.Space{}, vectors.Member{}, err
	}
	m := vectors.Member{SpaceID: id, ProfileID: pr.ID, Role: vectors.RoleBoth,
		Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}
	return sp, m, m.Validate()
}

// checkReviewed keeps the reviewed profile ids bound to their reviewed
// definitions; any other id is an operator-defined profile, registered by
// provisioning and immutable from then on (ProfileStore.Register refuses a
// different definition under an existing id).
func checkReviewed(p jobs.Profile) error {
	pinned, err := PinnedProfiles()
	if err != nil {
		return err
	}
	for _, q := range pinned {
		if q.ID == p.ID && q.Fingerprint() != p.Fingerprint() {
			return fmt.Errorf("aiwire: profile %q differs from its reviewed definition (use a new id)", p.ID)
		}
	}
	return nil
}

func sortStrings(s []string) { sort.Strings(s) }
