package providers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// fakeKey is a recognizable credential that must never reach an error.
const fakeKey = "sk-or-v1-FAKEKEY0123456789abcdefFAKEKEY"

const templateDir = "../../../deploy/config"

// legacyYAML is an unversioned single-connection file (the format every
// deployment used before version 2).
const legacyYAML = `connection:
  name: openrouter
  dialect: openrouter
  target: openrouter
  base_url: https://openrouter.ai/api/v1
  api_key_file: KEYFILE
  capabilities: [vision, embedding.text, embedding.image, embedding.mixed, rerank.text]
vision:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  max_tokens: 768
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
embedding:
  model: google/gemini-embedding-2
  routing: {only: [google-ai-studio], data_collection: deny}
  dimensions: 1536
  prices: {prompt_per_m: "0.20", image_per_m: "0.45", snapshot: openrouter-2026-12-07}
rerank:
  model: nvidia/nemotron-3.5-rerank-8b:free
  routing: {only: [nvidia]}
regions:
  id: or-qwen4-detect-v1
  max_regions: 8
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
compare:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
`

// v2YAML is a valid two-connection file. Tests derive invalid files from
// it by replacing one line.
const v2YAML = `version: 2
budget:
  accounts:
    default:
      cap_usd: "5.00"
connections:
  openrouter:
    dialect: openrouter
    target: openrouter
    base_url: https://openrouter.ai/api/v1
    auth: api_key
    api_key_file: openrouter_api_key
    budget_account: default
    billing: reported
  side:
    dialect: openai_compatible
    target: custom
    base_url: https://rerank.example.internal/v1
    api_key_env: SIDE_API_KEY
    budget_account: default
    billing: estimated
    capabilities: [rerank.text, vision]
profiles:
  vision:
    id: or-qwen4-vision-v1
    connection: openrouter
    model: qwen/qwen4-35b-a3b
    routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
    max_tokens: 768
    temperature: 0.2
    prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
  embedding:
    id: or-gemini-embed2-1536-v1
    connection: openrouter
    space: p2-visual-gemini2-1536-v1
    model: google/gemini-embedding-2
    routing: {only: [google-ai-studio], data_collection: deny}
    dimensions: 1536
    prices: {prompt_per_m: "0.20", image_per_m: "0.45", snapshot: openrouter-2026-12-07}
  rerank:
    id: side-rerank-v1
    connection: side
    model: example/reranker
    prices: {request_usd: "0.001"}
  compare:
    id: side-compare-v1
    connection: side
    model: example/vlm
    prices: {prompt_per_m: "0.10"}
`

func writeFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func noEnv(string) (string, bool) { return "", false }

func loadString(t *testing.T, body string) (*Registry, error) {
	t.Helper()
	dir := t.TempDir()
	return LoadRegistry(writeFile(t, dir, "providers.yaml", body), RegistryOptions{LookupEnv: noEnv})
}

func mustLoad(t *testing.T, body string) *Registry {
	t.Helper()
	r, err := loadString(t, body)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	return r
}

// swap replaces exactly one occurrence of old in v2YAML.
func swap(t *testing.T, old, repl string) string {
	t.Helper()
	if strings.Count(v2YAML, old) != 1 {
		t.Fatalf("fixture line %q must occur exactly once", old)
	}
	return strings.Replace(v2YAML, old, repl, 1)
}

func TestRegistryLegacyFileKeepsItsConfig(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "providers.yaml", strings.Replace(legacyYAML, "KEYFILE", "/run/secrets/openrouter_api_key", 1))
	want, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	// SecretsDir must not touch a legacy file.
	r, err := LoadRegistry(path, RegistryOptions{SecretsDir: "/elsewhere", LookupEnv: noEnv})
	if err != nil {
		t.Fatal(err)
	}
	if !r.Legacy() || r.Version != 0 {
		t.Fatalf("legacy = %v, version = %d", r.Legacy(), r.Version)
	}
	if !reflect.DeepEqual(r.LegacyConfig(), want) {
		t.Fatalf("legacy config differs:\n got %+v\nwant %+v", r.LegacyConfig(), want)
	}
	if !reflect.DeepEqual(want, OpenRouterDefaults("/run/secrets/openrouter_api_key")) {
		t.Fatal("the legacy fixture no longer equals the reviewed defaults")
	}
	spec, ok := r.Connection("openrouter")
	if !ok || len(r.Connections) != 1 {
		t.Fatalf("connections = %v", r.Connections)
	}
	if spec.Auth != AuthAPIKey || spec.Billing != BillingReported || spec.BudgetAccount != "" ||
		spec.APIKeyFile != "/run/secrets/openrouter_api_key" {
		t.Fatalf("spec = %+v", spec)
	}
	if len(r.Budget.Accounts) != 0 {
		t.Fatalf("legacy registry has budget accounts: %v", r.Budget.Accounts)
	}
	ids := map[string]string{}
	for _, cp := range ProfileCapabilities {
		id, conn, ok := r.Binding(cp)
		if cp == ProfileContentRating {
			if ok {
				t.Fatal("legacy registry unexpectedly enables independent content rating")
			}
			continue
		}
		if !ok || conn != "openrouter" {
			t.Fatalf("%s: ok=%v conn=%q", cp, ok, conn)
		}
		ids[cp] = id
	}
	wantIDs := map[string]string{ProfileVision: jobs.P2VisionProfileID, ProfileEmbedding: jobs.P2EmbeddingProfileID,
		ProfileRerank: "or-nemotron-rerank-text-v1", ProfileRegions: jobs.P2DetectProfileID, ProfileCompare: jobs.P2CompareProfileID}
	if !reflect.DeepEqual(ids, wantIDs) {
		t.Fatalf("ids = %v", ids)
	}
	if r.Profiles.Embedding.Space != jobs.P2VisualSpaceID {
		t.Fatalf("space = %q", r.Profiles.Embedding.Space)
	}
	if got := r.UsedConnections(); !reflect.DeepEqual(got, []string{"openrouter"}) {
		t.Fatalf("used = %v", got)
	}
	// Plan-only never reads the (absent) key file; a real client does.
	if _, err := r.NewPlanOnlyClient("openrouter"); err != nil {
		t.Fatalf("plan-only: %v", err)
	}
	if _, err := r.NewClient("openrouter"); err == nil || !strings.Contains(err.Error(), "read api_key_file") {
		t.Fatalf("legacy client error = %v", err)
	}
}

func TestRegistryLegacyAuthDerivedAsToday(t *testing.T) {
	// No key file: unauthenticated. Loopback works, remote is refused by
	// the unchanged legacy rule when a sending client is built.
	local := "connection: {name: local, dialect: openai_compatible, target: ollama, base_url: 'http://127.0.0.1:11434/v1', allow_loopback_http: true}\n" +
		"vision: {model: llava}\n"
	r := mustLoad(t, local)
	spec, _ := r.Connection("local")
	if spec.Auth != AuthNone {
		t.Fatalf("auth = %q", spec.Auth)
	}
	if r.Profiles.Vision == nil || r.Profiles.Embedding != nil || r.Profiles.Rerank != nil {
		t.Fatalf("profiles = %+v", r.Profiles)
	}
	if _, err := r.NewClient("local"); err != nil {
		t.Fatal(err)
	}
	remote := "connection: {name: remote, dialect: openai_compatible, target: groq, base_url: 'https://api.example.com/v1'}\n" +
		"vision: {model: llava}\n"
	r = mustLoad(t, remote)
	if _, err := r.NewClient("remote"); err == nil || !strings.Contains(err.Error(), "api_key_file is required for a non-loopback endpoint") {
		t.Fatalf("err = %v", err)
	}
	// A relative legacy key path is used as written (not anchored).
	rel := strings.Replace(legacyYAML, "KEYFILE", "keys/openrouter", 1)
	r = mustLoad(t, rel)
	if spec, _ := r.Connection("openrouter"); spec.APIKeyFile != "keys/openrouter" {
		t.Fatalf("legacy key path was rewritten: %q", spec.APIKeyFile)
	}
	// Unknown fields still fail, and a version other than 2 is refused.
	if _, err := loadString(t, local+"bogus: 1\n"); err == nil {
		t.Fatal("unknown legacy field accepted")
	}
	for _, v := range []string{"1", "3", "\"2\"", "two", "2.0"} {
		if _, err := loadString(t, "version: "+v+"\n"+local); err == nil || !strings.Contains(err.Error(), "version: must be 2") {
			t.Fatalf("version %s: %v", v, err)
		}
	}
}

func TestRegistryTemplatesLoad(t *testing.T) {
	load := func(name string) *Registry {
		t.Helper()
		r, err := LoadRegistry(filepath.Join(templateDir, name), RegistryOptions{SecretsDir: "/run/secrets/ai", LookupEnv: noEnv})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if r.Legacy() || r.Version != RegistryVersion {
			t.Fatalf("%s: version %d", name, r.Version)
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, c := range r.UsedConnections() {
			if _, err := r.NewPlanOnlyClient(c); err != nil {
				t.Fatalf("%s: plan-only client %s: %v", name, c, err)
			}
		}
		return r
	}

	t.Run("openrouter-legacy", func(t *testing.T) {
		r := load("providers.legacy.example.yaml")
		def := OpenRouterDefaults("")
		spec, _ := r.Connection("openrouter")
		if spec.Auth != AuthAPIKey || spec.Billing != BillingReported || spec.BudgetAccount != "default" ||
			spec.APIKeyFile != "/run/secrets/ai/openrouter_api_key" {
			t.Fatalf("spec = %+v", spec)
		}
		gotConn := spec.Connection
		gotConn.APIKeyFile = ""
		if !reflect.DeepEqual(gotConn, def.Connection) {
			t.Fatalf("connection differs from the reviewed defaults:\n got %+v\nwant %+v", gotConn, def.Connection)
		}
		if a := r.Budget.Accounts["default"]; a.CapUSD != "5.00" || a.MaxConcurrentPaid != 1 || a.MaxAttempts == 0 {
			t.Fatalf("account = %+v", a)
		}
		p := r.Profiles
		if p.Vision.ID != jobs.P2VisionProfileID || !reflect.DeepEqual(p.Vision.VisionConfig, def.Vision) {
			t.Fatalf("vision = %+v", p.Vision)
		}
		if p.Embedding.ID != jobs.P2EmbeddingProfileID || p.Embedding.Space != jobs.P2VisualSpaceID ||
			!reflect.DeepEqual(p.Embedding.EmbeddingConfig, def.Embedding) {
			t.Fatalf("embedding = %+v", p.Embedding)
		}
		wantRerank := def.Rerank
		wantRerank.ID = "or-nemotron-rerank-text-v1"
		if !reflect.DeepEqual(p.Rerank.RerankConfig, wantRerank) {
			t.Fatalf("rerank = %+v", p.Rerank)
		}
		if !reflect.DeepEqual(p.Regions.VLMDetectorConfig, def.Regions) {
			t.Fatalf("regions = %+v", p.Regions)
		}
		if p.Compare.ID != jobs.P2CompareProfileID || !reflect.DeepEqual(p.Compare.CompareConfig, def.Compare) {
			t.Fatalf("compare = %+v", p.Compare)
		}
	})

	t.Run("openrouter-full", func(t *testing.T) {
		r := load("providers.example.yaml")
		def := OpenRouterDefaults("")
		v := r.Profiles.Vision
		if v == nil || v.ID != "or-qwen4-35b-a3b-venice-fp8-v3-auto-repair-conditional-v4" || v.AnalysisVersion != VisionAnalysisV3 || v.ContentRating || v.ValidationPolicy != "repair-vision-v1" || v.Model != def.Vision.Model || v.ProviderMaxTokens != 65536 || v.ProviderContextTokens != 500000 || v.CompletionCap != 0 {
			t.Fatalf("vision = %+v", v)
		}
		client, err := r.NewPlanOnlyClient(v.Connection)
		if err != nil {
			t.Fatal(err)
		}
		vision, err := NewVision(client, v.VisionConfig)
		if err != nil {
			t.Fatal(err)
		}
		if vision.Config().MaxTokens != 65536 {
			t.Fatalf("effective Vision bound = %d", vision.Config().MaxTokens)
		}
		if r.AnalysisPreprocessing != "conditional-v2" {
			t.Fatalf("preprocessing = %q", r.AnalysisPreprocessing)
		}
		if cr := r.Profiles.ContentRating; cr == nil || cr.ID != "or-qwen4-35b-a3b-venice-fp8-rating-v2" || cr.DetailContract != "v2" || cr.MaxTokens != 512 || cr.Model != def.Vision.Model {
			t.Fatalf("independent rating = %+v", cr)
		}
		if p := r.Profiles.Embedding; p == nil || p.ID != "or-gemini-embed2-1536-conditional-v2" || p.Space != "p2-visual-gemini2-1536-conditional-v2" || !reflect.DeepEqual(p.EmbeddingConfig, def.Embedding) {
			t.Fatalf("conditional visual identity = %+v", p)
		}
		if len(r.Representations) != 5 {
			t.Fatalf("representations: %+v", r.Representations)
		}
		for _, rep := range r.Representations {
			if rep.Connection != "openrouter" || !reflect.DeepEqual(rep.Config, r.Profiles.Embedding.EmbeddingConfig) {
				t.Fatalf("representation %s did not inherit the visual profile", rep.Name)
			}
		}
	})

	t.Run("mixed", func(t *testing.T) {
		r := load("providers.mixed.example.yaml")
		if len(r.Representations) != 5 || r.Profiles.Vision.AnalysisVersion != VisionAnalysisV3 {
			t.Fatalf("mixed template lacks full v5 bindings")
		}
		if got := r.UsedConnections(); !reflect.DeepEqual(got, []string{"openrouter", "reranker"}) {
			t.Fatalf("used = %v", got)
		}
		if got := r.UsedConnections(ProfileRerank); !reflect.DeepEqual(got, []string{"reranker"}) {
			t.Fatalf("rerank on %v", got)
		}
		if got := r.UsedConnections(ProfileVision, ProfileEmbedding, ProfileRegions, ProfileCompare); !reflect.DeepEqual(got, []string{"openrouter"}) {
			t.Fatalf("others on %v", got)
		}
		a, _ := r.Connection("openrouter")
		b, _ := r.Connection("reranker")
		if a.BudgetAccount != b.BudgetAccount || len(r.Budget.Accounts) != 1 {
			t.Fatalf("accounts: %q %q %v", a.BudgetAccount, b.BudgetAccount, r.Budget.Accounts)
		}
		if b.Dialect != DialectOpenAICompatible || b.Billing != BillingEstimated {
			t.Fatalf("reranker = %+v", b)
		}
		if _, ok := reviewedDefinitions()[r.Profiles.Rerank.ID]; ok {
			t.Fatal("the mixed template must not reuse a reviewed rerank id")
		}
	})

	t.Run("selfhosted", func(t *testing.T) {
		r := load("providers.selfhosted.example.yaml")
		if len(r.Connections) != 1 {
			t.Fatalf("connections = %v", r.Connections)
		}
		spec, _ := r.Connection(r.UsedConnections()[0])
		if spec.Auth != AuthNone || spec.Billing != BillingFree || spec.APIKeyFile != "" || spec.APIKeyEnv != "" ||
			!spec.AllowLoopbackHTTP || spec.Dialect != DialectOpenAICompatible {
			t.Fatalf("spec = %+v", spec)
		}
		for _, cp := range ProfileCapabilities {
			id, _, ok := r.Binding(cp)
			if !ok {
				continue
			}
			if _, reviewed := reviewedDefinitions()[id]; reviewed {
				t.Fatalf("%s reuses reviewed id %q", cp, id)
			}
			for _, need := range profileNeeds[cp] {
				if !spec.Supports(need) {
					t.Fatalf("%s bound although %s is not declared", cp, need)
				}
			}
		}
		// A real client needs no key at all.
		if _, err := r.NewClient(r.UsedConnections()[0]); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRegistryMultipleConnections(t *testing.T) {
	r := mustLoad(t, v2YAML)
	if got := r.UsedConnections(); !reflect.DeepEqual(got, []string{"openrouter", "side"}) {
		t.Fatalf("used = %v", got)
	}
	if got := r.UsedConnections(ProfileVision, ProfileEmbedding); !reflect.DeepEqual(got, []string{"openrouter"}) {
		t.Fatalf("vision+embedding on %v", got)
	}
	if got := r.UsedConnections(ProfileRerank, ProfileCompare); !reflect.DeepEqual(got, []string{"side"}) {
		t.Fatalf("rerank+compare on %v", got)
	}
	if got := r.UsedConnections(ProfileRegions, "nonsense"); len(got) != 0 {
		t.Fatalf("unbound capability resolved to %v", got)
	}
	if id, conn, ok := r.Binding(ProfileRerank); !ok || id != "side-rerank-v1" || conn != "side" {
		t.Fatalf("binding = %q %q %v", id, conn, ok)
	}
	side, ok := r.Connection("side")
	if !ok || side.Name != "side" || side.Auth != AuthAPIKey || side.APIKeyEnv != "SIDE_API_KEY" {
		t.Fatalf("side = %+v", side)
	}
	if _, ok := r.Connection("missing"); ok {
		t.Fatal("unknown connection found")
	}
	// Adapters of different capabilities are built on different connections.
	oc, err := r.NewPlanOnlyClient("openrouter")
	if err != nil {
		t.Fatal(err)
	}
	sc, err := r.NewPlanOnlyClient("side")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewVision(oc, r.Profiles.Vision.VisionConfig); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRerank(sc, r.Profiles.Rerank.RerankConfig); err != nil {
		t.Fatal(err)
	}
	if oc.Connection().Dialect == sc.Connection().Dialect {
		t.Fatal("both clients share a dialect")
	}
	if _, err := r.NewClient("missing"); err == nil {
		t.Fatal("client for an unknown connection")
	}
	// An unused connection is fine.
	unused := v2YAML[:strings.Index(v2YAML, "  rerank:")]
	r = mustLoad(t, unused)
	if got := r.UsedConnections(); !reflect.DeepEqual(got, []string{"openrouter"}) {
		t.Fatalf("used = %v", got)
	}
}

func TestRegistryRejections(t *testing.T) {
	header := v2YAML[:strings.Index(v2YAML, "profiles:")]
	cases := []struct {
		name string
		body string
		want []string
	}{
		{"unknown top-level field", v2YAML + "extra: 1\n", []string{"field extra not found"}},
		{"unknown connection field", swap(t, "    billing: reported\n", "    billing: reported\n    insecure_skip_verify: true\n"),
			[]string{"field insecure_skip_verify not found"}},
		{"unknown profile field", swap(t, "    dimensions: 1536\n", "    dimensions: 1536\n    fallback: x\n"), []string{"field fallback not found"}},
		{"legacy keys in a versioned file", v2YAML + "vision: {model: x}\n", []string{"vision: this is a setting of the legacy unversioned format"}},
		{"no connections", "version: 2\nbudget: {accounts: {default: {cap_usd: \"1\"}}}\nprofiles: {vision: {id: a, connection: x, model: m}}\n",
			[]string{"connections: declare at least one connection", "profiles.vision.connection: connection \"x\" is not declared"}},
		{"no profiles", header, []string{"profiles: bind at least one capability"}},
		{"empty profiles", header + "profiles: {}\n", []string{"profiles: bind at least one capability"}},
		{"name differs from key", swap(t, "  side:\n", "  side:\n    name: other\n"), []string{"connections.side.name: remove this field"}},
		{"bad connection name", swap(t, "  side:\n", "  Side:\n"), []string{"connections.Side: name must match", "profiles.rerank.connection: connection \"side\" is not declared"}},
		{"missing key", swap(t, "    api_key_env: SIDE_API_KEY\n", ""),
			[]string{"connections.side: no key is configured", "set auth: none explicitly"}},
		{"file and env", swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: SIDE_API_KEY\n    api_key_file: side_key\n"),
			[]string{"connections.side: set exactly one of api_key_file and api_key_env"}},
		{"auth none with key", swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: SIDE_API_KEY\n    auth: none\n"),
			[]string{"connections.side.auth: none conflicts with api_key_file/api_key_env"}},
		{"unknown auth", swap(t, "    auth: api_key\n", "    auth: bearer\n"), []string{"connections.openrouter.auth: must be api_key or none"}},
		{"env is not a name", swap(t, "SIDE_API_KEY", "side-key"), []string{"connections.side.api_key_env: must be the NAME"}},
		{"reported on openai_compatible", swap(t, "    billing: estimated\n", "    billing: reported\n"),
			[]string{"connections.side.billing: reported needs dialect openrouter"}},
		{"billing missing", swap(t, "    billing: estimated\n", ""), []string{"connections.side.billing: is required"}},
		{"billing unknown", swap(t, "    billing: estimated\n", "    billing: prepaid\n"), []string{"connections.side.billing: must be reported, estimated or free"}},
		{"budget account missing", swap(t, "    budget_account: default\n    billing: reported\n", "    billing: reported\n"),
			[]string{"connections.openrouter.budget_account: is required"}},
		{"budget account unknown", swap(t, "    budget_account: default\n    billing: reported\n", "    budget_account: other\n    billing: reported\n"),
			[]string{"connections.openrouter.budget_account: account \"other\" is not declared under budget.accounts"}},
		{"budget cap invalid", swap(t, "      cap_usd: \"5.00\"\n", "      cap_usd: \"five\"\n      max_concurrent_paid: 99\n"),
			[]string{"budget.accounts.default: cap_usd must be a plain decimal string", "budget.accounts.default: max_concurrent_paid must be between"}},
		{"budget account id invalid", swap(t, "    default:\n", "    Default:\n"), []string{"budget.accounts.Default: the account id must match"}},
		{"http to a remote host", swap(t, "https://rerank.example.internal/v1", "http://rerank.example.internal/v1"),
			[]string{"connections.side: base_url must use https"}},
		{"forbidden header", swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: SIDE_API_KEY\n    headers: {Authorization: x}\n"),
			[]string{"connections.side: header \"Authorization\" is not allowed"}},
		{"proxy with credentials", swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: SIDE_API_KEY\n    proxy_url: 'http://u:p@proxy:3128'\n"),
			[]string{"connections.side: proxy_url must be an http(s) URL without credentials"}},
		{"response bound", swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: SIDE_API_KEY\n    max_response_bytes: 1\n"),
			[]string{"connections.side: max_response_bytes out of range"}},
		{"openrouter dialect mismatch", swap(t, "    target: custom\n", "    target: openrouter\n"),
			[]string{"connections.side: target openrouter must use dialect openrouter"}},
		{"unknown dialect", swap(t, "    dialect: openai_compatible\n", "    dialect: anthropic\n"),
			[]string{"connections.side.dialect: must be openrouter or openai_compatible"}},
		{"unknown target", swap(t, "    target: custom\n", "    target: bedrock\n"), []string{"connections.side.target: must be one of openrouter, groq"}},
		{"unknown capability", swap(t, "    capabilities: [rerank.text, vision]\n", "    capabilities: [rerank.text, vision, audio]\n"),
			[]string{"connections.side.capabilities: every entry must be one of"}},
		{"profile id missing", swap(t, "    id: side-compare-v1\n", ""), []string{"profiles.compare.id: is required"}},
		{"rerank id missing", swap(t, "    id: side-rerank-v1\n", ""), []string{"profiles.rerank.id: is required"}},
		{"profile id invalid", swap(t, "    id: side-compare-v1\n", "    id: Side_Compare\n"), []string{"profiles.compare.id: must match"}},
		{"duplicate profile id", swap(t, "    id: side-compare-v1\n", "    id: side-rerank-v1\n"),
			[]string{"profiles.compare.id: \"side-rerank-v1\" is already used by profiles.rerank"}},
		{"profile connection missing", swap(t, "    connection: side\n    model: example/vlm\n", "    model: example/vlm\n"),
			[]string{"profiles.compare.connection: is required"}},
		{"profile connection unknown", swap(t, "    connection: side\n    model: example/vlm\n", "    connection: nowhere\n    model: example/vlm\n"),
			[]string{"profiles.compare.connection: connection \"nowhere\" is not declared under connections"}},
		{"vision capability not declared", swap(t, "    capabilities: [rerank.text, vision]\n", "    capabilities: [rerank.text]\n"),
			[]string{"profiles.compare.connection: connection \"side\" does not declare capability vision", "connections.side.capabilities"}},
		{"rerank capability not declared", swap(t, "    capabilities: [rerank.text, vision]\n", "    capabilities: [vision]\n"),
			[]string{"profiles.rerank.connection: connection \"side\" does not declare capability rerank.text"}},
		{"embedding capability not declared", swap(t, "    billing: reported\n", "    billing: reported\n    capabilities: [vision, embedding.text]\n"),
			[]string{"profiles.embedding.connection: connection \"openrouter\" does not declare capability embedding.image"}},
		{"embedding space missing", swap(t, "    space: p2-visual-gemini2-1536-v1\n", ""), []string{"profiles.embedding.space: is required"}},
		{"embedding space invalid", swap(t, "    space: p2-visual-gemini2-1536-v1\n", "    space: \"Bad Space\"\n"), []string{"profiles.embedding.space: is required"}},
		{"embedding dimensions missing", swap(t, "    dimensions: 1536\n", ""), []string{"profiles.embedding.dimensions: is required"}},
		{"reviewed space with another dimension", swap(t, "    dimensions: 1536\n", "    dimensions: 768\n"),
			[]string{"profiles.embedding.space: \"p2-visual-gemini2-1536-v1\" is the reviewed 1536-dimensional space"}},
		{"capability config invalid", swap(t, "    max_tokens: 768\n", "    max_tokens: 4096\n"), []string{"profiles.vision: max_tokens must be 16..768"}},
		{"model missing", swap(t, "    model: example/reranker\n", ""), []string{"profiles.rerank: model is required"}},
		{"routing on openai_compatible", swap(t, "    model: example/reranker\n", "    model: example/reranker\n    routing: {only: [nvidia]}\n"),
			[]string{"profiles.rerank: routing restrictions need the openrouter dialect"}},
		{"unrestricted openrouter routing", swap(t, "    routing: {only: [google-ai-studio], data_collection: deny}\n", ""),
			[]string{"profiles.embedding: routing.only must list 1..4 approved upstreams"}},
		{"estimated without prices", swap(t, "    prices: {request_usd: \"0.001\"}\n", ""),
			[]string{"profiles.rerank.prices: connection \"side\" uses billing: estimated, but this profile sets no price"}},
		{"reviewed id with another model", swap(t, "    model: qwen/qwen4-35b-a3b\n", "    model: qwen/other\n"),
			[]string{"profiles.vision.id: \"or-qwen4-vision-v1\" is a reviewed profile id", "use a new id"}},
		{"reviewed id with another routing", swap(t, "{only: [featherless], require_parameters: true", "{only: [parasail], require_parameters: true"),
			[]string{"profiles.vision.id: \"or-qwen4-vision-v1\" is a reviewed profile id"}},
		{"reviewed id for another capability", swap(t, "    id: side-compare-v1\n", "    id: or-qwen4-detect-v1\n"),
			[]string{"profiles.compare.id: \"or-qwen4-detect-v1\" is a reviewed profile id"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadString(t, tc.body)
			if err == nil {
				t.Fatal("accepted")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Fatalf("error lacks %q:\n%v", w, err)
				}
			}
		})
	}
}

func TestRegistryReportsAllProblemsTogether(t *testing.T) {
	body := swap(t, "    billing: estimated\n", "    billing: reported\n")
	body = strings.Replace(body, "    dimensions: 1536\n", "", 1)
	body = strings.Replace(body, "      cap_usd: \"5.00\"\n", "      cap_usd: \"-1\"\n", 1)
	body = strings.Replace(body, "    max_tokens: 768\n", "    max_tokens: 1\n", 1)
	_, err := loadString(t, body)
	if err == nil {
		t.Fatal("accepted")
	}
	for _, w := range []string{"budget.accounts.default: cap_usd", "connections.side.billing: reported needs",
		"profiles.embedding.dimensions: is required", "profiles.vision: max_tokens"} {
		if !strings.Contains(err.Error(), w) {
			t.Fatalf("error lacks %q:\n%v", w, err)
		}
	}
	if n := len(strings.Split(err.Error(), "\n")); n < 4 {
		t.Fatalf("want one line per problem, got %d:\n%v", n, err)
	}
}

func TestRegistryReviewedIDNeedsReviewedConnection(t *testing.T) {
	// The reviewed profiles include the connection name: the same model
	// under another connection name is another profile.
	body := strings.ReplaceAll(v2YAML, "openrouter:", "router:")
	body = strings.ReplaceAll(body, "connection: openrouter", "connection: router")
	_, err := loadString(t, body)
	if err == nil || !strings.Contains(err.Error(), "profiles.vision.id: \"or-qwen4-vision-v1\" is a reviewed profile id") ||
		!strings.Contains(err.Error(), "profiles.embedding.id") {
		t.Fatalf("err = %v", err)
	}
	// All six reviewed ids are known.
	want := []string{jobs.P2VisionProfileID, jobs.P2EmbeddingProfileID, "or-nemotron-rerank-text-v1", jobs.P2DetectProfileID,
		jobs.P2CompareProfileID, QwenZDRRerankID}
	defs := reviewedDefinitions()
	if len(defs) != len(want) {
		t.Fatalf("reviewed = %v", defs)
	}
	for _, id := range want {
		if _, ok := defs[id]; !ok {
			t.Fatalf("reviewed id %q missing", id)
		}
	}
	// The reviewed ZDR reranker is accepted with its reviewed definition.
	zdr := v2YAML[:strings.Index(v2YAML, "  rerank:")] +
		"  rerank:\n    id: or-qwen3-rerank-8b-zdr-v1\n    connection: openrouter\n    model: qwen/qwen3-reranker-8b\n" +
		"    routing: {only: [fireworks, primeintellect], data_collection: deny, zdr: true}\n    prices: {prompt_per_m: \"0.20\"}\n"
	mustLoad(t, zdr)
}

// authServer records the Authorization header of each request.
func authServer(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &seen
}

func localV2(baseURL, connA, connB string) string {
	return `version: 2
budget: {accounts: {default: {cap_usd: "1.00"}}}
connections:
  a:
    dialect: openai_compatible
    target: custom
    base_url: ` + baseURL + `
    allow_loopback_http: true
    capabilities: [vision]
    budget_account: default
    billing: free
` + connA + `  b:
    dialect: openai_compatible
    target: custom
    base_url: ` + baseURL + `
    allow_loopback_http: true
    capabilities: [vision]
    budget_account: default
    billing: free
` + connB + `profiles:
  vision: {id: local-vision-v1, connection: a, model: m}
  compare: {id: local-compare-v1, connection: b, model: m}
`
}

func TestRegistryKeyFromFileAndEnv(t *testing.T) {
	srv, seen := authServer(t)
	dir := t.TempDir()
	secretsDir := t.TempDir()
	writeFile(t, secretsDir, "a_key", fakeKey+"\n")
	path := writeFile(t, dir, "providers.yaml", localV2(srv.URL+"/v1", "    api_key_file: a_key\n", "    api_key_env: B_API_KEY\n"))
	env := map[string]string{}
	lookups := 0
	r, err := LoadRegistry(path, RegistryOptions{SecretsDir: secretsDir, LookupEnv: func(k string) (string, bool) {
		lookups++
		v, ok := env[k]
		return v, ok
	}})
	if err != nil {
		t.Fatal(err)
	}
	if lookups != 0 {
		t.Fatal("loading resolved an environment key")
	}
	// Connection a only needs its own key: b's variable is still unset.
	ca, err := r.NewClient("a")
	if err != nil {
		t.Fatal(err)
	}
	if lookups != 0 {
		t.Fatal("building a's client looked up b's key")
	}
	if _, err := ca.postJSON(context.Background(), "chat/completions", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	_, err = r.NewClient("b")
	if err == nil || !strings.Contains(err.Error(), "connections.b.api_key_env: environment variable B_API_KEY is not set") {
		t.Fatalf("err = %v", err)
	}
	for _, bad := range []string{"", fakeKey + "\nline2", "\n"} {
		env["B_API_KEY"] = bad
		_, err = r.NewClient("b")
		if err == nil || !strings.Contains(err.Error(), "environment variable B_API_KEY must hold one non-empty line") {
			t.Fatalf("value %d: accepted or wrong error", len(bad))
		}
		if strings.Contains(err.Error(), fakeKey) {
			t.Fatalf("key leaked: %v", err)
		}
	}
	env["B_API_KEY"] = "env-" + fakeKey + "\n"
	cb, err := r.NewClient("b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cb.postJSON(context.Background(), "chat/completions", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"Bearer " + fakeKey, "Bearer env-" + fakeKey}; !reflect.DeepEqual(*seen, want) {
		t.Fatalf("authorization headers = %q", *seen)
	}
	// A plan-only client never reads a key and never sends.
	env = map[string]string{}
	if err := os.Remove(filepath.Join(secretsDir, "a_key")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		pc, err := r.NewPlanOnlyClient(name)
		if err != nil {
			t.Fatalf("plan-only %s: %v", name, err)
		}
		if _, err := pc.postJSON(context.Background(), "chat/completions", map[string]any{}); err == nil {
			t.Fatal("plan-only client sent a request")
		}
	}
	if len(*seen) != 2 {
		t.Fatalf("requests = %d", len(*seen))
	}
	if _, err := r.NewClient("a"); err == nil || !strings.Contains(err.Error(), "connections.a.api_key_file: the key file cannot be used: it does not exist") {
		t.Fatalf("err = %v", err)
	}
}

func TestRegistryAuthNoneIsExplicit(t *testing.T) {
	srv, seen := authServer(t)
	// Loopback or not, a missing key is never read as "unauthenticated".
	_, err := loadString(t, localV2(srv.URL+"/v1", "", "    auth: none\n"))
	if err == nil || !strings.Contains(err.Error(), "connections.a: no key is configured") ||
		!strings.Contains(err.Error(), "auth: none explicitly") || strings.Contains(err.Error(), "connections.b") {
		t.Fatalf("err = %v", err)
	}
	r := mustLoad(t, localV2(srv.URL+"/v1", "    auth: none\n", "    auth: none\n"))
	cl, err := r.NewClient("a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.postJSON(context.Background(), "chat/completions", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*seen, []string{""}) {
		t.Fatalf("authorization headers = %q", *seen)
	}
	// Explicit auth: none is accepted for a remote https endpoint (the
	// legacy format infers and refuses this).
	remote := swap(t, "    api_key_env: SIDE_API_KEY\n", "    auth: none\n")
	r = mustLoad(t, remote)
	spec, _ := r.Connection("side")
	if spec.Auth != AuthNone {
		t.Fatalf("auth = %q", spec.Auth)
	}
	if _, err := r.NewClient("side"); err != nil {
		t.Fatal(err)
	}
	// It never relaxes transport rules.
	_, err = loadString(t, strings.Replace(remote, "https://rerank.example.internal/v1", "http://rerank.example.internal/v1", 1))
	if err == nil || !strings.Contains(err.Error(), "base_url must use https") {
		t.Fatalf("err = %v", err)
	}
	// The default auth mode is api_key and is made explicit on load.
	r = mustLoad(t, v2YAML)
	if spec, _ := r.Connection("side"); spec.Auth != AuthAPIKey {
		t.Fatalf("default auth = %q", spec.Auth)
	}
}

func TestRegistryAnchorsRelativePaths(t *testing.T) {
	body := swap(t, "    api_key_env: SIDE_API_KEY\n",
		"    api_key_file: /abs/side_key\n    tls: {ca_file: ca.pem, cert_file: tls/client.crt, key_file: /abs/client.key, server_name: rerank}\n")
	dir := t.TempDir()
	path := writeFile(t, dir, "providers.yaml", body)

	r, err := LoadRegistry(path, RegistryOptions{SecretsDir: "/run/secrets/ai", LookupEnv: noEnv})
	if err != nil {
		t.Fatal(err)
	}
	or, _ := r.Connection("openrouter")
	side, _ := r.Connection("side")
	if or.APIKeyFile != "/run/secrets/ai/openrouter_api_key" {
		t.Fatalf("key file = %q", or.APIKeyFile)
	}
	want := TLSConfig{CAFile: "/run/secrets/ai/ca.pem", CertFile: "/run/secrets/ai/tls/client.crt", KeyFile: "/abs/client.key", ServerName: "rerank"}
	if side.APIKeyFile != "/abs/side_key" || side.TLS != want {
		t.Fatalf("side = %q %+v", side.APIKeyFile, side.TLS)
	}
	// Without a secrets directory the provider file's directory anchors.
	r, err = LoadRegistry(path, RegistryOptions{LookupEnv: noEnv})
	if err != nil {
		t.Fatal(err)
	}
	or, _ = r.Connection("openrouter")
	side, _ = r.Connection("side")
	if or.APIKeyFile != filepath.Join(dir, "openrouter_api_key") || side.TLS.CAFile != filepath.Join(dir, "ca.pem") ||
		side.APIKeyFile != "/abs/side_key" {
		t.Fatalf("anchored to %q, %q", or.APIKeyFile, side.TLS.CAFile)
	}
	// The anchored key is the one that is read.
	writeFile(t, dir, "openrouter_api_key", fakeKey+"\n")
	if _, err := r.NewClient("openrouter"); err != nil {
		t.Fatal(err)
	}
	// Plan-only clients read no TLS file (none of them exists); a sending
	// client needs them.
	if _, err := r.NewPlanOnlyClient("side"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.NewClient("side"); err == nil {
		t.Fatal("client built without its key and TLS files")
	}
}

func TestRegistrySecretsNeverLeak(t *testing.T) {
	check := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		if strings.Contains(err.Error(), fakeKey) || strings.Contains(err.Error(), "FAKEKEY") {
			t.Fatalf("%s: key leaked: %v", name, err)
		}
	}
	// A key pasted into the wrong field.
	for name, body := range map[string]string{
		"auth":           swap(t, "    auth: api_key\n", "    auth: "+fakeKey+"\n"),
		"api_key_env":    swap(t, "SIDE_API_KEY", fakeKey),
		"dialect":        swap(t, "    dialect: openai_compatible\n", "    dialect: "+fakeKey+"\n"),
		"target":         swap(t, "    target: custom\n", "    target: "+fakeKey+"\n"),
		"capability":     swap(t, "    capabilities: [rerank.text, vision]\n", "    capabilities: [rerank.text, vision, "+fakeKey+"]\n"),
		"billing":        swap(t, "    billing: estimated\n", "    billing: "+fakeKey+"\n"),
		"budget_account": swap(t, "    budget_account: default\n    billing: estimated\n", "    budget_account: "+fakeKey+"\n    billing: estimated\n"),
		"type error":     swap(t, "      cap_usd: \"5.00\"\n", "      cap_usd: \"5.00\"\n      max_attempts: "+fakeKey+"\n"),
		"mapping":        swap(t, "    api_key_env: SIDE_API_KEY\n", "    api_key_env: [SIDE_API_KEY, "+fakeKey+"]\n"),
		"connection":     swap(t, "    connection: side\n    model: example/vlm\n", "    connection: "+fakeKey+"\n    model: example/vlm\n"),
	} {
		_, err := loadString(t, body)
		check(name, err)
	}
	// A key file that is malformed, or a key used as the file name.
	dir := t.TempDir()
	path := writeFile(t, dir, "providers.yaml", v2YAML)
	writeFile(t, dir, "openrouter_api_key", fakeKey+"\nsecond-line-"+fakeKey+"\n")
	r, err := LoadRegistry(path, RegistryOptions{LookupEnv: func(string) (string, bool) { return fakeKey + "\nmore", true }})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.NewClient("openrouter")
	check("two-line key file", err)
	if !strings.Contains(err.Error(), "connections.openrouter.api_key_file: the key file must hold one non-empty line") {
		t.Fatalf("err = %v", err)
	}
	_, err = r.NewClient("side")
	check("two-line env key", err)

	r = mustLoad(t, swap(t, "    api_key_file: openrouter_api_key\n", "    api_key_file: "+fakeKey+"\n"))
	_, err = r.NewClient("openrouter")
	check("key as file name", err)

	// A loaded key is not printable through the client.
	writeFile(t, dir, "openrouter_api_key", fakeKey+"\n")
	r, err = LoadRegistry(path, RegistryOptions{LookupEnv: noEnv})
	if err != nil {
		t.Fatal(err)
	}
	cl, err := r.NewClient("openrouter")
	if err != nil {
		t.Fatal(err)
	}
	if s := strings.Join([]string{cl.key.String(), cl.Connection().BaseURL}, " "); strings.Contains(s, fakeKey) {
		t.Fatal("key printable")
	}
}

func TestRegistryValidateOnConstructedRegistry(t *testing.T) {
	r := mustLoad(t, v2YAML)
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	spec := r.Connections["side"]
	spec.Billing = BillingReported
	r.Connections["side"] = spec
	if err := r.Validate(); err == nil || !strings.Contains(err.Error(), "connections.side.billing") {
		t.Fatalf("err = %v", err)
	}
	if _, err := r.NewClient("side"); err == nil || !strings.Contains(err.Error(), "connections.side.billing") {
		t.Fatalf("client built on an invalid connection: %v", err)
	}
	if err := (&Registry{Version: 3}).Validate(); err == nil || !strings.Contains(err.Error(), "version: must be 2") {
		t.Fatalf("err = %v", err)
	}
}
