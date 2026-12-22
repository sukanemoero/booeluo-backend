package providers

import (
	"bytes"
	"errors"
	"fmt"

	"go.yaml.in/yaml/v3"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Config is the provider configuration block (proposed to the lead as the
// `ai:` section of the config root): one connection and the capability
// adapters bound to it.
type Config struct {
	Connection Connection      `yaml:"connection"`
	Vision     VisionConfig    `yaml:"vision"`
	Embedding  EmbeddingConfig `yaml:"embedding"`
	Rerank     RerankConfig    `yaml:"rerank"`
	// Regions (VLM region detector) and Compare (ACG comparison) serve
	// the p2-semantic-v3 region_detect and compare_pair steps (S4). Both
	// are optional: without a model the adapter is not built.
	Regions VLMDetectorConfig `yaml:"regions"`
	Compare CompareConfig     `yaml:"compare"`
}

// LoadConfig reads a YAML provider config (strict: unknown fields fail).
func LoadConfig(path string) (Config, error) {
	raw, err := secrets.ReadFileLimited(path, 64<<10)
	if err != nil {
		return Config{}, fmt.Errorf("provider config: %w", err)
	}
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("provider config: %w", err)
	}
	return c, nil
}

func ptr[T any](v T) *T { return &v }

// PriceSnapshot names the price source of the defaults below.
const PriceSnapshot = "openrouter-2026-12-07"

// OpenRouterDefaults is the reviewed OpenRouter configuration from the r1
// provider capabilities report: one approved upstream per model, no
// fallbacks, ZDR + data_collection deny for vision, data_collection deny
// (no ZDR, owner decision) for embeddings,
// reasoning off, 768 output tokens, 1536 requested dimensions. The rerank
// upstream (NVIDIA free) is not on the ZDR list, so only `only` and
// `allow_fallbacks=false` are sent; its documents are text only.
// QwenZDRRerankID is the reviewed alternative text reranker profile:
// qwen/qwen3-reranker-8b on zero-data-retention endpoints only (paid,
// prompt-priced). Selected by setting rerank: to QwenZDRRerank() values.
const QwenZDRRerankID = "or-qwen3-rerank-8b-zdr-v1"

// QwenZDRRerank is the reviewed configuration of QwenZDRRerankID
// (OpenRouter /rerank/models and /endpoints/zdr, 2026-12-07).
func QwenZDRRerank() RerankConfig {
	zdr := true
	return RerankConfig{ID: QwenZDRRerankID, Model: "qwen/qwen3-reranker-8b",
		Routing: Routing{Only: []string{"fireworks", "primeintellect"}, DataCollection: "deny", ZDR: &zdr},
		Prices:  Prices{PromptPerM: "0.20", Snapshot: PriceSnapshot}}
}

func OpenRouterDefaults(apiKeyFile string) Config {
	return Config{
		Connection: Connection{
			Name: "openrouter", Dialect: DialectOpenRouter, Target: "openrouter",
			BaseURL: "https://openrouter.ai/api/v1", APIKeyFile: apiKeyFile,
			Capabilities: []Capability{CapVision, CapEmbeddingText, CapEmbeddingImage, CapEmbeddingMixed, CapRerankText},
		},
		Vision: VisionConfig{
			Model:     "qwen/qwen4-35b-a3b",
			Routing:   Routing{Only: []string{"featherless"}, RequireParameters: ptr(true), DataCollection: "deny", ZDR: ptr(true)},
			MaxTokens: MaxVisionTokens, Temperature: 0.2, ReasoningEffort: "none",
			Prices: Prices{PromptPerM: "0.06", CompletionPerM: "0.36", Snapshot: PriceSnapshot},
		},
		Embedding: EmbeddingConfig{
			Model: "google/gemini-embedding-2",
			// Owner decision 2026-12-07: google-vertex does not serve this
			// model; approved fixtures may go to google-ai-studio with
			// data_collection=deny. That upstream is not ZDR, so zdr is not
			// required (requiring it would leave no endpoint).
			Routing:    Routing{Only: []string{"google-ai-studio"}, DataCollection: "deny"},
			Dimensions: 1536,
			Prices:     Prices{PromptPerM: "0.20", ImagePerM: "0.45", Snapshot: PriceSnapshot},
		},
		Rerank: RerankConfig{
			Model:   "nvidia/nemotron-3.5-rerank-8b:free",
			Routing: Routing{Only: []string{"nvidia"}},
		},
		// S4: the region detector and the ACG comparison use the vision
		// model, upstream and data policy (ZDR + data_collection deny),
		// structured output and reasoning off.
		Regions: VLMDetectorConfig{ID: jobs.P2DetectProfileID, MaxRegions: jobs.P2V3MaxRegions, ChatJSONConfig: ChatJSONConfig{
			Model:       "qwen/qwen4-35b-a3b",
			Routing:     Routing{Only: []string{"featherless"}, RequireParameters: ptr(true), DataCollection: "deny", ZDR: ptr(true)},
			Temperature: 0.2, ReasoningEffort: "none",
			Prices: Prices{PromptPerM: "0.06", CompletionPerM: "0.36", Snapshot: PriceSnapshot},
		}},
		Compare: CompareConfig{ChatJSONConfig: ChatJSONConfig{
			Model:       "qwen/qwen4-35b-a3b",
			Routing:     Routing{Only: []string{"featherless"}, RequireParameters: ptr(true), DataCollection: "deny", ZDR: ptr(true)},
			Temperature: 0.2, ReasoningEffort: "none",
			Prices: Prices{PromptPerM: "0.06", CompletionPerM: "0.36", Snapshot: PriceSnapshot},
		}},
	}
}

// Adapters is a built connection with its adapters.
type Adapters struct {
	Client    *Client
	Vision    *Vision
	Embedding *Embeddings
	Rerank    *Rerank
	Detector  *VLMDetector
	Compare   *Compare
}

// Build constructs the client (reading the key file) and the adapters
// whose model is configured.
func Build(c Config) (Adapters, error) {
	cl, err := NewClient(c.Connection)
	if err != nil {
		return Adapters{}, err
	}
	return buildAdapters(cl, c)
}

// BuildPlanOnly builds the adapters on a plan-only client (dry runs,
// -print-plan): the key file is never read and nothing can be sent.
func BuildPlanOnly(c Config) (Adapters, error) {
	cl, err := NewPlanOnlyClient(c.Connection)
	if err != nil {
		return Adapters{}, err
	}
	return buildAdapters(cl, c)
}

func buildAdapters(cl *Client, c Config) (Adapters, error) {
	var err error
	a := Adapters{Client: cl}
	var errs []error
	if c.Vision.Model != "" {
		a.Vision, err = NewVision(cl, c.Vision)
		errs = append(errs, err)
	}
	if c.Embedding.Model != "" {
		a.Embedding, err = NewEmbeddings(cl, c.Embedding)
		errs = append(errs, err)
	}
	if c.Rerank.Model != "" {
		a.Rerank, err = NewRerank(cl, c.Rerank)
		errs = append(errs, err)
	}
	if c.Regions.Model != "" {
		a.Detector, err = NewVLMDetector(cl, c.Regions)
		errs = append(errs, err)
	}
	if c.Compare.Model != "" {
		a.Compare, err = NewCompare(cl, c.Compare)
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return Adapters{}, err
	}
	return a, nil
}
