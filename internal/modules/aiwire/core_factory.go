package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

// ResolvedBinding holds the exact pinned Connection revision, Model revision,
// effective parameters, dialect, and provider Client derived strictly from an
// authorized Core ExecutionSnapshot (no legacy/YAML fallback).
type ResolvedBinding struct {
	Role                string
	ConnectionRevision  federation.RegistryRevision
	ModelRevision       federation.RegistryRevision
	Endpoint            string
	Dialect             providers.Dialect
	ModelCode           string
	MaxOutputTokens     int
	ModelMaxOutputTokens int
	ModelContextWindow  int
	Temperature         float64
	TopP                *float64
	ContentRatingContract string
	EmbeddingDimensions int
	ConditionalPreprocessing bool
	Capabilities        []string
	EffectiveParameters map[string]any
	CredentialRef       string
	CredentialVersion   int
	HasAPIKey           bool
	Client              *providers.Client
	Profile             jobs.Profile
	Guard               providerstep.Guard
	Routing             providers.Routing
	Prices              providers.Prices
}

// ResolveSnapshotBinding resolves the exact binding for role from snap,
// builds a gated *providers.Client backed by httpClient (which already carries
// DispatchGate + SSRF pinning + auto-TLS), and computes effective parameters
// with strict precedence:
//
//	model default_params -> model max_output_tokens -> profile overrides -> binding overrides
func ResolveSnapshotBinding(
	snap federation.StoredSnapshot,
	role string,
	creds map[string]federation.SecretMaterial,
	httpClient *http.Client,
	log *slog.Logger,
) (*ResolvedBinding, error) {
	return resolveSnapshotBinding(snap, role, creds, httpClient, log, false)
}

func resolveSnapshotBinding(snap federation.StoredSnapshot, role string, creds map[string]federation.SecretMaterial,
	httpClient *http.Client, log *slog.Logger, planOnly bool) (*ResolvedBinding, error) {
	return resolveRegistryBinding(federation.RuntimeContext{ResourceID:snap.CoreResourceID,RevisionID:snap.CoreRevisionID,Revisions:snap.Snapshot.Revisions,EffectiveBindings:snap.Snapshot.EffectiveBindings},role,creds,httpClient,log,planOnly)
}

// Shared pure configuration projection. A RuntimeContext is NOT a receipt;
// callers outside verified execution can only use planOnly with nil transport.
func resolveRegistryBinding(graph federation.RuntimeContext, role string, creds map[string]federation.SecretMaterial,
	httpClient *http.Client, log *slog.Logger, planOnly bool) (*ResolvedBinding,error) {
	if role == "" {
		return nil, errors.New("aiwire: binding role is required")
	}
	if !planOnly && httpClient == nil {
		return nil, errors.New("aiwire: gated http client is required")
	}
	byID := make(map[int64]federation.RegistryRevision, len(graph.Revisions))
	for _, rev := range graph.Revisions {
		byID[rev.ID] = rev
	}
	var matched *federation.EffectiveBinding
	for i := range graph.EffectiveBindings {
		if graph.EffectiveBindings[i].Role == role {
			matched = &graph.EffectiveBindings[i]
			break
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("aiwire: snapshot has no binding for role %q", role)
	}
	modelRev, ok := byID[matched.ModelRevisionID]
	if !ok || modelRev.Kind != "model" {
		return nil, fmt.Errorf("aiwire: snapshot missing model revision %d for role %q", matched.ModelRevisionID, role)
	}
	if modelRev.DependencyID == nil {
		return nil, fmt.Errorf("aiwire: model revision %d lacks connection dependency", modelRev.ID)
	}
	connRev, ok := byID[*modelRev.DependencyID]
	if !ok || connRev.Kind != "connection" {
		return nil, fmt.Errorf("aiwire: snapshot missing connection revision %d for model %d", *modelRev.DependencyID, modelRev.ID)
	}

	var connSettings map[string]any
	if err := json.Unmarshal(connRev.Settings, &connSettings); err != nil {
		return nil, fmt.Errorf("aiwire: invalid connection settings JSON: %w", err)
	}
	var modelSettings map[string]any
	if err := json.Unmarshal(modelRev.Settings, &modelSettings); err != nil {
		return nil, fmt.Errorf("aiwire: invalid model settings JSON: %w", err)
	}

	endpoint, _ := connSettings["endpoint"].(string)
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("aiwire: connection endpoint is empty")
	}
	modelCode, _ := modelSettings["model_code"].(string)
	modelCode = strings.TrimSpace(modelCode)
	if modelCode == "" {
		return nil, errors.New("aiwire: model_code is empty")
	}

	dialect, err := coreDialect(connSettings)
	if err != nil {
		return nil, err
	}
	authMode := "bearer"
	if connSettings["protocol"] == "http-json" {
		authMode = "none"
	}
	if a, exists := connSettings["auth"]; exists {
		s, ok := a.(string)
		if !ok {
			return nil, errors.New("aiwire: invalid auth setting")
		}
		authMode = s
	}
	authHeaderName, _ := connSettings["auth_header_name"].(string)
	switch authMode {
	case "bearer":
		if authHeaderName != "" {
			return nil, errors.New("aiwire: auth_header_name is forbidden for bearer auth")
		}
	case "api_key_header":
		if connSettings["protocol"] == "http-json" || dialect == providers.DialectOllamaNative {
			return nil, errors.New("aiwire: api_key_header is not supported on this transport/dialect")
		}
		if err := federation.ValidateAuthHeaderName(authHeaderName); err != nil {
			return nil, err
		}
	case "none":
		if connSettings["protocol"] != "http-json" {
			return nil, errors.New("aiwire: auth=none is only permitted for loopback http-json")
		}
	default:
		return nil, errors.New("aiwire: selected authentication has no snapshot adapter")
	}
	if connSettings["enabled"] == false {
		return nil, errors.New("aiwire: connection is disabled")
	}
	routing, err := resolveCoreRouting(connSettings, modelSettings, matched.EffectiveRouting, dialect)
	if err != nil {
		return nil, err
	}
	credRef, _ := connSettings["credential_ref"].(string)
	credVer := connRev.CredentialVersion
	if v, ok := connSettings["credential_version"].(float64); ok && v > 0 {
		credVer = int(v)
	}
	var key secrets.Secret
	if credRef != "" && !planOnly {
		mat, ok := creds[credRef]
		if !ok {
			return nil, fmt.Errorf("aiwire: missing resolved credential for %q", credRef)
		}
		if credVer > 0 && mat.Version != credVer {
			return nil, errors.New("aiwire: resolved credential version differs from snapshot pin")
		}
		key = mat.Value
	}

	// Parameter precedence: model max_output_tokens ceiling -> model default_params -> profile/binding effective_parameters
	effParams := make(map[string]any)
	if mot, ok := modelSettings["max_output_tokens"].(float64); ok && mot > 0 {
		effParams["max_output_tokens"] = int(mot)
	}
	if dp, ok := modelSettings["default_params"].(map[string]any); ok {
		for k, v := range dp {
			effParams[k] = v
		}
	}
	ep := matched.EffectiveParameters
	if ep.Temperature != nil {
		effParams["temperature"] = *ep.Temperature
	}
	if ep.TopP != nil {
		effParams["top_p"] = *ep.TopP
	}
	if ep.MaxOutputTokens != nil && *ep.MaxOutputTokens > 0 {
		effParams["max_output_tokens"] = *ep.MaxOutputTokens
	}
	maxTokens := providers.MaxVisionTokens
	switch role {
	case "content_rating", "regions":
		maxTokens = 512
	case "compare":
		maxTokens = providers.MaxCompareTokens
	}
	switch v := effParams["max_output_tokens"].(type) {
	case int:
		if v > 0 {
			maxTokens = v
		}
	case float64:
		if v > 0 {
			maxTokens = int(v)
		}
	}

	modelLimit, _ := modelSettings["max_output_tokens"].(float64)
	contextWindow, _ := modelSettings["context_window"].(float64)
	if modelLimit > 0 && maxTokens > int(modelLimit) {
		return nil, errors.New("aiwire: effective output tokens exceed model limit")
	}
	if contextWindow > 0 && maxTokens > int(contextWindow) &&
		role != "embedding" && role != "query_embedding" && role != "rerank" &&
		role != jobs.BindingSemantic && role != jobs.BindingAffective &&
		role != jobs.BindingSubject && role != jobs.BindingRegionEmbedding && role != jobs.BindingEnriched {
		return nil, errors.New("aiwire: effective output tokens exceed context window")
	}
	temperature, _ := effParams["temperature"].(float64)
	var topP *float64
	if value, ok := effParams["top_p"].(float64); ok {
		topP = &value
	}
	caps := coreRequestCapabilities(connSettings, modelSettings)
	if dialect==providers.DialectOllamaNative{
		caps=slices.DeleteFunc(caps,func(c providers.Capability)bool{return c!=providers.CapVision&&c!=providers.CapEmbeddingText})
	}
	connName := fmt.Sprintf("core-conn-%d", connRev.ResourceID)
	target, _ := connSettings["provider"].(string)
	if target == "" || target == "openai_compatible" {
		target = "custom"
	}
	conn := providers.Connection{
		Name:              connName,
		Target:            target,
		Dialect:           dialect,
		BaseURL:           endpoint,
		AuthMode:          authMode,
		AuthHeaderName:    authHeaderName,
		Capabilities:      caps,
		AllowLoopbackHTTP: connSettings["protocol"] == "http-json" && credRef == "" && key.Empty(),
	}
	if rawLimit, exists := connSettings["max_request_bytes"]; exists {
		limit, ok := rawLimit.(float64)
		if !ok || limit < 1024 || limit > 16777216 {
			return nil, errors.New("aiwire: max_request_bytes out of bounds")
		}
		conn.MaxRequestBytes = int64(limit)
	}
	var cl *providers.Client
	if planOnly {
		cl, err = providers.NewCorePlanClient(conn)
	} else {
		cl, err = providers.NewGatedCoreClient(conn, key, httpClient)
	}
	if err != nil {
		return nil, err
	}

	var prices providers.Prices
	if pm, ok := modelSettings["pricing"].(map[string]any); ok {
		if in, ok := pm["input_per_1m_usd"].(float64); ok && in >= 0 {
			prices.PromptPerM = strconv.FormatFloat(in, 'f', -1, 64)
		}
		if out, ok := pm["output_per_1m_usd"].(float64); ok && out >= 0 {
			prices.CompletionPerM = strconv.FormatFloat(out, 'f', -1, 64)
		}
		if image, ok := pm["image_per_1m_usd"].(float64); ok && image >= 0 {
			prices.ImagePerM = strconv.FormatFloat(image, 'f', -1, 64)
		}
		if reqUSD, ok := pm["request_usd"].(float64); ok && reqUSD >= 0 {
			prices.RequestUSD = strconv.FormatFloat(reqUSD, 'f', -1, 64)
		}
		if prov, ok := pm["provenance"].(string); ok {
			prices.Snapshot = prov
		}
	}

	var modelCaps []string
	if rawCaps, ok := modelSettings["capabilities"].([]any); ok {
		for _, rc := range rawCaps {
			if s, ok := rc.(string); ok {
				modelCaps = append(modelCaps, s)
			}
		}
	}
	embeddingDims := 0
	if ed, ok := modelSettings["embedding_dimensions"].(float64); ok && ed > 0 {
		embeddingDims = int(ed)
	}

	contract, _ := modelSettings["content_rating_contract"].(string)
	preprocessing, _ := modelSettings["preprocessing_version"].(string)
	if preprocessing != "" && preprocessing != "remote-whole-1536" && preprocessing != "conditional-v2" {
		return nil, errors.New("aiwire: unsupported preprocessing_version")
	}
	_ = log
	resolved := &ResolvedBinding{
		Role:                role,
		ConnectionRevision:  connRev,
		ModelRevision:       modelRev,
		Endpoint:            endpoint,
		Dialect:             dialect,
		ModelCode:           modelCode,
		MaxOutputTokens:     maxTokens,
		ModelMaxOutputTokens: int(modelLimit),
		ModelContextWindow: int(contextWindow),
		Temperature: temperature,
		TopP: topP,
		ContentRatingContract: contract,
		EmbeddingDimensions: embeddingDims,
		ConditionalPreprocessing: preprocessing == "conditional-v2",
		Capabilities:        modelCaps,
		EffectiveParameters: effParams,
		CredentialRef:       credRef,
		CredentialVersion:   credVer,
		HasAPIKey:           !key.Empty(),
		Client:              cl,
		Guard: providerstep.Guard{
			Connection: connName,
			Dialect:    string(dialect),
			Billing:    budget.BillingEstimated,
		},
		Routing: routing,
		Prices: prices,
	}
	if err := materializeCoreProfile(graph.ResourceID, graph.RevisionID, resolved, modelSettings, target); err != nil {
		return nil, err
	}
	return resolved, nil
}

// BuildCoreVisionAdapter constructs a production providers.Vision adapter from
// a ResolvedBinding backed by an authorized Core snapshot and gated transport.
func BuildCoreVisionAdapter(b *ResolvedBinding) (*providers.Vision, providers.VisionConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.VisionConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := providers.VisionConfig{
		Model: b.ModelCode,
		MaxTokens: b.MaxOutputTokens,
		ProviderMaxTokens: b.ModelMaxOutputTokens,
		ProviderContextTokens: b.ModelContextWindow,
		Temperature: b.Temperature,
		TopP: b.TopP,
		Routing: b.Routing,
		Prices: b.Prices,
	}
	adapter, err := providers.NewVision(b.Client, cfg)
	if err != nil {
		return nil, providers.VisionConfig{}, err
	}
	return adapter, cfg, nil
}

// BuildCoreContentRatingAdapter constructs a production providers.ContentRating
// adapter from a ResolvedBinding backed by an authorized Core snapshot.
func BuildCoreContentRatingAdapter(b *ResolvedBinding) (*providers.ContentRating, providers.ChatJSONConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.ChatJSONConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := coreChatConfig(b)
	adapter, err := providers.NewContentRatingWithContract(b.Client, cfg, b.ContentRatingContract)
	if err != nil {
		return nil, providers.ChatJSONConfig{}, err
	}
	return adapter, cfg, nil
}

// BuildCoreRegionsAdapter constructs a production providers.VLMDetector
// adapter from a ResolvedBinding backed by an authorized Core snapshot.
func BuildCoreRegionsAdapter(b *ResolvedBinding) (*providers.VLMDetector, providers.VLMDetectorConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.VLMDetectorConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := providers.VLMDetectorConfig{
		ChatJSONConfig: coreChatConfig(b),
		ID: b.Profile.ID,
		MaxRegions: 8,
	}
	adapter, err := providers.NewVLMDetector(b.Client, cfg)
	if err != nil {
		return nil, providers.VLMDetectorConfig{}, err
	}
	return adapter, cfg, nil
}

// BuildCoreCompareAdapter constructs a production providers.Compare adapter
// from a ResolvedBinding backed by an authorized Core snapshot.
func BuildCoreCompareAdapter(b *ResolvedBinding) (*providers.Compare, providers.CompareConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.CompareConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := providers.CompareConfig{ChatJSONConfig: coreChatConfig(b)}
	adapter, err := providers.NewCompare(b.Client, cfg)
	if err != nil {
		return nil, providers.CompareConfig{}, err
	}
	return adapter, cfg, nil
}

// BuildCoreEmbeddingAdapter constructs a production providers.Embeddings
// adapter from a ResolvedBinding backed by an authorized Core snapshot.
func BuildCoreEmbeddingAdapter(b *ResolvedBinding, dims int) (*providers.Embeddings, providers.EmbeddingConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.EmbeddingConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := providers.EmbeddingConfig{
		Model:      b.ModelCode,
		Dimensions: dims,
		Routing:    b.Routing,
		Prices:     b.Prices,
	}
	adapter, err := providers.NewEmbeddings(b.Client, cfg)
	if err != nil {
		return nil, providers.EmbeddingConfig{}, err
	}
	return adapter, cfg, nil
}

func coreChatConfig(b *ResolvedBinding) providers.ChatJSONConfig {
	return providers.ChatJSONConfig{
		Model: b.ModelCode,
		MaxTokens: b.MaxOutputTokens,
		Temperature: b.Temperature,
		TopP: b.TopP,
		Routing: b.Routing,
		Prices: b.Prices,
	}
}

// BuildCoreRerankAdapter builds the text-only adapter from a pinned binding.
// Search admission still needs to acquire and persist the corresponding snapshot.
func BuildCoreRerankAdapter(b *ResolvedBinding) (*providers.Rerank, providers.RerankConfig, error) {
	if b == nil || b.Client == nil {
		return nil, providers.RerankConfig{}, errors.New("aiwire: resolved binding is required")
	}
	cfg := providers.RerankConfig{ID: b.Profile.ID, Model: b.ModelCode, Routing: b.Routing, Prices: b.Prices}
	adapter, err := providers.NewRerank(b.Client, cfg)
	if err != nil {
		return nil, providers.RerankConfig{}, err
	}
	return adapter, cfg, nil
}

func _(_ context.Context) {}

// The connection provider and dialect must agree. Ollama native supports
// structured generation and text embeddings, never an assumed rerank/image
// embedding protocol. OpenAI compatibility remains a distinct dialect.
func coreDialect(settings map[string]any)(providers.Dialect,error){
    if settings["dialect"]=="ollama_native" {
        if settings["provider"]!="ollama"{return "",errors.New("aiwire: ollama_native requires provider ollama")}
        return providers.DialectOllamaNative,nil
    }
    if d,exists:=settings["dialect"];exists&&d!="openai_v1"{return "",errors.New("aiwire: selected API dialect has no snapshot adapter")}
    if settings["provider"]=="openrouter"{return providers.DialectOpenRouter,nil}
    return providers.DialectOpenAICompatible,nil
}
