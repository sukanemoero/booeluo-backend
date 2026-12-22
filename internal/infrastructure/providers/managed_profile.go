package providers

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

// ManagedCapabilities maps a binding declaration to request shapes. This
// declares what a static adapter can plan, not what a remote model proves.
func ManagedCapabilities(binding string) []Capability {
	switch binding {
	case "vision", "content_rating", "regions", "compare":
		return []Capability{CapVision}
	case "embedding", "region_embedding":
		return []Capability{CapEmbeddingText, CapEmbeddingImage}
	case "semantic", "affective", "subject":
		return []Capability{CapEmbeddingText}
	case "enriched":
		return []Capability{CapEmbeddingText, CapEmbeddingImage, CapEmbeddingMixed}
	case "rerank":
		return []Capability{CapRerankText}
	}
	return nil
}

// ManagedProfileRegistry projects an exact managed profile onto the same
// typed adapter configuration used by the YAML execution path. It never
// reads a secret or starts a connection.
func ManagedProfileRegistry(conn ManagedConnection, policy aiendpoint.Policy, profileID string, model airegistry.ModelDraft, p airegistry.ProfileDraft) (*Registry, error) {
	if (airegistry.Definition{Profile: &p}).Validate(airegistry.Profiles) != nil ||
		(airegistry.Definition{Model: &model}).Validate(airegistry.Models) != nil ||
		(airegistry.Definition{Profile: &p}).CheckDependency(airegistry.Profiles, airegistry.Definition{Model: &model}) != nil ||
		model.Connection != conn.Ref || !jobs.ValidProfileID(profileID) {
		return nil, airegistry.ErrInvalidDraft
	}
	conn.Capabilities = ManagedCapabilities(p.Binding)
	c, endpoint, err := conn.connection(policy)
	if err != nil {
		return nil, err
	}
	var options airegistry.AdapterOptions
	if p.Adapter != nil { options = *p.Adapter }
	var route Routing
	if conn.Definition.Dialect == "openrouter" {
		if !endpoint.AllowsUpstreams(p.RoutingOnly) {
			return nil, aiendpoint.ErrNotAllowed
		}
		required := true
		route = Routing{Only: append([]string(nil), p.RoutingOnly...), RequireParameters: &required, DataCollection: "deny"}
		if options.ZDR { yes := true; route.ZDR = &yes }
	} else if len(p.RoutingOnly) != 0 || options.ZDR {
		return nil, airegistry.ErrIncompatible
	}
	var prices Prices
	if p.Prices != nil {
		prices = Prices{PromptPerM: p.Prices.PromptPerM, CompletionPerM: p.Prices.CompletionPerM, ImagePerM: p.Prices.ImagePerM, RequestUSD: p.Prices.RequestUSD, Snapshot: p.Prices.Snapshot}
		if err := prices.validate(); err != nil {
			return nil, airegistry.ErrInvalidDraft
		}
	}
	var temperature float64
	if p.Temperature != nil {
		temperature = *p.Temperature
	}
	chat := ChatJSONConfig{Model: model.Name, Routing: route, MaxTokens: p.MaxOutputTokens, Temperature: temperature, Prices: prices,
		ReasoningEffort: options.ReasoningEffort, MaxLongSide: options.MaxLongSide, MaxImageBytes: options.MaxImageBytes}
	emb := EmbeddingConfig{Model: model.Name, Routing: route, Dimensions: p.Dimensions, Prices: prices,
		InputType: options.InputType, MaxLongSide: options.MaxLongSide, MaxImageBytes: options.MaxImageBytes}
	name := conn.Ref.ID
	spec := ConnectionSpec{Connection: c, Auth: AuthMode(conn.Definition.Auth), Billing: Billing(conn.Definition.Billing), BudgetAccount: conn.Definition.BudgetAccount}
	r := &Registry{Version: RegistryVersion, Connections: map[string]ConnectionSpec{name: spec}}
	switch p.Binding {
	case "vision":
		r.Profiles.Vision = &VisionProfile{ID: profileID, Connection: name, VisionConfig: VisionConfig{AnalysisVersion: VisionAnalysisV3, Model: model.Name, Routing: route, MaxTokens: p.MaxOutputTokens, Temperature: temperature, Prices: prices,
			ReasoningEffort: options.ReasoningEffort, MaxLongSide: options.MaxLongSide, MaxImageBytes: options.MaxImageBytes,
			ValidationPolicy: options.VisionValidationPolicy, OutputPolicy: options.VisionOutputPolicy, ContentRating: options.VisionContentRating,
			CompletionCap: options.VisionCompletionCap, ProviderMaxTokens: options.VisionProviderMaxTokens, ProviderContextTokens: options.VisionProviderContextTokens}}
	case "content_rating":
		r.Profiles.ContentRating = &ContentRatingProfile{ID: profileID, Connection: name, DetailContract: options.RatingDetailContract, ChatJSONConfig: chat}
	case "regions":
		maxRegions := options.MaxRegions
		if maxRegions == 0 { maxRegions = jobs.P2V3MaxRegions }
		r.Profiles.Regions = &RegionsProfile{Connection: name, VLMDetectorConfig: VLMDetectorConfig{ChatJSONConfig: chat, ID: profileID, MaxRegions: maxRegions}}
	case "compare":
		r.Profiles.Compare = &CompareProfile{ID: profileID, Connection: name, CompareConfig: CompareConfig{ChatJSONConfig: chat}}
	case "embedding":
		r.Profiles.Embedding = &EmbeddingProfile{ID: profileID, Connection: name, Space: p.Space, EmbeddingConfig: emb}
	case "semantic", "affective", "subject", "region_embedding", "enriched":
		builder := p.Binding
		if builder == "region_embedding" {
			builder = "region"
		}
		r.Representations = []RepresentationProfile{{Name: builder, Connection: name, Config: emb}}
	case "rerank":
		r.Profiles.Rerank = &RerankProfile{Connection: name, RerankConfig: RerankConfig{ID: profileID, Model: model.Name, Routing: route, Prices: prices}}
	default:
		return nil, airegistry.ErrIncompatible
	}
	return r, nil
}

// ValidateManagedProfile constructs the actual adapter on a non-sending
// client using the same projection later used by managed execution.
func ValidateManagedProfile(conn ManagedConnection, policy aiendpoint.Policy, profileID string, model airegistry.ModelDraft, p airegistry.ProfileDraft) error {
	r, err := ManagedProfileRegistry(conn, policy, profileID, model, p)
	if err != nil {
		return err
	}
	conn.Capabilities = ManagedCapabilities(p.Binding)
	cl, err := NewManagedPlanClient(conn, policy)
	if err != nil {
		return err
	}
	switch p.Binding {
	case "vision":
		_, err = NewVision(cl, r.Profiles.Vision.VisionConfig)
	case "content_rating":
		_, err = NewContentRatingWithContract(cl, r.Profiles.ContentRating.ChatJSONConfig, r.Profiles.ContentRating.DetailContract)
	case "regions":
		_, err = NewVLMDetector(cl, r.Profiles.Regions.VLMDetectorConfig)
	case "compare":
		_, err = NewCompare(cl, r.Profiles.Compare.CompareConfig)
	case "embedding":
		_, err = NewEmbeddings(cl, r.Profiles.Embedding.EmbeddingConfig)
	case "semantic", "affective", "subject", "region_embedding", "enriched":
		_, err = NewEmbeddings(cl, r.Representations[0].Config)
	case "rerank":
		_, err = NewRerank(cl, r.Profiles.Rerank.RerankConfig)
	}
	if err != nil {
		return airegistry.ErrIncompatible
	}
	return nil
}
