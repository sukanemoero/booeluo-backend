package aiwire

import (
	"errors"
	"fmt"
	"encoding/hex"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
)

// CoreMaterialization is a credential-free, immutable worker configuration.
// It is NOT an admission receipt, budget reservation, or permission to send.
type CoreMaterialization = federation.MaterializedBinding

// materializeCoreProfile uses the actual adapter's result-affecting parameters
// rather than the raw editor values. The template ID avoids a circular hash;
// roles and exact pins distinguish different uses of the same model.
func materializeCoreProfile(rootResourceID,rootRevisionID int64, b *ResolvedBinding, model map[string]any, target string) error {
	preprocessing := "remote-whole-1536"
	if b.ConditionalPreprocessing {
		preprocessing = content.WholeConditionalProfile
	}
	p := jobs.Profile{
		ID: "core-template", Provider: target, Model: b.ModelCode,
		ModelRevision: strconv.FormatInt(b.ModelRevision.ID, 10),
		Connection: b.Client.Connection().Name,
		PreprocessingFingerprint: preprocessing,
	}
	b.Profile = p // used by region/rerank constructors; IDs do not affect Params().
	var params map[string]any
	switch b.Role {
	case jobs.BindingVision:
		ad, _, err := BuildCoreVisionAdapter(b)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityVision, ad.PromptID(), ad.Params()
	case jobs.BindingContentRating:
		ad, _, err := BuildCoreContentRatingAdapter(b)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityVision, ad.ContractVersion(), ad.Params()
	case jobs.BindingRegions:
		ad, _, err := BuildCoreRegionsAdapter(b)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityDetection, providers.RegionDetectPromptID, ad.Params()
	case jobs.BindingCompare:
		ad, _, err := BuildCoreCompareAdapter(b)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityComparison, providers.ComparePromptID, ad.Params()
	case "rerank":
		ad, _, err := BuildCoreRerankAdapter(b)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityRerank, "rerank-text.v1", ad.Params()
		p.PreprocessingFingerprint = "text-only"
	case jobs.BindingEmbedding, "query_embedding", jobs.BindingSemantic, jobs.BindingAffective, jobs.BindingSubject, jobs.BindingRegionEmbedding, jobs.BindingEnriched:
		ad, _, err := BuildCoreEmbeddingAdapter(b, b.EmbeddingDimensions)
		if err != nil { return err }
		p.Capability, p.ContractVersion, params = jobs.CapabilityEmbedding, embeddingContract(b.Dialect), ad.Params()
		p.Dimension = b.EmbeddingDimensions
		conn := b.Client.Connection()
		if !conn.Supports(providers.CapEmbeddingText) && !(b.Role == "query_embedding" && conn.Supports(providers.CapEmbeddingImage)) {
			return errors.New("aiwire: embedding role requires text query capability")
		}
		switch b.Role {
		case jobs.BindingEmbedding:
			if !conn.Supports(providers.CapEmbeddingImage) {
				// A text-only model may still be used for a text-only adapter
				// resolution, but cannot be admitted as a visual-search binding.
				p.PreprocessingFingerprint = "text-only"
				params["modality"] = "text"
			} else {
				params["modality"] = "image"
			}
		case "query_embedding":
			p.PreprocessingFingerprint = "query-embedding.v1"
			params["modality"] = "text"
			if conn.Supports(providers.CapEmbeddingImage) {
				if conn.Supports(providers.CapEmbeddingText) {
					params["modality"] = "text-or-image"
				} else {
					params["modality"] = "image"
				}
			}
		default:
			name := b.Role
			if b.Role == jobs.BindingRegionEmbedding { name = "region" }
			version, err := embedding.RepresentationVersion(name)
			if err != nil { return err }
			p.PreprocessingFingerprint = version
			params["representation"] = version
			params["modality"] = "text"
			if name == "region" {
				if !conn.Supports(providers.CapEmbeddingImage) { return errors.New("aiwire: region embedding requires image capability") }
				params["modality"] = "image"
				if b.ConditionalPreprocessing { p.PreprocessingFingerprint += "+" + content.RegionConditionalProfile }
			}
			if name == "enriched" {
				if !conn.Supports(providers.CapEmbeddingMixed) { return errors.New("aiwire: enriched embedding requires mixed capability") }
				params["modality"] = "mixed"
				if b.ConditionalPreprocessing { p.PreprocessingFingerprint += "+" + content.WholeConditionalProfile }
			}
		}
	default:
		return fmt.Errorf("aiwire: no execution adapter for role %q", b.Role)
	}
	// Include complete routing, not just the adapter's legacy routing_only field.
	routing, err := representationRoutingParams(b.Routing)
	if err != nil { return err }
	params["routing_policy"] = routing
	if b.Dialect==providers.DialectOllamaNative{params["native_wire_contract"]="ollama-native.v1"}
	params["core_binding_role"] = b.Role
	params["core_root_resource_id"] = rootResourceID
	params["core_root_revision_id"] = rootRevisionID
	params["core_model_revision_id"] = b.ModelRevision.ID
	params["core_connection_revision_id"] = b.ConnectionRevision.ID
	// This is an immutable lineage label, not permission to reuse an existing space.
	if space, ok := model["vector_space_id"].(string); ok && space != "" && p.Capability == jobs.CapabilityEmbedding {
		params["declared_vector_space_id"] = space
	}
	canon, err := jobs.CanonicalParams(params)
	if err != nil { return err }
	p.Params = canon
	hash := p.Fingerprint()
	p.ID = "core-" + hex.EncodeToString(hash[:28])
	if err := p.Validate(); err != nil { return err }
	b.Profile = p
	return nil
}

// CompileCoreBinding checks a verified graph offline. It deliberately does not
// resolve secrets, open sockets, register database rows, or return a send-capable
// client. Runtime and admission use the same materialization path.
func CompileCoreBinding(snap federation.StoredSnapshot, role string) (CoreMaterialization, error) {
	if err := snap.Snapshot.Validate(); err != nil { return CoreMaterialization{}, err }
	_, resource, revision, err := snap.Snapshot.RootIdentity()
	if err != nil || resource != snap.CoreResourceID || revision != snap.CoreRevisionID {
		return CoreMaterialization{}, errors.New("aiwire: snapshot root does not match stored receipt")
	}
	return compileCoreGraphBinding(federation.RuntimeContext{ResourceID: resource, RevisionID: revision, Revisions: snap.Snapshot.Revisions, EffectiveBindings: snap.Snapshot.EffectiveBindings}, role)
}

// CompileCoreRuntimeBinding is credential-free and read-only. It resolves
// an existing vector space identity from a live Core-authorized graph.
// It must never be used as an execution receipt or to build a send client.
func CompileCoreRuntimeBinding(graph federation.RuntimeContext, role string) (CoreMaterialization, error) {
    if err := graph.Validate(graph.ResourceID,graph.RevisionID); err != nil { return CoreMaterialization{}, err }
    if graph.Kind != "profile" { return CoreMaterialization{}, jobs.ErrInvalidArgument }
    return compileCoreGraphBinding(graph,role)
}

func compileCoreGraphBinding(graph federation.RuntimeContext, role string) (CoreMaterialization,error) {
	count := 0
	for _, binding := range graph.EffectiveBindings {
		if binding.Role == role { count++ }
	}
	if count != 1 {
		return CoreMaterialization{}, fmt.Errorf("aiwire: role %q must have exactly one binding; fallback is not implemented", role)
	}
	b, err := resolveRegistryBinding(graph, role, nil, nil, nil, true)
	if err != nil { return CoreMaterialization{}, err }
	out := CoreMaterialization{Role: role, Profile: b.Profile}
	if b.Profile.Capability != jobs.CapabilityEmbedding { return out, nil }
	// Every distinct immutable execution identity gets its own space. Never
	// adopt a configured legacy space merely because dimensions match.
	// The vector namespace is separate from the provider-profile namespace.
	// Reuse the complete hashed ID within the existing 64-character bound.
	id := b.Profile.ID
	if role == jobs.BindingEmbedding {
		if !b.Client.Connection().Supports(providers.CapEmbeddingImage) {
			return CoreMaterialization{}, errors.New("aiwire: visual embedding requires image capability")
		}
		sp, member, err := embeddingSpace(id, b.Profile)
		if err != nil { return CoreMaterialization{}, err }
		out.Space, out.Member = &sp, &member
		return out, nil
	}
	scopes := []vectors.InputScope{vectors.ScopeText}
	if role == jobs.BindingRegionEmbedding { scopes = append(scopes, vectors.ScopeRegion) }
	if role == jobs.BindingEnriched { scopes = append(scopes, vectors.ScopeEnriched) }
	sp := vectors.Space{ID: id, Dimension: b.Profile.Dimension, Metric: vectors.Cosine, Normalization: vectors.NormNone,
		Description: "Core immutable " + role + " representation"}
	member := vectors.Member{SpaceID: id, ProfileID: b.Profile.ID, Role: vectors.RoleBoth, Scopes: scopes}
	if err := sp.Validate(); err != nil { return CoreMaterialization{}, err }
	if err := member.Validate(); err != nil { return CoreMaterialization{}, err }
	out.Space, out.Member = &sp, &member
	return out, nil
}

// CompileCoreReprocessPlan binds a reviewed stored-asset plan to the exact
// execution profiles it needs. This is pure planning; Job admission must
// persist profiles, vector memberships, snapshot and job atomically first.
// A targeted reprocess is supported here, not a second copy of the ingestion
// workflow or a promise that all worker transports are ready.
func CompileCoreReprocessPlan(snap federation.StoredSnapshot, target string) (jobs.Plan, []CoreMaterialization, error) {
	version, ok := jobs.ReprocessVersion(target)
	if !ok { return jobs.Plan{}, nil, jobs.ErrInvalidArgument }
	b := jobs.SemanticBindings{}
	var out []CoreMaterialization
	// Some reprocess plans rebuild already-selected text representations after
	// replacing a snapshot. Include declared representation roles too.
	for _, role := range []string{jobs.BindingVision, jobs.BindingContentRating, jobs.BindingEmbedding, jobs.BindingRegions,
		jobs.BindingCompare, jobs.BindingSemantic, jobs.BindingAffective, jobs.BindingSubject, jobs.BindingRegionEmbedding, jobs.BindingEnriched} {
		needed := false
		for _, required := range b.Requires(version) { if required == role { needed = true } }
		if !needed && (target == jobs.P2VisionStep || target == jobs.P2ContentRatingStep || target == jobs.P2SnapshotStep) {
			switch role {
			case jobs.BindingSemantic, jobs.BindingAffective, jobs.BindingSubject, jobs.BindingEnriched:
				for _, v := range snap.Snapshot.EffectiveBindings { if v.Role == role { needed = true } }
			}
		}
		if !needed { continue }
		m, err := CompileCoreBinding(snap, role)
		if err != nil { return jobs.Plan{}, nil, err }
		out = append(out, m)
		id := m.Profile.ID
		switch role {
		case jobs.BindingVision: b.Vision = id
		case jobs.BindingContentRating: b.ContentRating = id
		case jobs.BindingEmbedding: b.Embedding = id
		case jobs.BindingRegions: b.Detect = id
		case jobs.BindingCompare: b.Compare = id
		case jobs.BindingSemantic: b.Semantic = id
		case jobs.BindingAffective: b.Affective = id
		case jobs.BindingSubject: b.Subject = id
		case jobs.BindingRegionEmbedding: b.RegionEmbedding = id
		case jobs.BindingEnriched: b.Enriched = id
		}
	}
	// Even non-provider targets require a valid stored snapshot when using
	// this entry point; never accept caller-authored anonymous graphs.
	if err := snap.Snapshot.Validate(); err != nil { return jobs.Plan{}, nil, err }
	_, res, rev, err := snap.Snapshot.RootIdentity()
	if err != nil || res != snap.CoreResourceID || rev != snap.CoreRevisionID {
		return jobs.Plan{}, nil, errors.New("aiwire: snapshot root mismatch")
	}
	plan, err := jobs.PlanWithBindings(version, b)
	if err != nil { return jobs.Plan{}, nil, err }
	return plan, out, nil
}
