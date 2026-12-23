// Package aiwire composes the provider registry, the provider adapters,
// the budget gates and the profile identities for the roles that call
// providers (worker-vision, worker-embedding embed_image, api search ports)
// and for provisioning (migrate), so every role binds the same identities
// and every live call goes through the budget ledger.
//
// Rules enforced here:
//   - The provider file is loaded and validated by the providers package
//     (version-2 registry, or the legacy single-connection file).
//   - The budget authority is mandatory and unambiguous: a version-2 file
//     uses the native PostgreSQL ledger (one gate per budget account,
//     shared by the connections of that account); a legacy file uses the
//     legacy campaign ledger CLI. Mixing the two is refused. Open fails
//     when the ledger status cannot be read or the account is not
//     provisioned with the configured limits.
//   - A role opens only the connections of the capabilities it serves, so
//     it reads only those keys.
//   - Profiles are immutable identities derived from the configuration
//     (runtime.go). The reviewed ids keep their reviewed definitions
//     (PinnedProfiles); a role whose configuration yields another
//     fingerprint than the registered profile refuses to serve.
package aiwire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// RerankProfileID is the pinned text reranker profile.
const RerankProfileID = "or-nemotron-rerank-text-v1"

// IsLoopbackURL reports whether raw is an http(s) URL on a loopback host.
func IsLoopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	h := u.Hostname()
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// VisionProfile is the legacy pinned v1 profile the vision adapter serves.
// A v2 adapter must instead bind a new ID through the versioned registry.
func VisionProfile(cfg providers.Config, ad providers.Adapters) (jobs.Profile, error) {
	if ad.Vision == nil {
		return jobs.Profile{}, errors.New("aiwire: no vision model configured")
	}
	if ad.Vision.PromptID() != providers.VisionPromptID {
		return jobs.Profile{}, errors.New("aiwire: vision v2 requires the versioned provider registry and a new id")
	}
	params, err := jobs.CanonicalParams(ad.Vision.Params())
	if err != nil {
		return jobs.Profile{}, err
	}
	pr := jobs.Profile{ID: jobs.P2VisionProfileID, Capability: jobs.CapabilityVision, Provider: cfg.Connection.Target,
		Model: cfg.Vision.Model, ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: cfg.Connection.Name, ContractVersion: providers.VisionPromptID, Params: params}
	return pr, pr.Validate()
}

// EmbeddingProfile is the profile p's embedding adapter serves.
func EmbeddingProfile(cfg providers.Config, ad providers.Adapters) (jobs.Profile, error) {
	if ad.Embedding == nil {
		return jobs.Profile{}, errors.New("aiwire: no embedding model configured")
	}
	params, err := jobs.CanonicalParams(ad.Embedding.Params())
	if err != nil {
		return jobs.Profile{}, err
	}
	pr := jobs.Profile{ID: jobs.P2EmbeddingProfileID, Capability: jobs.CapabilityEmbedding, Provider: cfg.Connection.Target,
		Model: cfg.Embedding.Model, ModelRevision: "unpinned", Dimension: cfg.Embedding.Dimensions,
		PreprocessingFingerprint: "remote-whole-1536", Connection: cfg.Connection.Name,
		ContractVersion: "openrouter-embeddings.v1", Params: params}
	return pr, pr.Validate()
}

// RerankProfile is the profile p's text reranker serves.
func RerankProfile(cfg providers.Config, ad providers.Adapters) (jobs.Profile, error) {
	if ad.Rerank == nil {
		return jobs.Profile{}, errors.New("aiwire: no rerank model configured")
	}
	params, err := jobs.CanonicalParams(ad.Rerank.Params())
	if err != nil {
		return jobs.Profile{}, err
	}
	id := cfg.Rerank.ID
	if id == "" {
		id = RerankProfileID
	}
	pr := jobs.Profile{ID: id, Capability: jobs.CapabilityRerank, Provider: cfg.Connection.Target,
		Model: cfg.Rerank.Model, ModelRevision: "unpinned", PreprocessingFingerprint: "text-only",
		Connection: cfg.Connection.Name, ContractVersion: "rerank-text.v1", Params: params}
	return pr, pr.Validate()
}

// CheckPinned fails unless p equals the reviewed pinned profile with the
// same id: profiles are immutable, so a config that changes a model,
// routing or price-relevant param under an existing id is refused at
// startup instead of recording requests against the wrong definition.
func CheckPinned(p jobs.Profile) error {
	pinned, err := PinnedProfiles()
	if err != nil {
		return err
	}
	for _, q := range pinned {
		if q.ID == p.ID {
			if q.Fingerprint() != p.Fingerprint() {
				return fmt.Errorf("aiwire: profile %q differs from its reviewed definition (use a new id)", p.ID)
			}
			return nil
		}
	}
	return fmt.Errorf("aiwire: profile %q is not a reviewed profile", p.ID)
}

// DetectionProfile is the profile p's VLM region detector serves
// (p2-semantic-v3 region_detect).
func DetectionProfile(cfg providers.Config, ad providers.Adapters) (jobs.Profile, error) {
	if ad.Detector == nil {
		return jobs.Profile{}, errors.New("aiwire: no region detector model configured")
	}
	if cfg.Regions.ID != jobs.P2DetectProfileID {
		return jobs.Profile{}, fmt.Errorf("aiwire: regions.id must be %q", jobs.P2DetectProfileID)
	}
	params, err := jobs.CanonicalParams(ad.Detector.Params())
	if err != nil {
		return jobs.Profile{}, err
	}
	pr := jobs.Profile{ID: jobs.P2DetectProfileID, Capability: jobs.CapabilityDetection, Provider: cfg.Connection.Target,
		Model: cfg.Regions.Model, ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: cfg.Connection.Name, ContractVersion: providers.RegionDetectPromptID, Params: params}
	return pr, pr.Validate()
}

// ComparisonProfile is the profile p's ACG comparison adapter serves
// (p2-semantic-v3 compare_pair).
func ComparisonProfile(cfg providers.Config, ad providers.Adapters) (jobs.Profile, error) {
	if ad.Compare == nil {
		return jobs.Profile{}, errors.New("aiwire: no comparison model configured")
	}
	params, err := jobs.CanonicalParams(ad.Compare.Params())
	if err != nil {
		return jobs.Profile{}, err
	}
	pr := jobs.Profile{ID: jobs.P2CompareProfileID, Capability: jobs.CapabilityComparison, Provider: cfg.Connection.Target,
		Model: cfg.Compare.Model, ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: cfg.Connection.Name, ContractVersion: providers.ComparePromptID, Params: params}
	return pr, pr.Validate()
}

// PinnedProfiles are the reviewed p2 profiles (OpenRouter defaults), for
// migrate -seed-profiles. Building them never reads a key.
func PinnedProfiles() ([]jobs.Profile, error) {
	cfg := providers.OpenRouterDefaults("")
	ad, err := providers.BuildPlanOnly(cfg)
	if err != nil {
		return nil, err
	}
	v, err := VisionProfile(cfg, ad)
	if err != nil {
		return nil, err
	}
	e, err := EmbeddingProfile(cfg, ad)
	if err != nil {
		return nil, err
	}
	r, err := RerankProfile(cfg, ad)
	if err != nil {
		return nil, err
	}
	d, err := DetectionProfile(cfg, ad)
	if err != nil {
		return nil, err
	}
	c, err := ComparisonProfile(cfg, ad)
	if err != nil {
		return nil, err
	}
	cfg.Rerank = providers.QwenZDRRerank()
	qad, err := providers.BuildPlanOnly(cfg)
	if err != nil {
		return nil, err
	}
	q, err := RerankProfile(cfg, qad)
	if err != nil {
		return nil, err
	}
	return []jobs.Profile{v, e, r, d, c, q}, nil
}

// VisualSpace is the vector space of the pinned embedding profile.
func VisualSpace() vectors.Space {
	return vectors.Space{ID: jobs.P2VisualSpaceID, Dimension: 1536, Metric: vectors.Cosine, Normalization: vectors.NormNone,
		Description: "p2 whole-image visual space: Gemini Embedding 2 (1536) image documents and text queries"}
}

// VisualMember makes the embedding profile both the image document and
// the text query profile of VisualSpace.
func VisualMember() vectors.Member {
	return vectors.Member{SpaceID: jobs.P2VisualSpaceID, ProfileID: jobs.P2EmbeddingProfileID, Role: vectors.RoleBoth,
		Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}
}

// queryLogicalID is a fresh logical ID for an interactive call (the
// ledger caps attempts per logical ID; one query is one logical request).
func queryLogicalID(kind string) (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return kind + "-q-" + hex.EncodeToString(b[:]), nil
}

// QueryEmbedder embeds search text with the exact bound embedding profile
// through the budget gate (retrieval.QueryEmbedder).
type QueryEmbedder struct {
	B               *EmbeddingBinding
	Representations []RepresentationBinding
}

func (q *QueryEmbedder) queryBinding(profileID string) *EmbeddingBinding {
	if q == nil {
		return nil
	}
	b := q.B
	if b == nil || b.Profile.ID != profileID {
		for i := range q.Representations {
			if q.Representations[i].Profile.ID == profileID {
				b = &q.Representations[i].EmbeddingBinding
				break
			}
		}
	}
	if b == nil || b.Conn == nil || b.Conn.Gate == nil || b.Adapter == nil || profileID != b.Profile.ID {
		return nil
	}
	return b
}

// ServesQueryProfile checks local bindings without reserving budget or
// contacting a provider. Multi-space retrieval preflights every target.
func (q *QueryEmbedder) ServesQueryProfile(profileID string) bool {
	return q.queryBinding(profileID) != nil
}

// EmbedQuery implements retrieval.QueryEmbedder.
func (q *QueryEmbedder) EmbedQuery(ctx context.Context, profileID, text string) ([]float32, error) {
	b := q.queryBinding(profileID)
	if b == nil {
		return nil, fmt.Errorf("%w: profile %q is not served here", jobs.ErrInvalidArgument, profileID)
	}
	lid, err := queryLogicalID("embedding")
	if err != nil {
		return nil, err
	}
	items := []provider.EmbedItem{{Text: text}}
	e := b.Adapter
	var vec []float32
	routing, _ := json.Marshal(b.Config.Routing)
	summary, _ := json.Marshal(map[string]any{"texts": 1, "chars": len(text)})
	g := b.Conn.Guard()
	_, err = g.Gate.Execute(ctx, g.Recorder, budget.Spec{Record: budget.RequestRecord{
		Capability: jobs.CapabilityEmbedding, RequestClass: "embedding.text_query", Connection: g.Connection,
		Dialect: g.Dialect, ProfileID: b.Profile.ID, Model: b.Profile.Model, Routing: routing,
		LogicalID: lid, EstimatedUSD: e.Estimate(items), InputDigest: providerstep.InputDigest("text_query", lid),
		InputSummary: summary}, Upstream: b.Config.Routing.Upstream(), Purpose: "search text query",
		PriceSnapshot: b.Config.Prices.Snapshot, Billing: g.Billing}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := e.Embed(ctx, provider.EmbedRequest{Items: items})
		if err != nil {
			return provider.CallInfo{}, nil, err
		}
		if len(r.Vectors) == 1 {
			vec = r.Vectors[0]
		}
		s, _ := json.Marshal(map[string]any{"vectors": len(r.Vectors), "dimension": r.Dimension})
		return r.Info, s, nil
	})
	if err != nil {
		return nil, err
	}
	if vec == nil {
		return nil, errors.New("aiwire: provider returned no query vector")
	}
	return vec, nil
}

// TextReranker is the text-only reranker port (rerank.Reranker). Owner
// decision 2026-12-07: documents and queries are TEXT ONLY (captions and
// tags); an image reference is never resolved or sent, and only
// text->text is declared.
type TextReranker struct {
	B *RerankBinding
	// MaxDocuments bounds one request (default 20).
	MaxDocuments int
}

func (r *TextReranker) serves(profileID string) bool {
	return r.B != nil && r.B.Conn != nil && r.B.Conn.Gate != nil && profileID == r.B.Profile.ID
}

// Capabilities implements rerank.Reranker.
func (r *TextReranker) Capabilities(_ context.Context, profileID string) (rerank.Capabilities, error) {
	if !r.serves(profileID) {
		return rerank.Capabilities{}, &rerank.Error{Code: "profile_unsupported", Class: jobs.ClassBlockedAuthPaymentConfig}
	}
	n := r.MaxDocuments
	if n <= 0 {
		n = 20
	}
	return rerank.Capabilities{TextToText: true, MaxDocuments: n}, nil
}

// Rerank implements rerank.Reranker.
func (r *TextReranker) Rerank(ctx context.Context, req rerank.Request) (rerank.Response, error) {
	if !r.serves(req.ProfileID) {
		return rerank.Response{}, &rerank.Error{Code: "profile_unsupported", Class: jobs.ClassBlockedAuthPaymentConfig}
	}
	b := r.B
	cands := make([]provider.RerankCandidate, len(req.Documents))
	for i, d := range req.Documents {
		if d.Image != nil || d.ArtifactID != "" {
			// Never send or resolve images to the reranker (owner decision).
			return rerank.Response{}, &rerank.Error{Code: "image_documents_refused", Class: jobs.ClassUnsupportedCapability}
		}
		text := strings.TrimSpace(d.Text)
		if text == "" {
			text = "(no caption)"
		}
		if len(text) > provider.MaxRerankDocumentText {
			text = strings.ToValidUTF8(text[:provider.MaxRerankDocumentText], "")
		}
		cands[i] = provider.RerankCandidate{ID: fmt.Sprintf("d%d", i), Text: text}
	}
	lid, err := queryLogicalID("rerank")
	if err != nil {
		return rerank.Response{}, err
	}
	topN := req.TopN
	if topN < 1 || topN > len(cands) {
		topN = len(cands)
	}
	// The query is always plain text here (caption_assisted callers pass
	// the adopted caption text; its provenance is recorded by the rerank
	// module's run, not sent upstream).
	preq := provider.RerankRequest{Query: provider.RerankQuery{Text: req.Query, Origin: provider.QueryText}, Candidates: cands, TopN: topN}
	var out rerank.Response
	routing, _ := json.Marshal(b.Config.Routing)
	summary, _ := json.Marshal(map[string]any{"documents": len(cands), "top_n": topN})
	g := b.Conn.Guard()
	_, err = g.Gate.Execute(ctx, g.Recorder, budget.Spec{Record: budget.RequestRecord{
		Capability: jobs.CapabilityRerank, RequestClass: "rerank.text", Connection: g.Connection,
		Dialect: g.Dialect, ProfileID: b.Profile.ID, Model: b.Profile.Model, Routing: routing,
		LogicalID: lid, EstimatedUSD: b.Adapter.Estimate(preq), InputDigest: providerstep.InputDigest("rerank_text", lid), InputSummary: summary},
		Upstream: b.Config.Routing.Upstream(), Purpose: "search rerank (text only)", PriceSnapshot: b.Config.Prices.Snapshot,
		Billing: g.Billing},
		func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			res, err := b.Adapter.Rerank(ctx, preq)
			if err != nil {
				return provider.CallInfo{}, nil, err
			}
			out = rerank.Response{Results: make([]rerank.Result, 0, len(res.Ranked))}
			for _, x := range res.Ranked {
				out.Results = append(out.Results, rerank.Result{Index: x.Index, Score: x.Score})
			}
			s, _ := json.Marshal(map[string]any{"results": len(res.Ranked)})
			return res.Info, s, nil
		})
	if err != nil {
		if pe, ok := provider.AsError(err); ok {
			return rerank.Response{}, &rerank.Error{Code: pe.Code, Class: pe.Class, Err: err}
		}
		return rerank.Response{}, err
	}
	return out, nil
}
