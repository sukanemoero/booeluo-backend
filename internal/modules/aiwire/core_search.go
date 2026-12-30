package aiwire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// CoreSearchCandidate is one candidate retrieved from owner-scoped native vectors.
type CoreSearchCandidate struct {
	Source                    federation.NativeMediaSource
	Distance                  float64
	ProducerProfileResourceID int64
	ProducerProfileRevisionID int64
	SnapshotSummary           string
}

// CorePostMetadata holds verified non-secret current Core post metadata used
// to build allowed textual candidate documents for Rerank.
type CorePostMetadata struct {
	PostID int64    `json:"post_id"`
	Width  int      `json:"width"`
	Height int      `json:"height"`
	Rating string   `json:"rating"`
	Tags   []string `json:"tags"`
}

// CoreSearchCoreClient reads live Core runtime contexts and batch-verifies
// owner-scoped native media sources + non-secret post metadata.
type CoreSearchCoreClient interface {
	ReadRuntimeContext(ctx context.Context, resourceID, revisionID int64, token secrets.Secret) (federation.RuntimeContext, error)
	ReadNativeMediaSource(ctx context.Context, postID int64, token secrets.Secret) (federation.NativeMediaSource, error)
	ReadNativeMediaSourcesWithMetadata(ctx context.Context, ids []int64, token secrets.Secret) (map[int64]federation.NativeMediaSource, map[int64]CorePostMetadata, error)
}

// CoreSearchStore retrieves owner-scoped native candidates matching an exact
// compatible vector space + immutable producer receipt.
type CoreSearchStore interface {
	SearchByStoredPost(ctx context.Context, owner string, origin federation.NativeMediaSource, compatKey string, representation string, limit int) ([]CoreSearchCandidate, bool, error)
	SearchByQueryVector(ctx context.Context, owner string, queryVec []float32, compatKey string, representation string, limit int) ([]CoreSearchCandidate, bool, error)
}

// CoreRerankResult is a validated provider rerank result entry.
type CoreRerankResult struct {
	Index int
	Score float64
}

// CoreSearchExecutor performs gated, budgeted, credential-isolated query
// embedding and rerank inference (separating reader-only OpenBao access from
// writer-only API processes).
type CoreSearchExecutor interface {
	EmbedTextQuery(ctx context.Context, owner string, graph federation.RuntimeContext, bindingRole string, queryText string, token secrets.Secret) ([]float32, error)
	EmbedImageQuery(ctx context.Context, owner string, graph federation.RuntimeContext, bindingRole string, source federation.NativeMediaSource, token secrets.Secret) ([]float32, error)
	RerankDocuments(ctx context.Context, owner string, graph federation.RuntimeContext, queryText string, documents []string, topN int, token secrets.Secret) ([]CoreRerankResult, error)
}

// VectorSpaceCompatKey computes a deliberate, deterministic vector-space
// compatibility identity independent of Profile resource/revision ID, so a
// Search Profile can validly search vectors produced by a compatible Analysis
// Profile — while rejecting mere same-dimension collisions.
func VectorSpaceCompatKey(representation string, b *ResolvedBinding, modelSettings map[string]any) string {
	declared, _ := modelSettings["vector_space_id"].(string)
	upstreamRev, _ := modelSettings["upstream_revision"].(string)
	preproc, _ := modelSettings["preprocessing_version"].(string)
	truncate, _ := modelSettings["truncate"].(bool)
	wire := string(b.Dialect)
	if b.Dialect == "ollama_native" {
		wire = "ollama-native.v1"
	}
	payload := map[string]any{
		"representation":            representation,
		"declared_vector_space":     strings.TrimSpace(declared),
		"wire_contract":             wire,
		"endpoint":                  strings.TrimSpace(b.Endpoint),
		"model_code":                b.ModelCode,
		"upstream_revision":         strings.TrimSpace(upstreamRev),
		"embedding_dimensions":      b.EmbeddingDimensions,
		"preprocessing_version":     strings.TrimSpace(preproc),
		"conditional_preprocessing": b.ConditionalPreprocessing,
		"truncate":                  truncate,
		"routing_only":               b.Routing.Only,
		"routing_require_parameters": b.Routing.RequireParameters,
		"routing_data_collection":    b.Routing.DataCollection,
		"routing_zdr":                b.Routing.ZDR,
		"effective_parameters":      b.EffectiveParameters,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return "compat:" + hex.EncodeToString(sum[:16])
}

// CoreSearch orchestrates authorized Search Profile execution: stored-vector
// search (zero provider calls), text/image query embedding, bounded owner-scoped
// retrieval, live Core source verification, optional/required Rerank, and final
// live ACL recheck.
type CoreSearch struct {
	core     CoreSearchCoreClient
	store    CoreSearchStore
	executor CoreSearchExecutor
}

func NewCoreSearch(core CoreSearchCoreClient, store CoreSearchStore, executor CoreSearchExecutor) *CoreSearch {
	return &CoreSearch{core: core, store: store, executor: executor}
}

type parsedSearchConfig struct {
	TargetRepresentation string
	RerankEnabled        bool
	CandidateLimit       int
	ReturnLimit          int
	FailurePolicy        string
}

func parseProfileSearchConfig(graph federation.RuntimeContext) (string, parsedSearchConfig, error) {
	cfg := parsedSearchConfig{
		TargetRepresentation: "embedding",
		CandidateLimit:       50,
		ReturnLimit:          20,
		FailurePolicy:        "required",
	}
	for _, rev := range graph.Revisions {
		if rev.ID != graph.RevisionID || rev.Kind != "profile" {
			continue
		}
		var settings map[string]any
		if err := json.Unmarshal(rev.Settings, &settings); err != nil {
			return "", cfg, federation.ErrInvalidSnapshot
		}
		contract, _ := settings["workflow_contract"].(string)
		if sc, ok := settings["search_config"].(map[string]any); ok {
			if tr, ok := sc["target_representation"].(string); ok && tr != "" {
				cfg.TargetRepresentation = tr
			}
			if rk, ok := sc["rerank"].(map[string]any); ok {
				if en, ok := rk["enabled"].(bool); ok {
					cfg.RerankEnabled = en
				}
				if cl, ok := rk["candidate_limit"].(float64); ok && cl >= 1 {
					cfg.CandidateLimit = int(cl)
				}
				if rl, ok := rk["return_limit"].(float64); ok && rl >= 1 {
					cfg.ReturnLimit = int(rl)
				}
				if fp, ok := rk["failure_policy"].(string); ok && fp != "" {
					cfg.FailurePolicy = fp
				}
			}
		}
		return contract, cfg, nil
	}
	return "", cfg, federation.ErrInvalidSnapshot
}

func hasBindingRole(graph federation.RuntimeContext, role string) bool {
	for _, b := range graph.EffectiveBindings {
		if b.Role == role {
			return true
		}
	}
	return false
}

func resolveCompatBindingRole(graph federation.RuntimeContext, representation string) string {
	if hasBindingRole(graph, representation) {
		return representation
	}
	if hasBindingRole(graph, "query_embedding") {
		return "query_embedding"
	}
	return ""
}

func buildRerankDocument(meta CorePostMetadata, summary string) string {
	var parts []string
	if meta.Rating != "" {
		parts = append(parts, "rating:"+meta.Rating)
	}
	if len(meta.Tags) > 0 {
		limit := min(len(meta.Tags), 64)
		parts = append(parts, "tags:"+strings.Join(meta.Tags[:limit], " "))
	}
	if s := strings.TrimSpace(summary); s != "" {
		if len(s) > 1024 {
			s = s[:1024]
		}
		parts = append(parts, s)
	}
	if len(parts) == 0 {
		return fmt.Sprintf("post:%d", meta.PostID)
	}
	return strings.Join(parts, "\n")
}

// ValidateRerankResults enforces strict rerank output invariants: valid bounds,
// unique indices, finite scores, and bounded cardinality.
func ValidateRerankResults(results []CoreRerankResult, docCount, topN int) error {
	if docCount < 1 || topN < 1 {
		return errors.New("rerank: invalid document or top_n count")
	}
	maxExpected := min(docCount, topN)
	if len(results) == 0 || len(results) > maxExpected {
		return errors.New("rerank: unexpected result cardinality")
	}
	seen := make(map[int]bool, len(results))
	for _, r := range results {
		if r.Index < 0 || r.Index >= docCount {
			return errors.New("rerank: document index out of bounds")
		}
		if seen[r.Index] {
			return errors.New("rerank: duplicate document index")
		}
		if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
			return errors.New("rerank: non-finite score")
		}
		seen[r.Index] = true
	}
	return nil
}

func (s *CoreSearch) Search(ctx context.Context, owner string, req federation.CoreSearchRequest, token secrets.Secret) (federation.CoreSearchResult, error) {
	var empty federation.CoreSearchResult
	if owner == "" || token.Empty() || req.Validate() != nil {
		return empty, jobs.ErrInvalidArgument
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	graph, err := s.core.ReadRuntimeContext(ctx, req.ProfileResourceID, req.ProfileRevisionID, token)
	if err != nil {
		return empty, err
	}
	if graph.Validate(req.ProfileResourceID, req.ProfileRevisionID) != nil || graph.Kind != "profile" {
		return empty, federation.ErrInvalidSnapshot
	}

	contract, profCfg, err := parseProfileSearchConfig(graph)
	if err != nil {
		return empty, err
	}
	// Stored-vector mode may use an Analysis Profile OR a Search Profile;
	// query-inference and rerank require an explicit Search Profile contract.
	if req.Mode != "stored_vector" && contract != "search" {
		return empty, fmt.Errorf("%w: query inference requires a Search Profile (workflow_contract=search)", jobs.ErrInvalidArgument)
	}

	embedRole := resolveCompatBindingRole(graph, req.Representation)
	if embedRole == "" {
		return empty, federation.ErrNativeVectorMissing
	}
	binding, err := resolveRegistryBinding(graph, embedRole, nil, nil, nil, true)
	if err != nil {
		return empty, err
	}
	var modelSettings map[string]any
	_ = json.Unmarshal(binding.ModelRevision.Settings, &modelSettings)
	compatKey := VectorSpaceCompatKey(req.Representation, binding, modelSettings)

	// Determine effective rerank settings (request may only narrow profile bounds,
	// never broaden limits, enable prohibited rerank, or downgrade required rerank).
	hasRerankBinding := hasBindingRole(graph, "rerank")
	rerankEnabled := profCfg.RerankEnabled && hasRerankBinding
	candidateLimit := profCfg.CandidateLimit
	returnLimit := min(req.TopK, profCfg.ReturnLimit)
	failurePolicy := profCfg.FailurePolicy
	if req.Rerank != nil {
		if req.Rerank.Enabled != nil {
			if *req.Rerank.Enabled {
				if !hasRerankBinding {
					return empty, fmt.Errorf("%w: profile has no rerank binding", jobs.ErrInvalidArgument)
				}
				if !profCfg.RerankEnabled {
					return empty, fmt.Errorf("%w: profile prohibits rerank", jobs.ErrInvalidArgument)
				}
			} else if profCfg.RerankEnabled && profCfg.FailurePolicy == "required" {
				return empty, fmt.Errorf("%w: profile requires rerank", jobs.ErrInvalidArgument)
			}
			rerankEnabled = *req.Rerank.Enabled
		}
		if req.Rerank.CandidateLimit > 0 {
			if req.Rerank.CandidateLimit > candidateLimit {
				return empty, fmt.Errorf("%w: rerank.candidate_limit exceeds profile bound", jobs.ErrInvalidArgument)
			}
			candidateLimit = req.Rerank.CandidateLimit
		}
		if req.Rerank.ReturnLimit > 0 {
			if req.Rerank.ReturnLimit > returnLimit {
				return empty, fmt.Errorf("%w: rerank.return_limit exceeds profile bound", jobs.ErrInvalidArgument)
			}
			returnLimit = req.Rerank.ReturnLimit
		}
		if req.Rerank.FailurePolicy != "" {
			if profCfg.FailurePolicy == "required" && req.Rerank.FailurePolicy == "optional" {
				return empty, fmt.Errorf("%w: cannot downgrade required rerank to optional", jobs.ErrInvalidArgument)
			}
			failurePolicy = req.Rerank.FailurePolicy
		}
	}
	if candidateLimit > federation.NativeSimilarityScanLimit {
		candidateLimit = federation.NativeSimilarityScanLimit
	}
	if returnLimit > candidateLimit {
		returnLimit = candidateLimit
	}
	scanLimit := req.TopK
	if rerankEnabled {
		scanLimit = max(returnLimit, candidateLimit)
	}

	out := federation.CoreSearchResult{
		SearchMode:            req.Mode,
		QueryRepresentation:   req.Representation,
		ProfileResourceID:     req.ProfileResourceID,
		ProfileRevisionID:     req.ProfileRevisionID,
		VectorSpaceCompatible: true,
		Stages: federation.CoreSearchStageMetrics{
			QueryEmbeddingStatus: "not_used",
			RetrievalStatus:      "succeeded",
			RerankStatus:         "disabled",
		},
		Hits: []federation.CoreSearchHit{},
	}

	var candidates []CoreSearchCandidate
	var more bool
	var originSource *federation.NativeMediaSource

	switch req.Mode {
	case "stored_vector":
		origin, err := s.core.ReadNativeMediaSource(ctx, req.PostID, token)
		if err != nil {
			return empty, err
		}
		if origin.PostID != req.PostID || origin.Validate() != nil {
			return empty, federation.ErrInvalidSnapshot
		}
		originSource = &origin
		candidates, more, err = s.store.SearchByStoredPost(ctx, owner, origin, compatKey, req.Representation, scanLimit)
		if err != nil {
			return empty, err
		}
	case "text_query":
		if s.executor == nil {
			return empty, federation.ErrCoreUnavailable
		}
		vec, err := s.executor.EmbedTextQuery(ctx, owner, graph, embedRole, req.QueryText, token)
		if err != nil {
			out.Stages.QueryEmbeddingStatus = "failed"
			return empty, err
		}
		out.Stages.QueryEmbeddingStatus = "succeeded"
		candidates, more, err = s.store.SearchByQueryVector(ctx, owner, vec, compatKey, req.Representation, scanLimit)
		if err != nil {
			return empty, err
		}
	case "image_query":
		if s.executor == nil {
			return empty, federation.ErrCoreUnavailable
		}
		qsrc, err := s.core.ReadNativeMediaSource(ctx, req.QueryPostID, token)
		if err != nil {
			return empty, err
		}
		if qsrc.PostID != req.QueryPostID || qsrc.Validate() != nil {
			return empty, federation.ErrInvalidSnapshot
		}
		originSource = &qsrc
		vec, err := s.executor.EmbedImageQuery(ctx, owner, graph, embedRole, qsrc, token)
		if err != nil {
			out.Stages.QueryEmbeddingStatus = "failed"
			return empty, err
		}
		out.Stages.QueryEmbeddingStatus = "succeeded"
		candidates, more, err = s.store.SearchByQueryVector(ctx, owner, vec, compatKey, req.Representation, scanLimit)
		if err != nil {
			return empty, err
		}
	}

	if len(candidates) > federation.NativeSimilarityScanLimit {
		return empty, federation.ErrInvalidSnapshot
	}
	out.Stages.CandidatesScanned = len(candidates)

	// Batch-verify every candidate (and origin when stored_vector) against live Core.
	authorized := make([]CoreSearchCandidate, 0, len(candidates))
	authorizedMeta := make(map[int64]CorePostMetadata, len(candidates))
	seen := map[int64]bool{}
	if originSource != nil {
		seen[originSource.PostID] = true
	}
	for start := 0; start < len(candidates) || (start == 0 && originSource != nil); start += 63 {
		end := min(start+63, len(candidates))
		ids := make([]int64, 0, 64)
		if originSource != nil {
			ids = append(ids, originSource.PostID)
		}
		for _, c := range candidates[start:end] {
			if seen[c.Source.PostID] || c.Source.Validate() != nil {
				return empty, federation.ErrInvalidSnapshot
			}
			seen[c.Source.PostID] = true
			ids = append(ids, c.Source.PostID)
		}
		if len(ids) == 0 {
			break
		}
		sources, metas, err := s.core.ReadNativeMediaSourcesWithMetadata(ctx, ids, token)
		if err != nil {
			return empty, err
		}
		if originSource != nil {
			fresh, ok := sources[originSource.PostID]
			if !ok || !originSource.Same(fresh) {
				return empty, jobs.ErrInputInvalidated
			}
		}
		for _, c := range candidates[start:end] {
			if v, ok := sources[c.Source.PostID]; ok && v.Same(c.Source) {
				authorized = append(authorized, c)
				if m, ok := metas[c.Source.PostID]; ok {
					authorizedMeta[c.Source.PostID] = m
				} else {
					authorizedMeta[c.Source.PostID] = CorePostMetadata{PostID: c.Source.PostID}
				}
				if len(authorized) == scanLimit {
					break
				}
			}
		}
		if len(authorized) == scanLimit {
			break
		}
	}

	out.Stages.CandidatesAuthorized = len(authorized)
	if len(authorized) == 0 {
		out.Stages.RetrievalStatus = "empty"
	}

	// Build baseline retrieval hits.
	hits := make([]federation.CoreSearchHit, 0, min(len(authorized), returnLimit))
	for _, c := range authorized {
		hits = append(hits, federation.CoreSearchHit{
			PostID:                    c.Source.PostID,
			RetrievalDistance:         c.Distance,
			ProducerProfileResourceID: c.ProducerProfileResourceID,
			ProducerProfileRevisionID: c.ProducerProfileRevisionID,
		})
	}

	// Execute Rerank ONLY when explicitly enabled and bound; absence of rerank
	// issues zero rerank calls.
	if rerankEnabled && len(authorized) > 0 {
		if s.executor == nil {
			if failurePolicy == "required" {
				return empty, errors.New("rerank: executor unavailable")
			}
			out.Stages.RerankStatus = "fallback_after_error"
			out.Stages.RerankFailureCode = "rerank_unavailable"
		} else {
			queryForRerank := strings.TrimSpace(req.QueryText)
			if queryForRerank == "" && originSource != nil {
				// Stored-vector rerank uses verified tags/rating of the origin post.
				_, origMetas, err := s.core.ReadNativeMediaSourcesWithMetadata(ctx, []int64{originSource.PostID}, token)
				if err != nil {
					return empty, err
				}
				queryForRerank = buildRerankDocument(origMetas[originSource.PostID], "")
			}
			docs := make([]string, len(authorized))
			for i, c := range authorized {
				docs[i] = buildRerankDocument(authorizedMeta[c.Source.PostID], c.SnapshotSummary)
			}
			out.Stages.RerankInputCount = len(docs)
			reranked, rerr := s.executor.RerankDocuments(ctx, owner, graph, queryForRerank, docs, returnLimit, token)
			if rerr == nil {
				rerr = ValidateRerankResults(reranked, len(docs), returnLimit)
			}
			if rerr != nil {
				if failurePolicy == "required" {
					out.Stages.RerankStatus = "failed"
					return empty, fmt.Errorf("rerank required failed: %w", rerr)
				}
				out.Stages.RerankStatus = "fallback_after_error"
				out.Stages.RerankFailureCode = "rerank_failed"
			} else {
				// Sort descending by score (deterministic tie-break by original index).
				sort.SliceStable(reranked, func(i, j int) bool {
					if reranked[i].Score != reranked[j].Score {
						return reranked[i].Score > reranked[j].Score
					}
					return reranked[i].Index < reranked[j].Index
				})
				reordered := make([]federation.CoreSearchHit, 0, len(reranked))
				for _, rr := range reranked {
					h := hits[rr.Index]
					score := rr.Score
					h.RerankScore = &score
					reordered = append(reordered, h)
				}
				hits = reordered
				out.Stages.RerankStatus = "applied"
			}
		}
	}
	if len(hits) > returnLimit {
		hits = hits[:returnLimit]
	}

	// Final live Core permission and source identity recheck after inference before returning.
	freshGraph, err := s.core.ReadRuntimeContext(ctx, req.ProfileResourceID, req.ProfileRevisionID, token)
	if err != nil {
		return empty, err
	}
	if freshGraph.Validate(req.ProfileResourceID, req.ProfileRevisionID) != nil || freshGraph.Kind != "profile" {
		return empty, federation.ErrRevisionChanged
	}
	authByPost := make(map[int64]federation.NativeMediaSource, len(authorized))
	for _, c := range authorized {
		authByPost[c.Source.PostID] = c.Source
	}
	if len(hits) > 0 || originSource != nil {
		finalIDs := make([]int64, 0, len(hits)+1)
		if originSource != nil {
			finalIDs = append(finalIDs, originSource.PostID)
		}
		for _, h := range hits {
			if !slices.Contains(finalIDs, h.PostID) {
				finalIDs = append(finalIDs, h.PostID)
			}
		}
		if len(finalIDs) > 0 && len(finalIDs) <= 64 {
			freshSources, _, err := s.core.ReadNativeMediaSourcesWithMetadata(ctx, finalIDs, token)
			if err != nil {
				return empty, err
			}
			if originSource != nil {
				freshOrigin, ok := freshSources[originSource.PostID]
				if !ok || !originSource.Same(freshOrigin) {
					return empty, jobs.ErrInputInvalidated
				}
			}
			filtered := make([]federation.CoreSearchHit, 0, len(hits))
			for _, h := range hits {
				origSrc, had := authByPost[h.PostID]
				if fresh, ok := freshSources[h.PostID]; ok && had && fresh.Same(origSrc) {
					filtered = append(filtered, h)
				}
			}
			hits = filtered
		}
	}

	out.Hits = hits
	out.Complete = len(authorized) == scanLimit || !more
	return out, nil
}

// BuildNativeGraph derives an owner-scoped, live-Core-authorized neighborhood
// graph and deterministic 2D Atlas layout strictly from authorized native
// similarity hits — never touching legacy global graph_nodes/atlas_projections.
func BuildNativeGraph(res federation.NativeSimilarityResult) federation.NativeGraphResult {
	nodes := make([]federation.NativeGraphNode, 0, len(res.Hits)+1)
	edges := make([]federation.NativeGraphEdge, 0, len(res.Hits))
	nodes = append(nodes, federation.NativeGraphNode{
		PostID: res.OriginPostID,
		X:      0,
		Y:      0,
		Origin: true,
	})
	n := len(res.Hits)
	for i, hit := range res.Hits {
		angle := 2 * math.Pi * float64(i) / float64(max(n, 1))
		radius := math.Max(0.15, math.Min(1.0, hit.Distance))
		nodes = append(nodes, federation.NativeGraphNode{
			PostID: hit.PostID,
			X:      math.Round(radius*math.Cos(angle)*10000) / 10000,
			Y:      math.Round(radius*math.Sin(angle)*10000) / 10000,
		})
		edges = append(edges, federation.NativeGraphEdge{
			SourcePostID: res.OriginPostID,
			TargetPostID: hit.PostID,
			Distance:     hit.Distance,
		})
	}
	return federation.NativeGraphResult{
		ProfileResourceID: res.ResourceID,
		ProfileRevisionID: res.RevisionID,
		Representation:    res.Role,
		Complete:          res.Complete,
		Nodes:             nodes,
		Edges:             edges,
	}
}
