package federation

import (
	"errors"
	"slices"
	"strings"
)

// CoreSearchRequest represents an integrated Core Search Profile query.
type CoreSearchRequest struct {
	ProfileResourceID int64                    `json:"profile_resource_id"`
	ProfileRevisionID int64                    `json:"profile_revision_id"`
	Mode              string                   `json:"mode"`           // stored_vector | text_query | image_query
	Representation    string                   `json:"representation"` // embedding | semantic | affective | subject | region_embedding | enriched
	PostID            int64                    `json:"post_id,omitempty"`
	QueryText         string                   `json:"query_text,omitempty"`
	QueryPostID       int64                    `json:"query_post_id,omitempty"`
	TopK              int                      `json:"top_k"`
	Rerank            *CoreSearchRerankRequest `json:"rerank,omitempty"`
}

// CoreSearchRerankRequest optionally narrows the Search Profile's rerank settings.
type CoreSearchRerankRequest struct {
	Enabled        *bool  `json:"enabled,omitempty"`
	CandidateLimit int    `json:"candidate_limit,omitempty"`
	ReturnLimit    int    `json:"return_limit,omitempty"`
	FailurePolicy  string `json:"failure_policy,omitempty"` // required | optional
}

// CoreSearchHit is one verified, owner-scoped search result linked to a Core post.
type CoreSearchHit struct {
	PostID                    int64    `json:"post_id"`
	RetrievalDistance         float64  `json:"retrieval_distance"`
	RerankScore               *float64 `json:"rerank_score,omitempty"`
	ProducerProfileResourceID int64    `json:"producer_profile_resource_id"`
	ProducerProfileRevisionID int64    `json:"producer_profile_revision_id"`
}

// CoreSearchStageMetrics separates retrieval, query embedding, and rerank execution evidence.
type CoreSearchStageMetrics struct {
	QueryEmbeddingStatus string `json:"query_embedding_status"` // not_used | succeeded | failed
	RetrievalStatus      string `json:"retrieval_status"`       // succeeded | empty | incompatible_space
	RerankStatus         string `json:"rerank_status"`          // disabled | applied | fallback_after_error | failed
	RerankFailureCode    string `json:"rerank_failure_code,omitempty"`
	CandidatesScanned    int    `json:"candidates_scanned"`
	CandidatesAuthorized int    `json:"candidates_authorized"`
	RerankInputCount     int    `json:"rerank_input_count,omitempty"`
}

// CoreSearchResult is the complete, truthful response for POST /v1/core/search.
type CoreSearchResult struct {
	SearchMode            string                 `json:"search_mode"`
	QueryRepresentation   string                 `json:"query_representation"`
	ProfileResourceID     int64                  `json:"profile_resource_id"`
	ProfileRevisionID     int64                  `json:"profile_revision_id"`
	VectorSpaceCompatible bool                   `json:"vector_space_compatible"`
	Complete              bool                   `json:"complete"`
	Stages                CoreSearchStageMetrics `json:"stages"`
	Hits                  []CoreSearchHit        `json:"hits"`
}

var allowedSearchRepresentations = []string{
	"embedding", "semantic", "affective", "subject", "region_embedding", "enriched",
}

func (r CoreSearchRequest) Validate() error {
	if r.ProfileResourceID < 1 || r.ProfileRevisionID < 1 {
		return errors.New("profile_resource_id and profile_revision_id must be positive")
	}
	if r.TopK < 1 || r.TopK > 100 {
		return errors.New("top_k must be between 1 and 100")
	}
	if !slices.Contains(allowedSearchRepresentations, r.Representation) {
		return errors.New("unsupported representation")
	}
	switch r.Mode {
	case "stored_vector":
		if r.PostID < 1 || strings.TrimSpace(r.QueryText) != "" || r.QueryPostID != 0 {
			return errors.New("stored_vector requires post_id and no query_text/query_post_id")
		}
	case "text_query":
		q := strings.TrimSpace(r.QueryText)
		if len(q) == 0 || len(q) > 4096 || r.PostID != 0 || r.QueryPostID != 0 {
			return errors.New("text_query requires non-empty query_text <= 4096 bytes")
		}
	case "image_query":
		if r.QueryPostID < 1 || r.PostID != 0 || strings.TrimSpace(r.QueryText) != "" {
			return errors.New("image_query requires query_post_id")
		}
	default:
		return errors.New("mode must be stored_vector, text_query, or image_query")
	}
	if r.Rerank != nil {
		if r.Rerank.CandidateLimit < 0 || r.Rerank.CandidateLimit > NativeSimilarityScanLimit {
			return errors.New("rerank.candidate_limit out of bounds")
		}
		if r.Rerank.ReturnLimit < 0 || r.Rerank.ReturnLimit > 100 {
			return errors.New("rerank.return_limit out of bounds")
		}
		if r.Rerank.CandidateLimit > 0 && r.Rerank.ReturnLimit > 0 && r.Rerank.ReturnLimit > r.Rerank.CandidateLimit {
			return errors.New("rerank.return_limit exceeds candidate_limit")
		}
		if r.Rerank.FailurePolicy != "" && r.Rerank.FailurePolicy != "required" && r.Rerank.FailurePolicy != "optional" {
			return errors.New("rerank.failure_policy must be required or optional")
		}
	}
	return nil
}

// NativeGraphRequest requests an owner-scoped, live-Core-authorized similarity
// neighborhood graph & deterministic 2D Atlas layout over native Core posts.
type NativeGraphRequest struct {
	ProfileResourceID int64  `json:"profile_resource_id"`
	ProfileRevisionID int64  `json:"profile_revision_id"`
	Representation    string `json:"representation"`
	SeedPostID        int64  `json:"seed_post_id"`
	TopK              int    `json:"top_k"`
}

func (r NativeGraphRequest) Validate() error {
	if r.ProfileResourceID < 1 || r.ProfileRevisionID < 1 || r.SeedPostID < 1 {
		return errors.New("profile_resource_id, profile_revision_id, and seed_post_id must be positive")
	}
	if r.TopK < 1 || r.TopK > 20 {
		return errors.New("top_k must be between 1 and 20")
	}
	if !slices.Contains(allowedSearchRepresentations, r.Representation) {
		return errors.New("unsupported representation")
	}
	return nil
}

// NativeGraphNode is one authorized Core post node with deterministic 2D Atlas coordinates.
type NativeGraphNode struct {
	PostID int64   `json:"post_id"`
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	Origin bool    `json:"origin,omitempty"`
}

// NativeGraphEdge is one verified vector-similarity edge between authorized native posts.
type NativeGraphEdge struct {
	SourcePostID int64   `json:"source_post_id"`
	TargetPostID int64   `json:"target_post_id"`
	Distance     float64 `json:"distance"`
}

// NativeGraphResult is returned by POST /v1/core/graph.
type NativeGraphResult struct {
	ProfileResourceID int64             `json:"profile_resource_id"`
	ProfileRevisionID int64             `json:"profile_revision_id"`
	Representation    string            `json:"representation"`
	Complete          bool              `json:"complete"`
	Nodes             []NativeGraphNode `json:"nodes"`
	Edges             []NativeGraphEdge `json:"edges"`
}
