package api

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

func (s *Server) coreSearch(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if s.opts.AuthMode != federation.AuthModeIntegrated || s.opts.CoreTokenVerifier == nil || (s.st.CoreSearch == nil && s.st.NativeSimilarity == nil) {
		s.writeError(w, r, errNotEnabled)
		return
	}
	if !slices.Contains(p.scopes, "backend.jobs.read") && !slices.Contains(p.scopes, "backend.jobs.write") {
		s.writeError(w, r, errForbidden)
		return
	}
	if r.URL.RawQuery != "" {
		s.writeError(w, r, badRequest("invalid_native_search", "query parameters are not allowed"))
		return
	}
	var req federation.CoreSearchRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	if req.Mode == "image_query" && !slices.Contains(p.scopes, "backend.jobs.write") {
		s.writeError(w, r, errForbidden)
		return
	}
	if req.Validate() != nil {
		s.writeError(w, r, badRequest("invalid_native_search", "invalid Search Profile query request"))
		return
	}
	values := r.Header.Values("X-Core-Delegation-Token")
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		s.writeError(w, r, errUnauthorized)
		return
	}
	raw := strings.TrimSpace(values[0])
	claims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), raw)
	if err != nil {
		s.profileApplyError(w, r, err)
		return
	}
	owner, err := claims.PrincipalKey()
	if err != nil || owner != p.name || !claims.HasScope("core.registry.use") || !claims.HasScope("core.library.read") {
		s.writeError(w, r, errForbidden)
		return
	}

	if s.st.CoreSearch != nil {
		out, err := s.st.CoreSearch(r.Context(), owner, req, secrets.New(raw))
		if err != nil {
			switch {
			case errors.Is(err, federation.ErrNativeVectorMissing):
				s.writeError(w, r, newError(http.StatusUnprocessableEntity, "native_vector_missing", "no current vector for the selected Search Profile and representation"))
			case errors.Is(err, federation.ErrRevisionOrResourceNotFound), errors.Is(err, jobs.ErrNotFound):
				s.writeError(w, r, errNotFound)
			case errors.Is(err, jobs.ErrInvalidArgument):
				s.writeError(w, r, badRequest("invalid_native_search", err.Error()))
			default:
				s.profileApplyError(w, r, err)
			}
			return
		}
		s.writeJSON(w, r, http.StatusOK, out)
		return
	}

	// Stored-vector fallback via NativeSimilarity when no query/rerank executor is wired.
	if req.Mode != "stored_vector" || (req.Rerank != nil && req.Rerank.Enabled != nil && *req.Rerank.Enabled) {
		s.writeError(w, r, newError(http.StatusServiceUnavailable, "search_executor_unavailable", "query inference or rerank executor is not configured"))
		return
	}
	simReq := federation.NativeSimilarityRequest{
		ResourceID: req.ProfileResourceID,
		RevisionID: req.ProfileRevisionID,
		Role:       req.Representation,
		TopK:       min(req.TopK, 20),
	}
	sim, err := s.st.NativeSimilarity(r.Context(), owner, req.PostID, simReq, secrets.New(raw))
	if err != nil {
		switch {
		case errors.Is(err, federation.ErrNativeVectorMissing):
			s.writeError(w, r, newError(http.StatusUnprocessableEntity, "native_vector_missing", "no current vector for the selected Profile revision and role"))
		case errors.Is(err, federation.ErrRevisionOrResourceNotFound), errors.Is(err, jobs.ErrNotFound):
			s.writeError(w, r, errNotFound)
		default:
			s.profileApplyError(w, r, err)
		}
		return
	}
	hits := make([]federation.CoreSearchHit, 0, len(sim.Hits))
	for _, h := range sim.Hits {
		hits = append(hits, federation.CoreSearchHit{
			PostID:                    h.PostID,
			RetrievalDistance:         h.Distance,
			ProducerProfileResourceID: sim.ResourceID,
			ProducerProfileRevisionID: sim.RevisionID,
		})
	}
	status := "succeeded"
	if len(hits) == 0 {
		status = "empty"
	}
	s.writeJSON(w, r, http.StatusOK, federation.CoreSearchResult{
		SearchMode:            "stored_vector",
		QueryRepresentation:   req.Representation,
		ProfileResourceID:     req.ProfileResourceID,
		ProfileRevisionID:     req.ProfileRevisionID,
		VectorSpaceCompatible: true,
		Complete:              sim.Complete,
		Stages: federation.CoreSearchStageMetrics{
			QueryEmbeddingStatus: "not_used",
			RetrievalStatus:      status,
			RerankStatus:         "disabled",
			CandidatesScanned:    len(hits),
			CandidatesAuthorized: len(hits),
		},
		Hits: hits,
	})
}

func (s *Server) nativeGraph(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if s.opts.AuthMode != federation.AuthModeIntegrated || s.opts.CoreTokenVerifier == nil || (s.st.NativeGraph == nil && s.st.NativeSimilarity == nil) {
		s.writeError(w, r, errNotEnabled)
		return
	}
	if !slices.Contains(p.scopes, "backend.jobs.read") && !slices.Contains(p.scopes, "backend.jobs.write") {
		s.writeError(w, r, errForbidden)
		return
	}
	if r.URL.RawQuery != "" {
		s.writeError(w, r, badRequest("invalid_native_graph", "query parameters are not allowed"))
		return
	}
	var req federation.NativeGraphRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	if req.Validate() != nil {
		s.writeError(w, r, badRequest("invalid_native_graph", "valid profile_resource_id, profile_revision_id, representation, seed_post_id, and top_k 1..20 required"))
		return
	}
	values := r.Header.Values("X-Core-Delegation-Token")
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		s.writeError(w, r, errUnauthorized)
		return
	}
	raw := strings.TrimSpace(values[0])
	claims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), raw)
	if err != nil {
		s.profileApplyError(w, r, err)
		return
	}
	owner, err := claims.PrincipalKey()
	if err != nil || owner != p.name || !claims.HasScope("core.registry.use") || !claims.HasScope("core.library.read") {
		s.writeError(w, r, errForbidden)
		return
	}
	if s.st.NativeGraph != nil {
		out, err := s.st.NativeGraph(r.Context(), owner, req, secrets.New(raw))
		if err != nil {
			s.profileApplyError(w, r, err)
			return
		}
		s.writeJSON(w, r, http.StatusOK, out)
		return
	}
	sim, err := s.st.NativeSimilarity(r.Context(), owner, req.SeedPostID, federation.NativeSimilarityRequest{
		ResourceID: req.ProfileResourceID,
		RevisionID: req.ProfileRevisionID,
		Role:       req.Representation,
		TopK:       req.TopK,
	}, secrets.New(raw))
	if err != nil {
		switch {
		case errors.Is(err, federation.ErrNativeVectorMissing):
			s.writeError(w, r, newError(http.StatusUnprocessableEntity, "native_vector_missing", "no current vector for the selected Profile revision and role"))
		case errors.Is(err, federation.ErrRevisionOrResourceNotFound), errors.Is(err, jobs.ErrNotFound):
			s.writeError(w, r, errNotFound)
		default:
			s.profileApplyError(w, r, err)
		}
		return
	}
	s.writeJSON(w, r, http.StatusOK, aiwire.BuildNativeGraph(sim))
}
