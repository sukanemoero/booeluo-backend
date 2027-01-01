package api

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

const maxSafePostID = 1<<53 - 1

type jobAttentionStore interface {
	JobAttention(context.Context, jobs.AttentionQuery) ([]jobs.AttentionImage, int64, error)
	AttentionNativeSources(context.Context, jobs.AttentionQuery) (map[int64]federation.NativeMediaLink, error)
}

type attentionCore interface {
	ReadNativeMediaSources(context.Context, []int64, secrets.Secret) (map[int64]federation.NativeMediaSource, error)
}

func (s *Server) jobAttentionEnabled() bool {
	if _, ok := s.st.Jobs.(jobAttentionStore); !ok {
		return false
	}
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		_, batch := s.st.NativeMediaSource.(attentionCore)
		return batch && s.opts.CoreTokenVerifier != nil
	}
	return true
}

func (s *Server) jobAttention(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if !libraryReadAllowed(p) {
		s.writeError(w, r, errForbidden)
		return
	}
	if !s.jobAttentionEnabled() {
		s.writeError(w, r, errNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "post_id", "reason", "cursor", "limit")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	limit, e := libraryPageLimit(q)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	aq := jobs.AttentionQuery{Principal: p.name, Admin: p.admin, Limit: limit, Native: s.opts.AuthMode == federation.AuthModeIntegrated}
	if s.st.Booru != nil && !aq.Native {
		aq.LegacyInstance = string(s.st.Booru.Instance())
	}
	if q.Has("post_id") {
		id, err := strconv.ParseInt(q.Get("post_id"), 10, 64)
		if err != nil || id < 1 || id > maxSafePostID || strconv.FormatInt(id, 10) != q.Get("post_id") {
			s.writeError(w, r, badRequest("invalid_parameter", "post_id must be a positive safe integer"))
			return
		}
		aq.PostID = id
	}
	if q.Has("reason") {
		aq.Reason = jobs.AttentionReason(q.Get("reason"))
		if !aq.Reason.Valid() {
			s.writeError(w, r, badRequest("invalid_parameter", "reason must be uncertain, approval or retryable"))
			return
		}
	}
	scope := libraryCursorScope(p, "job-attention", strconv.FormatBool(aq.Native), aq.LegacyInstance, strconv.FormatInt(aq.PostID, 10), string(aq.Reason))
	aq.AfterAssetID, aq.AfterRevision, e = readLibraryCursor(q, scope, true)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	st := s.st.Jobs.(jobAttentionStore)
	if aq.Native {
		token, _, ok := s.libraryCoreToken(w, r, p)
		if !ok {
			return
		}
		local, err := st.AttentionNativeSources(r.Context(), aq)
		if err != nil {
			s.storeError(w, r, "read native attention sources", err)
			return
		}
		aq.NativeAssetIDs, err = authorizedAttentionAssets(r.Context(), s.st.NativeMediaSource.(attentionCore), token, local)
		if err != nil {
			s.profileApplyError(w, r, err)
			return
		}
	}
	items, total, err := st.JobAttention(r.Context(), aq)
	if err != nil {
		s.storeError(w, r, "list job attention", err)
		return
	}
	var next *string
	if len(items) > limit {
		items = items[:limit]
		last := items[limit-1]
		next = libraryCursor(scope, last.AssetID, last.Revision)
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		Items       []jobs.AttentionImage `json:"items"`
		Next        *string               `json:"next"`
		TotalImages int64                 `json:"total_images"`
	}{append([]jobs.AttentionImage{}, items...), next, total})
}

func (s *Server) libraryCoreToken(w http.ResponseWriter, r *http.Request, p *principal) (secrets.Secret, bool, bool) {
	values := r.Header.Values("X-Core-Delegation-Token")
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		s.writeError(w, r, errUnauthorized)
		return secrets.Secret{}, false, false
	}
	raw := strings.TrimSpace(values[0])
	claims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), raw)
	if err != nil {
		s.profileApplyError(w, r, err)
		return secrets.Secret{}, false, false
	}
	owner, err := claims.PrincipalKey()
	if err != nil || owner != p.name || !claims.HasScope("core.library.read") {
		s.writeError(w, r, errForbidden)
		return secrets.Secret{}, false, false
	}
	return secrets.New(raw), claims.HasScope("core.registry.use"), true
}

func authorizedAttentionAssets(ctx context.Context, core attentionCore, token secrets.Secret, local map[int64]federation.NativeMediaLink) ([]string, error) {
	ids := make([]int64, 0, len(local))
	for id := range local {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var authorized []string
	for batch := range slices.Chunk(ids, 64) {
		fresh, err := core.ReadNativeMediaSources(ctx, batch, token)
		if err != nil {
			return nil, err
		}
		for _, id := range batch {
			link := local[id]
			if src, ok := fresh[id]; ok && src.Same(link.Source) {
				authorized = append(authorized, link.AssetID)
			}
		}
	}
	return authorized, nil
}
