package api

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

type duplicateGroupStore interface {
	DuplicateGroups(ctx context.Context, v knowledge.Viewer, instance, after string, fetch int) ([]views.DuplicateGroup, error)
	ResolveDuplicateGroup(ctx context.Context, v knowledge.Viewer, instance, id, version string, resolution views.DuplicateResolution) error
}

func (s *Server) duplicateGroupsStore() (duplicateGroupStore, bool) {
	st, ok := s.st.AssetDetails.(duplicateGroupStore)
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		_, native := s.st.AssetDetails.(nativeDuplicateReader)
		_, core := s.st.NativeMediaSource.(duplicateCore)
		return st, ok && native && core && s.opts.CoreTokenVerifier != nil
	}
	return st, ok && s.st.Media != nil && s.st.Booru != nil
}

type nativeDuplicateReader interface {
	NativeDuplicateSources(context.Context, string) (map[int64]federation.NativeMediaLink, error)
	DuplicateProfilePins(context.Context, string, []string) ([][2]int64, error)
	NativeDuplicateGroups(context.Context, string, []string, []string, string, int) ([]views.DuplicateGroup, error)
	ResolveNativeDuplicateGroup(context.Context, string, []string, []string, string, string, views.DuplicateResolution) error
}

type duplicateCore interface {
	attentionCore
	ReadRuntimeContext(context.Context, int64, int64, secrets.Secret) (federation.RuntimeContext, error)
}

// Authorize source descriptors before computing any counts or distances.
// The Core runtime-context endpoint independently enforces registry.use.
func (s *Server) nativeDuplicateScope(w http.ResponseWriter, r *http.Request, p *principal, st nativeDuplicateReader) ([]string, []string, bool) {
	token, canUseProfiles, ok := s.libraryCoreToken(w, r, p)
	if !ok {
		return nil, nil, false
	}
	ctx := r.Context()
	local, err := st.NativeDuplicateSources(ctx, p.name)
	if err != nil {
		s.storeError(w, r, "duplicate sources", err)
		return nil, nil, false
	}
	core := s.st.NativeMediaSource.(duplicateCore)
	ids, err := authorizedAttentionAssets(ctx, core, token, local)
	if err != nil {
		s.profileApplyError(w, r, err)
		return nil, nil, false
	}
	if !canUseProfiles || len(ids) < 2 {
		return ids, nil, true
	}
	pins, err := st.DuplicateProfilePins(ctx, p.name, ids)
	if err != nil {
		s.storeError(w, r, "duplicate profiles", err)
		return nil, nil, false
	}
	// Fail closed on excessive work instead of returning a partial page.
	if len(pins) > 16 || (len(pins) > 0 && len(ids) > 1024) {
		s.writeError(w, r, newError(503, "duplicate_scan_limit", "native comparison exceeds the scan budget"))
		return nil, nil, false
	}
	var profiles []string
	for _, pin := range pins {
		graph, err := core.ReadRuntimeContext(ctx, pin[0], pin[1], token)
		if errors.Is(err, federation.ErrForbidden) || errors.Is(err, federation.ErrRevisionChanged) {
			continue
		}
		if err != nil {
			s.profileApplyError(w, r, err)
			return nil, nil, false
		}
		if graph.Validate(pin[0], pin[1]) != nil {
			s.profileApplyError(w, r, federation.ErrInvalidSnapshot)
			return nil, nil, false
		}
		binding, err := aiwire.CompileCoreRuntimeBinding(graph, jobs.BindingEmbedding)
		if err == nil && binding.Space != nil {
			profiles = append(profiles, binding.Space.ID)
		}
	}
	return ids, profiles, true
}

var duplicateVersionRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type duplicateGroupPage struct {
	Items []views.DuplicateGroup `json:"items"`
	Next  *string                `json:"next"`
}

type duplicateGroupDecision struct {
	Version    string                    `json:"version"`
	Resolution views.DuplicateResolution `json:"resolution"`
}

type duplicateGroupDecisionResult struct {
	ID         string                    `json:"id"`
	Resolution views.DuplicateResolution `json:"resolution"`
}

func (s *Server) listDuplicateGroups(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if !libraryReadAllowed(p) {
		s.writeError(w, r, errForbidden)
		return
	}
	st, ok := s.duplicateGroupsStore()
	if !ok {
		s.writeError(w, r, errNotEnabled)
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "cursor", "limit")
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
	v := viewer(p)
	instance := ""
	if s.opts.AuthMode != federation.AuthModeIntegrated {
		instance = string(s.st.Booru.Instance())
	}
	scope := libraryCursorScope(p, "duplicate-groups", instance)
	after, _, e := readLibraryCursor(q, scope, false)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	var groups []views.DuplicateGroup
	var err error
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		native := st.(nativeDuplicateReader)
		ids, profiles, ok := s.nativeDuplicateScope(w, r, p, native)
		if !ok {
			return
		}
		groups, err = native.NativeDuplicateGroups(r.Context(), p.name, ids, profiles, after, limit+1)
	} else {
		groups, err = st.DuplicateGroups(r.Context(), v, instance, after, limit+1)
	}
	if err != nil {
		s.storeError(w, r, "duplicate groups", err)
		return
	}
	out := duplicateGroupPage{Items: groups}
	if groups == nil {
		out.Items = []views.DuplicateGroup{}
	}
	if len(groups) > limit {
		out.Items = groups[:limit]
		out.Next = libraryCursor(scope, out.Items[limit-1].ID, 0)
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

func (s *Server) resolveDuplicateGroup(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if p.dynamic && !slices.Contains(p.scopes, "backend.jobs.write") {
		s.writeError(w, r, errForbidden)
		return
	}
	st, ok := s.duplicateGroupsStore()
	if !ok {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	if r.URL.RawQuery != "" {
		s.writeError(w, r, badRequest("invalid_parameter", "this endpoint takes no query parameters"))
		return
	}
	var body duplicateGroupDecision
	if e := s.decodeJSON(w, r, &body); e != nil {
		s.writeError(w, r, e)
		return
	}
	if !duplicateVersionRE.MatchString(body.Version) || !body.Resolution.Valid() {
		s.writeError(w, r, badRequest("invalid_resolution", "a version and keep_all, versions or dismiss are required"))
		return
	}
	var err error
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		native := st.(nativeDuplicateReader)
		ids, profiles, ok := s.nativeDuplicateScope(w, r, p, native)
		if !ok {
			return
		}
		err = native.ResolveNativeDuplicateGroup(r.Context(), p.name, ids, profiles, id, body.Version, body.Resolution)
	} else {
		err = st.ResolveDuplicateGroup(r.Context(), viewer(p), string(s.st.Booru.Instance()), id, body.Version, body.Resolution)
	}
	if err != nil {
		s.knowledgeError(w, r, "duplicate group resolution", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, duplicateGroupDecisionResult{ID: id, Resolution: body.Resolution})
}
