package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

type charactersReader interface {
	CharactersEnabled() bool
	Characters(context.Context, knowledge.Viewer, knowledge.CharacterQuery) ([]knowledge.Character, error)
	CharacterDetail(context.Context, knowledge.Viewer, knowledge.CharacterQuery) (knowledge.Character, []knowledge.Character, []knowledge.CharacterImage, error)
}

func (s *Server) charactersEnabled() bool {
	st, ok := s.st.Knowledge.(charactersReader)
	// Native vectors are not confirmed character evidence. A configured
	// legacy browser must not expose that graph to federated subjects.
	return ok && s.opts.AuthMode != federation.AuthModeIntegrated && s.st.Booru != nil && st.CharactersEnabled()
}

func (s *Server) readCharacters(w http.ResponseWriter, r *http.Request, p *principal, detail bool) {
	w.Header().Set("Cache-Control", "no-store")
	if !libraryReadAllowed(p) {
		s.writeError(w, r, errForbidden)
		return
	}
	if !s.charactersEnabled() {
		s.writeError(w, r, errNotEnabled)
		return
	}
	params, e := parseQuery(r)
	if e == nil && detail {
		e = onlyParams(params, "with", "cursor", "limit")
	} else if e == nil {
		e = onlyParams(params, "q", "cursor", "limit")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	limit, e := libraryPageLimit(params)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	q := knowledge.CharacterQuery{Limit: limit, LegacyInstance: string(s.st.Booru.Instance())}
	route := "characters"
	if detail {
		route = "character-images"
		q.ID = strings.ToLower(r.PathValue("id"))
		if !uuidRe.MatchString(q.ID) {
			s.writeError(w, r, errNotFound)
			return
		}
		q.With = strings.ToLower(params.Get("with"))
		if params.Has("with") && !uuidRe.MatchString(q.With) {
			s.writeError(w, r, badRequest("invalid_parameter", "with must be a character UUID"))
			return
		}
	} else {
		search := params.Get("q")
		if !utf8.ValidString(search) || utf8.RuneCountInString(search) > 256 || strings.IndexFunc(search, unicode.IsControl) >= 0 {
			s.writeError(w, r, badRequest("invalid_parameter", "q must be valid search text of at most 256 characters"))
			return
		}
		q.Search = strings.TrimSpace(search)
	}
	scope := libraryCursorScope(p, route, q.LegacyInstance, q.Search, q.ID, q.With)
	q.After, _, e = readLibraryCursor(params, scope, false)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	st := s.st.Knowledge.(charactersReader)
	if detail {
		s.writeCharacterDetail(w, r, st, viewer(p), q, scope)
		return
	}
	items, err := st.Characters(r.Context(), viewer(p), q)
	if err != nil {
		s.knowledgeError(w, r, "list characters", err)
		return
	}
	var next *string
	if len(items) > limit {
		items = items[:limit]
		next = libraryCursor(scope, items[limit-1].ID, 0)
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		Items []knowledge.Character `json:"items"`
		Next  *string               `json:"next"`
	}{append([]knowledge.Character{}, items...), next})
}

func (s *Server) listCharacters(w http.ResponseWriter, r *http.Request, p *principal) {
	s.readCharacters(w, r, p, false)
}

func (s *Server) getCharacter(w http.ResponseWriter, r *http.Request, p *principal) {
	s.readCharacters(w, r, p, true)
}

func (s *Server) writeCharacterDetail(w http.ResponseWriter, r *http.Request, st charactersReader, v knowledge.Viewer, q knowledge.CharacterQuery, scope string) {
	center, related, images, err := st.CharacterDetail(r.Context(), v, q)
	if errors.Is(err, jobs.ErrNotFound) {
		s.writeError(w, r, errNotFound)
		return
	}
	if err != nil {
		s.knowledgeError(w, r, "get character", err)
		return
	}
	var next *string
	if len(images) > q.Limit {
		images = images[:q.Limit]
		next = libraryCursor(scope, images[q.Limit-1].AssetID, 0)
	}
	type imagePage struct {
		Items []knowledge.CharacterImage `json:"items"`
		Next  *string                    `json:"next"`
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		knowledge.Character
		Related []knowledge.Character `json:"related"`
		Images  imagePage             `json:"images"`
	}{center, append([]knowledge.Character{}, related...), imagePage{append([]knowledge.CharacterImage{}, images...), next}})
}
