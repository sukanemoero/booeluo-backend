package api

// S7b search catalog: GET /v1/search/spaces lists the registered vector
// spaces, their member profiles (role and input scopes) and the rerank
// profiles, so a client can name a verified space/profile pairing without
// guessing identifiers. Identity fields only (no endpoint, credential or
// provider configuration); the routes are client routes because every
// search request names these IDs anyway.

import (
	"context"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// SearchCatalogStore reads the search catalog (postgres.ViewStore).
type SearchCatalogStore interface {
	SearchCatalog(ctx context.Context) (views.SearchCatalog, error)
}

var catalogRouteTable = []routeSpec{
	{http.MethodGet, "/v1/search/spaces", authClient, false, (*Server).searchSpaces},
}

func (s *Server) searchSpaces(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.Catalog == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	if !s.knowledgeOn(w, r) {
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	c, err := s.st.Catalog.SearchCatalog(r.Context())
	if err != nil {
		s.storeError(w, r, "search catalog", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, c)
}
