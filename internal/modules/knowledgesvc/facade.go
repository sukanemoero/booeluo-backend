// Package knowledgesvc composes the retrieval, semantic and graph module
// services into the single facade the HTTP API consumes
// (api.KnowledgeService).
package knowledgesvc

import (
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/retrieval"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

// Aliases give the embedded services distinct field names.
type (
	Retrieval = retrieval.Service
	Semantic  = semantic.Service
	Graph     = graph.Service
)

// Facade embeds the three module services (their method sets are
// disjoint).
type Facade struct {
	*Retrieval
	*Semantic
	*Graph
}

// New returns the facade.
func New(r *retrieval.Service, s *semantic.Service, g *graph.Service) *Facade {
	return &Facade{Retrieval: r, Semantic: s, Graph: g}
}
