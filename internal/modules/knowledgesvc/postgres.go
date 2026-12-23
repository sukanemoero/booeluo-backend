package knowledgesvc

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
	"github.com/sukanemoero/booeluo-backend/internal/modules/retrieval"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

// retrievalStore and graphStore combine the PostgreSQL adapters each
// module needs.
type retrievalStore struct {
	*postgres.VectorStore
	*postgres.RetrievalStore
}

type graphStore struct {
	*postgres.VectorStore
	*postgres.GraphStore
}

// Ports are the provider-side dependencies (nil allowed: text queries
// then report capability_unavailable and reranks fall back or fail as
// requested).
type Ports struct {
	QueryEmbedder retrieval.QueryEmbedder
	Reranker      rerank.Reranker
}

// NewPostgres wires the facade over one Processing database pool.
func NewPostgres(pool *pgxpool.Pool, ports Ports, policy semantic.Policy, gopts graph.Options) (*Facade, error) {
	vs := postgres.NewVectorStore(pool)
	sem, err := semantic.New(postgres.NewSemanticStore(pool), policy)
	if err != nil {
		return nil, err
	}
	return New(
		retrieval.New(retrievalStore{vs, postgres.NewRetrievalStore(pool)}, ports.QueryEmbedder, ports.Reranker),
		sem,
		graph.New(graphStore{vs, postgres.NewGraphStore(pool)}, gopts),
	), nil
}

// NewGraphService returns the graph service over pool (similarity
// generations, neighborhoods, Atlas), for the index step.
func NewGraphService(pool *pgxpool.Pool, gopts graph.Options) *graph.Service {
	return graph.New(graphStore{postgres.NewVectorStore(pool), postgres.NewGraphStore(pool)}, gopts)
}

// NewSemanticService returns the semantic service over pool, for the
// snapshot step.
func NewSemanticService(pool *pgxpool.Pool, policy semantic.Policy) (*semantic.Service, error) {
	return semantic.New(postgres.NewSemanticStore(pool), policy)
}
