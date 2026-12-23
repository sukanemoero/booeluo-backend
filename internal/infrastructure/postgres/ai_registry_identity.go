package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// AIExecutionIdentity is the registry provenance of an existing physical
// provider profile. It carries no credential, endpoint or mutable default.
type AIExecutionIdentity struct {
	Profile    airegistry.Ref
	Model      airegistry.Ref
	Connection airegistry.Ref
	ExecutionID string
	Binding string
	Space string
}

// AIRegistryIdentityStore provides the initial exact-version read path.
// It is deliberately not an admission authority or provider client factory.
type AIRegistryIdentityStore struct {
	pool *pgxpool.Pool
}

func NewAIRegistryIdentityStore(pool *pgxpool.Pool) *AIRegistryIdentityStore {
	return &AIRegistryIdentityStore{pool: pool}
}

// GetExecutionIdentity uses an immutable physical profile ID. A missing
// mapping is not permission to substitute a default or another revision.
// Legacy profiles can remain unmapped until explicitly imported.
func (s *AIRegistryIdentityStore) GetExecutionIdentity(ctx context.Context, executionID string) (AIExecutionIdentity, error) {
	if !jobs.ValidProfileID(executionID) {
		return AIExecutionIdentity{}, fmt.Errorf("%w: invalid execution profile ID", jobs.ErrInvalidArgument)
	}
	var v AIExecutionIdentity
	err := s.pool.QueryRow(ctx, `
		SELECT p.profile_id, p.revision, p.model_id, p.model_revision,
		       m.connection_id, m.connection_revision,
		       p.execution_profile_id, p.binding, coalesce(p.space_id, '')
		FROM ai_registry_profile_versions p
		JOIN ai_registry_model_versions m
		  ON m.model_id = p.model_id AND m.revision = p.model_revision
		WHERE p.execution_profile_id = $1`, executionID).
		Scan(&v.Profile.ID, &v.Profile.Revision, &v.Model.ID, &v.Model.Revision,
			&v.Connection.ID, &v.Connection.Revision, &v.ExecutionID, &v.Binding, &v.Space)
	if errors.Is(err, pgx.ErrNoRows) {
		return AIExecutionIdentity{}, fmt.Errorf("%w: no registry identity for execution profile", jobs.ErrNotFound)
	}
	if err != nil {
		return AIExecutionIdentity{}, fmt.Errorf("postgres: read AI execution identity: %w", err)
	}
	return v, nil
}
