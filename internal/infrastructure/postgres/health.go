package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Health check names and codes of the PostgreSQL adapter.
const (
	CheckPostgres = "postgres"
	CheckSchema   = "schema"
	CheckProfile  = "profile"

	CodeSchemaMissing   = "schema_missing"
	CodePgvectorMissing = "pgvector_missing"
	CodeProfileMissing  = "profile_missing"
	CodeProfileMismatch = "profile_mismatch"
)

// NewDatabaseCheck returns the "postgres" checker: the database answers a
// ping (database_unavailable otherwise).
func NewDatabaseCheck(pool *pgxpool.Pool) health.Checker {
	return health.CheckFunc(CheckPostgres, func(ctx context.Context) health.Result {
		if err := pool.Ping(ctx); err != nil {
			return health.Failing(health.CodeDatabaseUnavailable, err)
		}
		return health.OK()
	})
}

// NewSchemaCheck returns the "schema" checker: the configured schema
// (postgres.schema; must be valid, see NewMigrator) exists and is the connection's
// current schema (schema_missing otherwise), every migration of this binary
// is applied there with a matching checksum (schema_not_ready) and the
// pgvector extension is installed (pgvector_missing). An unreachable
// database is database_unavailable.
func NewSchemaCheck(pool *pgxpool.Pool, schema string) (health.Checker, error) {
	m, err := NewMigrator(pool, schema, nil)
	if err != nil {
		return nil, err
	}
	return health.CheckFunc(CheckSchema, func(ctx context.Context) health.Result {
		if err := m.Verify(ctx); err != nil {
			return health.Failing(schemaErrorCode(err), err)
		}
		var ok bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')").Scan(&ok); err != nil {
			return health.Failing(health.CodeDatabaseUnavailable, err)
		}
		if !ok {
			return health.Failing(CodePgvectorMissing, errors.New("pgvector extension is not installed"))
		}
		return health.OK()
	}), nil
}

// NewProfileCheck returns the "profile" checker: the provider profile want
// is registered with exactly the same definition (profile_missing or
// profile_mismatch otherwise).
func NewProfileCheck(profiles *ProfileStore, want jobs.Profile) health.Checker {
	return health.CheckFunc(CheckProfile, func(ctx context.Context) health.Result {
		got, err := profiles.Get(ctx, want.ID)
		switch {
		case errors.Is(err, jobs.ErrNotFound):
			return health.Failing(CodeProfileMissing, fmt.Errorf("provider profile %q is not registered", want.ID))
		case err != nil:
			return health.Failing(health.CodeDatabaseUnavailable, err)
		case got.Fingerprint() != want.Fingerprint():
			return health.Failing(CodeProfileMismatch, fmt.Errorf("registered provider profile %q differs from the pinned one", want.ID))
		}
		return health.OK()
	})
}

// schemaErrorCode maps a Migrator.Verify error to a health code.
func schemaErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrSchemaMissing):
		return CodeSchemaMissing
	case errors.Is(err, ErrSchemaNotMigrated), errors.Is(err, ErrSchemaIncompatible):
		return health.CodeSchemaNotReady
	}
	return health.CodeDatabaseUnavailable
}
