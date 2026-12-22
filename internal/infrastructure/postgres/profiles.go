package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// ProfileStore persists immutable provider profiles.
type ProfileStore struct {
	pool *pgxpool.Pool
}

// NewProfileStore returns a ProfileStore using pool.
func NewProfileStore(pool *pgxpool.Pool) *ProfileStore { return &ProfileStore{pool: pool} }

// Register inserts p. Re-registering an identical profile (same fingerprint)
// is a no-op returning created=false; a different profile under an existing
// ID returns jobs.ErrConflict. Rows are never updated.
func (s *ProfileStore) Register(ctx context.Context, p jobs.Profile) (created bool, err error) {
	return registerProfile(ctx, s.pool, p)
}

type profileRegistrar interface {
	queryRower
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func registerProfile(ctx context.Context, q profileRegistrar, p jobs.Profile) (created bool, err error) {
	if err := p.Validate(); err != nil {
		return false, err
	}
	fp := p.Fingerprint()
	// dimension is NULL for non-embedding capabilities; connection,
	// contract_version and params are NULL when unset (migration 0012).
	tag, err := q.Exec(ctx, `
		INSERT INTO provider_profiles
		    (id, capability, provider, model, model_revision, dimension, preprocessing_fingerprint, fingerprint,
		     connection, contract_version, params)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, 0), $7, $8, NULLIF($9, ''), NULLIF($10, ''), NULLIF($11, ''))
		ON CONFLICT (id) DO NOTHING`,
		p.ID, p.Capability, p.Provider, p.Model, p.ModelRevision, p.Dimension, p.PreprocessingFingerprint, fp[:],
		p.Connection, p.ContractVersion, p.Params)
	if err != nil {
		return false, fmt.Errorf("postgres: insert profile: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	var existing []byte
	if err := q.QueryRow(ctx, "SELECT fingerprint FROM provider_profiles WHERE id = $1", p.ID).Scan(&existing); err != nil {
		return false, wrapNotFound(err, "profile")
	}
	if string(existing) != string(fp[:]) {
		return false, fmt.Errorf("%w: profile %q already exists with a different definition", jobs.ErrConflict, p.ID)
	}
	return false, nil
}

// Get returns a profile by ID.
func (s *ProfileStore) Get(ctx context.Context, id string) (jobs.Profile, error) {
	return getProfile(ctx, s.pool, id)
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getProfile(ctx context.Context, q queryRower, id string) (jobs.Profile, error) {
	var p jobs.Profile
	err := q.QueryRow(ctx, `
		SELECT id, capability, provider, model, model_revision, coalesce(dimension, 0), preprocessing_fingerprint,
		       coalesce(connection, ''), coalesce(contract_version, ''), coalesce(params, '')
		FROM provider_profiles WHERE id = $1`, id).
		Scan(&p.ID, &p.Capability, &p.Provider, &p.Model, &p.ModelRevision, &p.Dimension, &p.PreprocessingFingerprint,
			&p.Connection, &p.ContractVersion, &p.Params)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Profile{}, fmt.Errorf("%w: profile %q", jobs.ErrNotFound, id)
	}
	return p, err
}
