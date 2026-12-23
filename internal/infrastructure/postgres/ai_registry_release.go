package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// CandidateRelease is a server-validated, non-active snapshot of exact
// registry identities. Endpoint, contract and authorization validation
// remains the caller's responsibility; sealing does not grant permission
// to execute a profile. No field contains credentials or provider payloads.
type CandidateRelease struct {
	Actor      string
	Profiles   []ReleaseProfile
	Strategies []ReleaseStrategy
	Bindings   []ReleaseBinding
}

type ReleaseProfile struct {
	Profile  airegistry.Ref
	Binding  string
	Priority int
}

type ReleaseStrategy struct {
	Strategy airegistry.Ref
	Binding  string
	Primary  airegistry.Ref
}

type ReleaseBinding struct {
	Binding   string
	Default   airegistry.Selection
	AutoFirst bool
}

// Candidate limits are admission bounds for this repository, not measured
// runtime pool defaults. Paginated catalog registration is independent.
const maxCandidateMembers = 4096

type AIRegistryReleaseStore struct {
	pool *pgxpool.Pool
}

func NewAIRegistryReleaseStore(pool *pgxpool.Pool) *AIRegistryReleaseStore {
	return &AIRegistryReleaseStore{pool: pool}
}

func validateCandidateRelease(r CandidateRelease) error {
	if strings.TrimSpace(r.Actor) == "" || len(r.Actor) > 128 ||
		len(r.Profiles) > maxCandidateMembers || len(r.Strategies) > maxCandidateMembers ||
		len(r.Bindings) > 11 {
		return fmt.Errorf("%w: invalid AI candidate release bounds", jobs.ErrInvalidArgument)
	}
	profiles := make(map[string]ReleaseProfile, len(r.Profiles))
	for _, p := range r.Profiles {
		if !p.Profile.Valid() || p.Binding == "" || p.Priority < 0 || p.Priority > 1000000 {
			return fmt.Errorf("%w: invalid AI release profile", jobs.ErrInvalidArgument)
		}
		if _, ok := profiles[p.Profile.ID]; ok {
			return fmt.Errorf("%w: duplicate logical profile in release", jobs.ErrConflict)
		}
		profiles[p.Profile.ID] = p
	}
	strategies := make(map[string]ReleaseStrategy, len(r.Strategies))
	for _, s := range r.Strategies {
		if !s.Strategy.Valid() || !s.Primary.Valid() || s.Binding == "" {
			return fmt.Errorf("%w: invalid AI release strategy", jobs.ErrInvalidArgument)
		}
		p, ok := profiles[s.Primary.ID]
		if !ok || p.Profile != s.Primary || p.Binding != s.Binding {
			return fmt.Errorf("%w: strategy primary absent from release or incompatible", jobs.ErrInvalidArgument)
		}
		if _, ok := strategies[s.Strategy.ID]; ok {
			return fmt.Errorf("%w: duplicate logical strategy in release", jobs.ErrConflict)
		}
		strategies[s.Strategy.ID] = s
	}
	bindings := make(map[string]bool, len(r.Bindings))
	for _, b := range r.Bindings {
		if b.Binding == "" || (b.Default.Profile != nil && b.Default.Strategy != nil) {
			return fmt.Errorf("%w: conflicting AI release binding", jobs.ErrInvalidArgument)
		}
		if bindings[b.Binding] {
			return fmt.Errorf("%w: duplicate AI release binding", jobs.ErrConflict)
		}
		bindings[b.Binding] = true
		if ref := b.Default.Profile; ref != nil {
			p, ok := profiles[ref.ID]
			if !ok || p.Profile != *ref || p.Binding != b.Binding {
				return fmt.Errorf("%w: default profile absent from release or incompatible", jobs.ErrInvalidArgument)
			}
		}
		if ref := b.Default.Strategy; ref != nil {
			s, ok := strategies[ref.ID]
			if !ok || s.Strategy != *ref || s.Binding != b.Binding {
				return fmt.Errorf("%w: default strategy absent from release or incompatible", jobs.ErrInvalidArgument)
			}
		}
	}
	return nil
}

func nullableRegistryRef(ref *airegistry.Ref) (any, any) {
	if ref == nil {
		return nil, nil
	}
	return ref.ID, ref.Revision
}

// CreateCandidate atomically stores and seals a candidate release. It does
// not change an active pointer, modify jobs, or call a provider. A failed
// insert rolls back the entire candidate; identity sequence gaps are fine.
func (s *AIRegistryReleaseStore) CreateCandidate(ctx context.Context, r CandidateRelease) (int64, error) {
	if err := validateCandidateRelease(r); err != nil {
		return 0, err
	}
	var revision int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		revision, err = createCandidateTx(ctx, tx, r)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("postgres: create AI candidate release: %w", err)
	}
	return revision, nil
}

func createCandidateTx(ctx context.Context, tx pgx.Tx, r CandidateRelease) (int64, error) {
	var revision int64
	if err := tx.QueryRow(ctx, "INSERT INTO ai_registry_releases (actor) VALUES ($1) RETURNING revision", r.Actor).Scan(&revision); err != nil {
		return 0, err
	}
	for _, p := range r.Profiles {
		if _, err := tx.Exec(ctx,
			"INSERT INTO ai_registry_release_profiles (release_revision, profile_id, profile_revision, binding, priority) VALUES ($1,$2,$3,$4,$5)",
			revision, p.Profile.ID, p.Profile.Revision, p.Binding, p.Priority); err != nil {
			return 0, err
		}
	}
	for _, v := range r.Strategies {
		if _, err := tx.Exec(ctx,
			"INSERT INTO ai_registry_release_strategies (release_revision, strategy_id, strategy_revision, binding, primary_profile_id, primary_profile_revision) VALUES ($1,$2,$3,$4,$5,$6)",
			revision, v.Strategy.ID, v.Strategy.Revision, v.Binding, v.Primary.ID, v.Primary.Revision); err != nil {
			return 0, err
		}
	}
	for _, b := range r.Bindings {
		pid, prev := nullableRegistryRef(b.Default.Profile)
		sid, srev := nullableRegistryRef(b.Default.Strategy)
		if _, err := tx.Exec(ctx,
			"INSERT INTO ai_registry_release_bindings (release_revision, binding, profile_id, profile_revision, strategy_id, strategy_revision, auto_first) VALUES ($1,$2,$3,$4,$5,$6,$7)",
			revision, b.Binding, pid, prev, sid, srev, b.AutoFirst); err != nil {
			return 0, err
		}
	}
	_, err := tx.Exec(ctx, "UPDATE ai_registry_releases SET sealed = true WHERE revision = $1", revision)
	return revision, err
}
