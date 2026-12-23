package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Read-side primitives used by the API role: job listing, asset lookup by
// registration key, effective results, active leases, metrics statistics
// and readiness. None of them changes durable state.

// MaxJobPage bounds one JobStore.List page (jobs.MaxJobListLimit).
const MaxJobPage = jobs.MaxJobListLimit

// MaxWorkerList bounds StatusStore.ActiveWorkers.
const MaxWorkerList = 1000

// List returns one page of jobs, newest first (created_at DESC, id DESC),
// optionally restricted to a principal and an aggregate state, continuing
// strictly after q.After. The keyset is stable: a job never moves between
// pages. A job committed concurrently with an older created_at than the
// cursor (its transaction started earlier) can be missed by a listing in
// progress; listings are a view, the per-job snapshot and events are
// authoritative.
func (s *JobStore) List(ctx context.Context, q jobs.JobListQuery) ([]jobs.Job, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var where []string
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if q.Principal != "" {
		where = append(where, "principal = "+arg(q.Principal))
	}
	if q.State != "" {
		where = append(where, "state = "+arg(string(q.State)))
	}
	if q.AssetID != "" {
		where = append(where, "asset_id = "+arg(q.AssetID)+"::uuid")
	}
	if q.Revision != 0 {
		where = append(where, "asset_revision = "+arg(q.Revision))
	}
	if q.After != nil {
		where = append(where, fmt.Sprintf("(created_at, id) < (%s::timestamptz, %s::uuid)", arg(q.After.CreatedAt), arg(q.After.ID)))
	}
	sql := jobSelect
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	sql += " ORDER BY created_at DESC, id DESC LIMIT " + arg(q.Limit)
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, mapErr(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Job, error) { return scanJob(r) })
	return out, mapErr(err)
}

// FindByKey returns the job accepted under (principal, scope, idempotency
// key), or jobs.ErrNotFound. The API checks it before resolving the request
// again; Create still resolves concurrent same-key requests atomically.
func (s *JobStore) FindByKey(ctx context.Context, principal, scope, key string) (jobs.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, jobSelect+" WHERE principal = $1 AND scope = $2 AND idempotency_key = $3",
		principal, scope, key))
	return j, mapErr(err)
}

// GetBySourceKey returns the asset registered under (source type, source
// key) with its current revision.
func (s *AssetStore) GetBySourceKey(ctx context.Context, st jobs.SourceType, key string) (jobs.Asset, error) {
	a, err := scanAsset(s.pool.QueryRow(ctx, assetSelect+" WHERE a.source_type = $1 AND a.source_key = $2", st, key))
	return a, mapErr(err)
}

// ResultStore reads effective results.
type ResultStore struct {
	pool *pgxpool.Pool
}

// NewResultStore returns a ResultStore using pool.
func NewResultStore(pool *pgxpool.Pool) *ResultStore { return &ResultStore{pool: pool} }

// EffectiveEmbedding returns the effective embedding (without its vector)
// of an asset revision and profile, or jobs.ErrNotFound.
func (s *ResultStore) EffectiveEmbedding(ctx context.Context, assetID string, revision int, profileID string) (jobs.EmbeddingRecord, error) {
	var e jobs.EmbeddingRecord
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, asset_id::text, asset_revision, profile_id, dimension, job_id::text, step_id::text, created_at
		FROM embeddings WHERE asset_id = $1 AND asset_revision = $2 AND profile_id = $3`,
		assetID, revision, profileID).Scan(&e.ID, &e.AssetID, &e.AssetRevision, &e.ProfileID, &e.Dimension,
		&e.JobID, &e.StepID, &e.CreatedAt)
	if err != nil {
		return jobs.EmbeddingRecord{}, mapErr(wrapNotFound(err, "embedding"))
	}
	return e, nil
}

// StatusStore reads operational status: active leases and statistics.
type StatusStore struct {
	pool *pgxpool.Pool
}

// NewStatusStore returns a StatusStore using pool.
func NewStatusStore(pool *pgxpool.Pool) *StatusStore { return &StatusStore{pool: pool} }

// ActiveWorkers summarizes the step leases currently held, per lease owner
// (at most limit owners, most active first). P0 has no worker heartbeat
// table: this is derived from durable leases only, so an idle worker is
// not listed and an owner whose lease expired is listed until the
// coordinator reclaims the step.
func (s *StatusStore) ActiveWorkers(ctx context.Context, limit int) ([]jobs.WorkerLease, error) {
	if limit < 1 || limit > MaxWorkerList {
		return nil, fmt.Errorf("%w: limit must be 1..%d", jobs.ErrInvalidArgument, MaxWorkerList)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT lease_owner, count(*), min(coalesce(started_at, updated_at)), max(lease_expires_at)
		FROM job_steps WHERE state IN ('running', 'cancel_requested')
		GROUP BY lease_owner ORDER BY count(*) DESC, lease_owner LIMIT $1`, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.WorkerLease, error) {
		var w jobs.WorkerLease
		err := r.Scan(&w.Owner, &w.ActiveSteps, &w.OldestStartedAt, &w.LeaseExpiresAt)
		return w, err
	})
	return out, mapErr(err)
}

// Stats returns exact counts of jobs and steps by state, outbox rows by
// status, the age of the oldest pending outbox row and queued step, and the
// number of active lease owners, read in one repeatable-read snapshot.
func (s *StatusStore) Stats(ctx context.Context) (jobs.Stats, error) {
	st := jobs.Stats{Jobs: map[jobs.State]int64{}, Steps: map[jobs.State]int64{}}
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		for _, t := range []struct {
			sql string
			dst map[jobs.State]int64
		}{
			{`SELECT state, count(*) FROM jobs GROUP BY state`, st.Jobs},
			{`SELECT state, count(*) FROM job_steps GROUP BY state`, st.Steps},
		} {
			rows, err := tx.Query(ctx, t.sql)
			if err != nil {
				return err
			}
			var state string
			var n int64
			if _, err := pgx.ForEachRow(rows, []any{&state, &n}, func() error {
				t.dst[jobs.State(state)] = n
				return nil
			}); err != nil {
				return err
			}
		}
		var outboxAge, queuedAge float64
		err := tx.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE status = 'pending'),
			       count(*) FILTER (WHERE status = 'dead'),
			       coalesce(extract(epoch FROM clock_timestamp() - min(created_at) FILTER (WHERE status = 'pending')), 0)::float8
			FROM outbox`).Scan(&st.OutboxPending, &st.OutboxDead, &outboxAge)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `
			SELECT coalesce(extract(epoch FROM clock_timestamp() - min(dispatched_at)), 0)::float8
			FROM job_steps WHERE state = 'queued'`).Scan(&queuedAge)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT count(DISTINCT lease_owner) FROM job_steps WHERE state IN ('running', 'cancel_requested')`).
			Scan(&st.ActiveLeaseOwners)
		if err != nil {
			return err
		}
		st.OldestOutboxPendingAge = secondsDuration(outboxAge)
		st.OldestQueuedStepAge = secondsDuration(queuedAge)
		return nil
	})
	if err != nil {
		return jobs.Stats{}, mapErr(err)
	}
	return st, nil
}

func secondsDuration(s float64) time.Duration {
	if s <= 0 {
		return 0
	}
	return time.Duration(s * float64(time.Second))
}

// Readiness reports whether the database is reachable and its schema is
// migrated to exactly this binary's migrations.
type Readiness struct {
	pool     *pgxpool.Pool
	migrator *Migrator
}

// NewReadiness returns a readiness check for pool whose search_path
// selects schema, a valid postgres.schema (see NewMigrator).
func NewReadiness(pool *pgxpool.Pool, schema string) (*Readiness, error) {
	m, err := NewMigrator(pool, schema, nil)
	if err != nil {
		return nil, err
	}
	return &Readiness{pool: pool, migrator: m}, nil
}

// Ready pings the database and verifies the schema (Migrator.Verify). It
// returns ErrSchemaMissing, ErrSchemaNotMigrated or ErrSchemaIncompatible (wrapped) for
// schema problems and another error when the database is unreachable.
func (r *Readiness) Ready(ctx context.Context) error {
	if err := r.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: ping: %w", err)
	}
	return r.migrator.Verify(ctx)
}
