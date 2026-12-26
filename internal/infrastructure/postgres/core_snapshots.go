package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
)

// CoreSnapshotStore persists immutable Core execution snapshots and durable
// redemption attempt audit rows in Backend's PostgreSQL database.
type CoreSnapshotStore struct {
	pool *pgxpool.Pool
}

// NewCoreSnapshotStore returns a PostgreSQL-backed federation.SnapshotStore.
func NewCoreSnapshotStore(pool *pgxpool.Pool) *CoreSnapshotStore {
	return &CoreSnapshotStore{pool: pool}
}

// GetSnapshotByJob returns the persisted immutable execution snapshot for jobID,
// or federation.ErrSnapshotNotFound when no snapshot has been committed yet.
func (s *CoreSnapshotStore) GetSnapshotByJob(ctx context.Context, jobID string) (federation.StoredSnapshot, error) {
	var out federation.StoredSnapshot
	err := s.pool.QueryRow(ctx, `
		SELECT job_id, core_resource_id, core_revision_id, snapshot_id,
		       subject_issuer, subject_id, grant_jti, workload_identity,
		       snapshot_json, created_at
		FROM core_execution_snapshots
		WHERE job_id = $1
	`, jobID).Scan(
		&out.JobID, &out.CoreResourceID, &out.CoreRevisionID, &out.SnapshotID,
		&out.SubjectIssuer, &out.SubjectID, &out.GrantJTI, &out.WorkloadIdentity,
		&out.RawJSON, &out.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
		}
		return federation.StoredSnapshot{}, fmt.Errorf("postgres: get core snapshot: %w", err)
	}
	if err := json.Unmarshal(out.RawJSON, &out.Snapshot); err != nil {
		return federation.StoredSnapshot{}, fmt.Errorf("postgres: decode stored snapshot: %w", err)
	}
	return out, nil
}

// RecordAttemptStart inserts a durable 'pending' redemption audit row before
// calling Core's POST /core/v1/execution-snapshot.
func (s *CoreSnapshotStore) RecordAttemptStart(ctx context.Context, a federation.RedemptionAttempt) (int64, error) {
	var id int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO core_redemption_attempts (
			job_id, core_resource_id, core_revision_id, grant_jti,
			subject_issuer, subject_id, state
		) VALUES ($1, $2, $3, $4, $5, $6, 'pending')
		RETURNING id
	`, a.JobID, a.CoreResourceID, a.CoreRevisionID, a.GrantJTI, a.SubjectIssuer, a.SubjectID).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("postgres: record redemption start: %w", err)
	}
	return id, nil
}

// CommitSnapshot atomically inserts the immutable execution snapshot AND marks
// the originating redemption attempt as 'succeeded'. If another worker already
// committed a snapshot for job_id, returns federation.ErrSnapshotAlreadyExists.
func (s *CoreSnapshotStore) CommitSnapshot(ctx context.Context, attemptID int64, snap federation.StoredSnapshot) error {
	if err := snap.Snapshot.Validate(); err != nil {
		return err
	}
	raw := snap.RawJSON
	if len(raw) == 0 {
		var err error
		raw, err = json.Marshal(snap.Snapshot)
		if err != nil {
			return err
		}
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("postgres: begin commit snapshot tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = tx.Exec(ctx, `
		INSERT INTO core_execution_snapshots (
			job_id, core_resource_id, core_revision_id, snapshot_id,
			subject_issuer, subject_id, grant_jti, workload_identity, snapshot_json
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
	`, snap.JobID, snap.CoreResourceID, snap.CoreRevisionID, snap.SnapshotID,
		snap.SubjectIssuer, snap.SubjectID, snap.GrantJTI, snap.WorkloadIdentity, raw)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return federation.ErrSnapshotAlreadyExists
		}
		return fmt.Errorf("postgres: insert core execution snapshot: %w", err)
	}

	if attemptID > 0 {
		_, err = tx.Exec(ctx, `
			UPDATE core_redemption_attempts
			SET state = 'succeeded', snapshot_id = $2, http_status = 200,
			    error_code = '', updated_at = clock_timestamp()
			WHERE id = $1
		`, attemptID, snap.SnapshotID)
		if err != nil {
			return fmt.Errorf("postgres: update redemption attempt succeeded: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: commit snapshot tx: %w", err)
	}
	return nil
}

// RecordAttemptOutcome updates a redemption attempt's durable audit state.
func (s *CoreSnapshotStore) RecordAttemptOutcome(ctx context.Context, attemptID int64, state federation.RedemptionAttemptState, httpStatus int, errorCode, snapshotID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE core_redemption_attempts
		SET state = $2, http_status = $3, error_code = $4,
		    snapshot_id = $5, updated_at = clock_timestamp()
		WHERE id = $1
	`, attemptID, string(state), httpStatus, errorCode, snapshotID)
	if err != nil {
		return fmt.Errorf("postgres: update redemption attempt outcome: %w", err)
	}
	return nil
}

// ListAttemptsByJob returns all durable redemption attempts for a job in reverse order.
func (s *CoreSnapshotStore) ListAttemptsByJob(ctx context.Context, jobID string) ([]federation.RedemptionAttempt, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, job_id, core_resource_id, core_revision_id, grant_jti,
		       subject_issuer, subject_id, state, snapshot_id,
		       http_status, error_code, created_at, updated_at
		FROM core_redemption_attempts
		WHERE job_id = $1
		ORDER BY id DESC
		LIMIT 100
	`, jobID)
	if err != nil {
		return nil, fmt.Errorf("postgres: list redemption attempts: %w", err)
	}
	defer rows.Close()

	var out []federation.RedemptionAttempt
	for rows.Next() {
		var a federation.RedemptionAttempt
		var st string
		if err := rows.Scan(
			&a.ID, &a.JobID, &a.CoreResourceID, &a.CoreRevisionID, &a.GrantJTI,
			&a.SubjectIssuer, &a.SubjectID, &st, &a.SnapshotID,
			&a.HTTPStatus, &a.ErrorCode, &a.CreatedAt, &a.UpdatedAt,
		); err != nil {
			return nil, err
		}
		a.State = federation.RedemptionAttemptState(st)
		out = append(out, a)
	}
	return out, rows.Err()
}

// FindAffectedJobs returns non-terminal job IDs whose persisted Core execution
// snapshot references the affected resource or user. It is used by
// RevocationWatcher to recheck effective permissions and cancel jobs whose
// 'use' authority has been lost.
func (s *CoreSnapshotStore) FindAffectedJobs(ctx context.Context, ev coreclient.AuthzEvent) ([]string, error) {
	if s.pool == nil {
		return nil, nil
	}
	var rows pgx.Rows
	var err error
	if ev.ResourceID != nil && *ev.ResourceID > 0 {
		rows, err = s.pool.Query(ctx, `
			SELECT s.job_id
			FROM core_execution_snapshots s
			JOIN jobs j ON j.id::text = s.job_id
			WHERE j.state IN ('pending', 'running')
			  AND (
			    s.core_resource_id = $1
			    OR EXISTS (
			      SELECT 1
			      FROM jsonb_array_elements(COALESCE(s.snapshot_json->'revisions', '[]'::jsonb)) rev
			      WHERE (rev->>'resource_id')::bigint = $1
			    )
			  )
			LIMIT 200
		`, *ev.ResourceID)
	} else {
		// For account suspension, unlink, or group membership removal we recheck
		// active snapshot-backed jobs so group union stays authoritative.
		rows, err = s.pool.Query(ctx, `
			SELECT s.job_id
			FROM core_execution_snapshots s
			JOIN jobs j ON j.id::text = s.job_id
			WHERE j.state IN ('pending', 'running')
			LIMIT 200
		`)
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: find affected jobs: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
