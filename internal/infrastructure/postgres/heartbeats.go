package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Bounds of HeartbeatStore reads and deletes.
const (
	// MaxHeartbeatList bounds HeartbeatStore.Overview and Workers.
	MaxHeartbeatList = 1000
	// MaxHeartbeatCleanup bounds one HeartbeatStore.Cleanup call.
	MaxHeartbeatCleanup = 10000
)

// HeartbeatStore records and reads role heartbeats (service_heartbeats,
// migration 0005). Every timestamp is database time.
type HeartbeatStore struct {
	pool *pgxpool.Pool
}

// NewHeartbeatStore returns a HeartbeatStore using pool.
func NewHeartbeatStore(pool *pgxpool.Pool) *HeartbeatStore { return &HeartbeatStore{pool: pool} }

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Upsert records b: the first write of an instance sets started_at, every
// write sets status, checks, stale_after and last_seen_at
// (clock_timestamp()) and clears a stopped state. An instance ID recorded
// for another role is rejected (jobs.ErrConflict).
func (s *HeartbeatStore) Upsert(ctx context.Context, b heartbeat.Beat) error {
	if err := b.Validate(); err != nil {
		return fmt.Errorf("%w: %v", jobs.ErrInvalidArgument, err)
	}
	checks := b.Checks
	if checks == nil {
		checks = []heartbeat.Check{}
	}
	raw, err := json.Marshal(checks)
	if err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO service_heartbeats AS h
		    (instance_id, role, label, version, status, checks, stale_after_ms, started_at, last_seen_at)
		SELECT $1, $2, $3, $4, $5, $6::jsonb, $7, t.now, t.now FROM (SELECT clock_timestamp() AS now) t
		ON CONFLICT (instance_id) DO UPDATE SET
		    label = EXCLUDED.label, version = EXCLUDED.version, status = EXCLUDED.status,
		    checks = EXCLUDED.checks, stale_after_ms = EXCLUDED.stale_after_ms,
		    last_seen_at = EXCLUDED.last_seen_at, stopped_at = NULL
		WHERE h.role = EXCLUDED.role`,
		b.InstanceID, b.Role, nullable(b.Label), nullable(b.Version), string(b.Status), string(raw),
		int(b.StaleAfter/time.Millisecond))
	if err != nil {
		return mapErr(err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: heartbeat instance %s is recorded for another role", jobs.ErrConflict, b.InstanceID)
	}
	return nil
}

// MarkStopped records the graceful shutdown of an instance (status
// stopped, stopped_at and last_seen_at now). The row is kept until
// retention removes it. A missing row is not an error.
func (s *HeartbeatStore) MarkStopped(ctx context.Context, instanceID, role string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE service_heartbeats SET status = 'stopped', stopped_at = clock_timestamp(),
		    last_seen_at = greatest(last_seen_at, clock_timestamp())
		WHERE instance_id = $1 AND role = $2`, instanceID, role)
	return mapErr(err)
}

// Cleanup deletes at most limit rows whose last_seen_at is older than
// retention (oldest first; rows locked by a concurrent cleanup are
// skipped) and returns how many it deleted.
func (s *HeartbeatStore) Cleanup(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	if retention <= 0 || limit < 1 || limit > MaxHeartbeatCleanup {
		return 0, fmt.Errorf("%w: retention must be positive and limit 1..%d", jobs.ErrInvalidArgument, MaxHeartbeatCleanup)
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM service_heartbeats WHERE instance_id IN (
		    SELECT instance_id FROM service_heartbeats
		    WHERE last_seen_at < clock_timestamp() - $1 * interval '1 millisecond'
		    ORDER BY last_seen_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
		retention.Milliseconds(), limit)
	if err != nil {
		return 0, mapErr(err)
	}
	return tag.RowsAffected(), nil
}

// heartbeatColumns selects an Instance; stale is computed with database
// time. Scanned by scanInstance.
const heartbeatColumns = `h.instance_id::text, h.role, coalesce(h.label, ''), coalesce(h.version, ''), h.status, h.checks,
	h.stale_after_ms, h.started_at, h.last_seen_at, h.stopped_at,
	(h.status <> 'stopped' AND h.last_seen_at < clock_timestamp() - h.stale_after_ms * interval '1 millisecond')`

func scanInstance(row pgx.Row, extra ...any) (heartbeat.Instance, error) {
	var in heartbeat.Instance
	var status string
	var checks []byte
	var staleMS int64
	dst := append([]any{&in.InstanceID, &in.Role, &in.Label, &in.Version, &status, &checks, &staleMS,
		&in.StartedAt, &in.LastSeenAt, &in.StoppedAt, &in.Stale}, extra...)
	if err := row.Scan(dst...); err != nil {
		return in, err
	}
	in.Status = heartbeat.Status(status)
	in.StaleAfter = time.Duration(staleMS) * time.Millisecond
	if err := json.Unmarshal(checks, &in.Checks); err != nil {
		return in, fmt.Errorf("postgres: heartbeat checks of %s: %w", in.InstanceID, err)
	}
	return in, nil
}

// Overview returns the system health view, in one read-only snapshot:
// per-role counts over every row, and per role at most perRole instances
// (not stopped first, then newest last_seen_at first), so one role with
// many rows (e.g. crash-looping) never hides another role's instances.
// Instances are ordered by role, then as listed per role.
func (s *HeartbeatStore) Overview(ctx context.Context, perRole int) (heartbeat.Overview, error) {
	if perRole < 1 || perRole > MaxHeartbeatList {
		return heartbeat.Overview{}, fmt.Errorf("%w: limit must be 1..%d", jobs.ErrInvalidArgument, MaxHeartbeatList)
	}
	var ov heartbeat.Overview
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&ov.At); err != nil {
			return err
		}
		counts := map[string]*heartbeat.RoleSummary{}
		for _, r := range heartbeat.Roles {
			ov.Roles = append(ov.Roles, heartbeat.RoleSummary{Role: r})
		}
		for i := range ov.Roles {
			counts[ov.Roles[i].Role] = &ov.Roles[i]
		}
		rows, err := tx.Query(ctx, `
			SELECT role,
			       count(*) FILTER (WHERE status = 'ready' AND NOT stale),
			       count(*) FILTER (WHERE status = 'not_ready' AND NOT stale),
			       count(*) FILTER (WHERE status <> 'stopped' AND stale),
			       count(*) FILTER (WHERE status = 'stopped')
			FROM (SELECT role, status,
			             last_seen_at < clock_timestamp() - stale_after_ms * interval '1 millisecond' AS stale
			      FROM service_heartbeats) h
			GROUP BY role`)
		if err != nil {
			return err
		}
		var role string
		var ready, notReady, stale, stopped int
		if _, err := pgx.ForEachRow(rows, []any{&role, &ready, &notReady, &stale, &stopped}, func() error {
			if c := counts[role]; c != nil {
				c.Ready, c.NotReady, c.Stale, c.Stopped = ready, notReady, stale, stopped
			}
			return nil
		}); err != nil {
			return err
		}
		// The window's order matches service_heartbeats_role_listing_idx.
		rows, err = tx.Query(ctx, `SELECT `+heartbeatColumns+` FROM (
			    SELECT *, row_number() OVER (PARTITION BY role
			        ORDER BY (status = 'stopped'), last_seen_at DESC, instance_id) AS rn
			    FROM service_heartbeats) h
			WHERE h.rn <= $1
			ORDER BY h.role, h.rn`, perRole)
		if err != nil {
			return err
		}
		ov.Instances, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (heartbeat.Instance, error) { return scanInstance(r) })
		if err != nil {
			return err
		}
		listed := map[string]int{}
		for _, in := range ov.Instances {
			listed[in.Role]++
		}
		for i := range ov.Roles {
			r := &ov.Roles[i]
			if r.Ready+r.NotReady+r.Stale+r.Stopped > listed[r.Role] {
				r.Truncated, ov.Truncated = true, true
			}
		}
		return nil
	})
	if err != nil {
		return heartbeat.Overview{}, mapErr(err)
	}
	return ov, nil
}

// WorkerRoles are the worker roles listed by HeartbeatStore.Workers (every
// role that holds step leases).
var WorkerRoles = []string{"worker-embedding", "worker-ingestion", "worker-metadata"}

// Workers returns at most limit worker instances of WorkerRoles (not
// stopped first, newest first) with the step leases each holds (attributed by
// heartbeat.LeaseOwner), and the lease owners holding active leases
// without a recorded instance (at most limit, most active first), in one
// read-only snapshot.
func (s *HeartbeatStore) Workers(ctx context.Context, limit int) ([]heartbeat.Worker, []jobs.WorkerLease, error) {
	if limit < 1 || limit > MaxHeartbeatList {
		return nil, nil, fmt.Errorf("%w: limit must be 1..%d", jobs.ErrInvalidArgument, MaxHeartbeatList)
	}
	roles := WorkerRoles
	var workers []heartbeat.Worker
	var orphans []jobs.WorkerLease
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH leases AS (
			    SELECT lease_owner, count(*) AS n, min(coalesce(started_at, updated_at)) AS oldest,
			           max(lease_expires_at) AS expires
			    FROM job_steps WHERE state IN ('running', 'cancel_requested') GROUP BY lease_owner)
			SELECT `+heartbeatColumns+`, h.role || '-' || h.instance_id::text, coalesce(l.n, 0), l.oldest, l.expires
			FROM service_heartbeats h LEFT JOIN leases l ON l.lease_owner = h.role || '-' || h.instance_id::text
			WHERE h.role = ANY ($1::text[])
			ORDER BY (h.status = 'stopped'), h.last_seen_at DESC, h.instance_id LIMIT $2`, roles, limit)
		if err != nil {
			return err
		}
		workers, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (heartbeat.Worker, error) {
			var w heartbeat.Worker
			in, err := scanInstance(r, &w.LeaseOwner, &w.ActiveSteps, &w.OldestStartedAt, &w.LeaseExpiresAt)
			w.Instance = in
			return w, err
		})
		if err != nil {
			return err
		}
		rows, err = tx.Query(ctx, `
			SELECT s.lease_owner, count(*), min(coalesce(s.started_at, s.updated_at)), max(s.lease_expires_at)
			FROM job_steps s
			WHERE s.state IN ('running', 'cancel_requested') AND NOT EXISTS (
			    SELECT 1 FROM service_heartbeats h
			    WHERE h.role = ANY ($1::text[]) AND h.role || '-' || h.instance_id::text = s.lease_owner)
			GROUP BY s.lease_owner ORDER BY count(*) DESC, s.lease_owner LIMIT $2`, roles, limit)
		if err != nil {
			return err
		}
		orphans, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.WorkerLease, error) {
			var w jobs.WorkerLease
			err := r.Scan(&w.Owner, &w.ActiveSteps, &w.OldestStartedAt, &w.LeaseExpiresAt)
			return w, err
		})
		return err
	})
	if err != nil {
		return nil, nil, mapErr(err)
	}
	return workers, orphans, nil
}
