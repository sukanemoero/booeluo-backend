// Package pgstore is the PostgreSQL implementation of lifecycle.Store
// (migration 0101_lifecycle; ConfirmDeletion also touches the derived
// tables of 0011-0019, 0020 writeback proposals and 0021 lifecycle).
package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle"
)

// Store implements lifecycle.Store.
type Store struct{ pool *pgxpool.Pool }

// New returns a Store.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var _ lifecycle.Store = (*Store)(nil)

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return lifecycle.ErrNotFound
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "22P02":
			return fmt.Errorf("%w: %s", lifecycle.ErrNotFound, pe.Message)
		case "23505":
			return fmt.Errorf("%w: %s", lifecycle.ErrConflict, pe.Message)
		case "23514", "22001":
			return fmt.Errorf("%w: %s", lifecycle.ErrInvalidArgument, pe.Message)
		}
	}
	return err
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// StartScan implements lifecycle.Store.
func (s *Store) StartScan(ctx context.Context) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `INSERT INTO integrity_scans DEFAULT VALUES RETURNING id::text`).Scan(&id)
	return id, mapErr(err)
}

// FinishScan implements lifecycle.Store.
func (s *Store) FinishScan(ctx context.Context, id, state string, checked, transitions int, health map[string]string, code string) error {
	var h any
	if len(health) > 0 {
		b, _ := json.Marshal(health)
		h = string(b)
	}
	_, err := s.pool.Exec(ctx, `UPDATE integrity_scans SET state = $2, checked = $3, transitions = $4, health = $5::jsonb,
		error_code = $6, finished_at = now() WHERE id = $1::uuid`, id, state, checked, transitions, h, nullStr(code))
	return mapErr(err)
}

// Cursor implements lifecycle.Store.
func (s *Store) Cursor(ctx context.Context, name string) (lifecycle.Cursor, error) {
	var c lifecycle.Cursor
	var a *string
	var r *int
	err := s.pool.QueryRow(ctx, `SELECT asset_id::text, asset_revision FROM integrity_cursors WHERE name = $1`, name).Scan(&a, &r)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, nil
	}
	if err != nil {
		return c, mapErr(err)
	}
	if a != nil && r != nil {
		c.AssetID, c.Revision = *a, *r
	}
	return c, nil
}

// Targets implements lifecycle.Store.
func (s *Store) Targets(ctx context.Context, after lifecycle.Cursor, limit int) ([]lifecycle.Target, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT st.asset_id::text, st.asset_revision, a.generation, bp.booru_instance_id, bp.external_post_id,
		       st.stored_sha256, st.booru_md5, coalesce(ai.status, 'active'), coalesce(ai.candidate_status, ''),
		       coalesce(ai.candidate_count, 0),
		       EXISTS (SELECT 1 FROM deletion_intents di WHERE di.asset_id = st.asset_id AND di.state = 'requested')
		FROM asset_storage st
		JOIN assets a ON a.id = st.asset_id AND a.current_revision = st.asset_revision
		JOIN booru_posts bp ON bp.id = st.booru_post_id
		LEFT JOIN asset_integrity ai ON ai.asset_id = st.asset_id AND ai.asset_revision = st.asset_revision
		WHERE st.state = 'stored' AND a.lifecycle = 'active'
		  AND ($1::uuid IS NULL OR (st.asset_id, st.asset_revision) > ($1::uuid, $2))
		ORDER BY st.asset_id, st.asset_revision LIMIT $3`, nullStr(after.AssetID), after.Revision, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []lifecycle.Target
	for rows.Next() {
		var t lifecycle.Target
		var sum []byte
		var st, cand string
		if err := rows.Scan(&t.AssetID, &t.Revision, &t.Generation, &t.Instance, &t.PostID, &sum, &t.BooruMD5,
			&st, &cand, &t.CandidateCount, &t.HasIntent); err != nil {
			return nil, err
		}
		copy(t.StoredSHA256[:], sum)
		t.Status, t.CandidateStatus = lifecycle.Status(st), lifecycle.Status(cand)
		out = append(out, t)
	}
	return out, rows.Err()
}

func seenKind(k lifecycle.Kind) bool {
	switch k {
	case lifecycle.KindOK, lifecycle.KindMD5Mismatch, lifecycle.KindOriginalMissing, lifecycle.KindDigestMismatch:
		return true
	}
	return false
}

// ApplyBatch implements lifecycle.Store.
func (s *Store) ApplyBatch(ctx context.Context, scanID string, items []lifecycle.Item, apply bool, cursor string,
	next *lifecycle.Cursor) (int, error) {
	transitions := 0
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		transitions = 0
		for _, it := range items {
			var detail any
			if len(it.Detail) > 0 {
				b, _ := json.Marshal(it.Detail)
				detail = string(b)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO integrity_observations (scan_id, asset_id, asset_revision, kind, detail)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5::jsonb)`, scanID, it.Target.AssetID, it.Target.Revision,
				string(it.Kind), detail); err != nil {
				return mapErr(err)
			}
			if !apply {
				continue
			}
			// Fence: the asset must still be active at the generation the
			// target was read with (a late result never resurrects or moves
			// a deleted or re-generated asset).
			var gen int64
			var lc string
			if err := tx.QueryRow(ctx, `SELECT generation, lifecycle FROM assets WHERE id = $1::uuid FOR SHARE`,
				it.Target.AssetID).Scan(&gen, &lc); err != nil {
				return mapErr(err)
			}
			if gen != it.Target.Generation || lc != "active" {
				continue
			}
			d := it.Decision
			prev := it.Target.Status
			if prev == "" {
				prev = lifecycle.StatusActive
			}
			seen, verified := seenKind(it.Kind), it.Kind == lifecycle.KindOK
			// Optimistic: only if the row still has the state the decision
			// was computed from.
			tag, err := tx.Exec(ctx, `
				INSERT INTO asset_integrity AS ai (asset_id, asset_revision, booru_instance_id, external_post_id, status,
					candidate_status, candidate_count, quarantined, last_observation, last_seen_at, last_verified_at)
				VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $5 = 'changed', $8,
					CASE WHEN $9 THEN now() END, CASE WHEN $10 THEN now() END)
				ON CONFLICT (asset_id, asset_revision) DO UPDATE SET
					status = EXCLUDED.status, candidate_status = EXCLUDED.candidate_status,
					candidate_count = EXCLUDED.candidate_count, quarantined = EXCLUDED.status = 'changed',
					last_observation = EXCLUDED.last_observation,
					last_seen_at = coalesce(EXCLUDED.last_seen_at, ai.last_seen_at),
					last_verified_at = coalesce(EXCLUDED.last_verified_at, ai.last_verified_at),
					status_changed_at = CASE WHEN ai.status <> EXCLUDED.status THEN now() ELSE ai.status_changed_at END,
					updated_at = now()
				WHERE ai.status = $11 AND ai.status <> 'deleted' AND coalesce(ai.candidate_status, '') = $12
				  AND ai.candidate_count = $13`,
				it.Target.AssetID, it.Target.Revision, it.Target.Instance, it.Target.PostID, string(d.Status),
				nullStr(string(d.CandidateStatus)), d.CandidateCount, string(it.Kind), seen, verified,
				string(prev), string(it.Target.CandidateStatus), it.Target.CandidateCount)
			if err != nil {
				return mapErr(err)
			}
			if tag.RowsAffected() == 0 || !d.Transition {
				continue
			}
			transitions++
			if _, err := tx.Exec(ctx, `INSERT INTO lifecycle_events (asset_id, asset_revision, from_status, to_status, actor,
					reason, generation_before, generation_after) VALUES ($1::uuid, $2, $3, $4, 'watchdog', $5, $6, $6)`,
				it.Target.AssetID, it.Target.Revision, string(prev), string(d.Status), "observed_"+string(it.Kind),
				it.Target.Generation); err != nil {
				return mapErr(err)
			}
		}
		if next != nil {
			if _, err := tx.Exec(ctx, `INSERT INTO integrity_cursors (name, asset_id, asset_revision, updated_at)
				VALUES ($1, $2::uuid, $3, now()) ON CONFLICT (name) DO UPDATE SET asset_id = EXCLUDED.asset_id,
				asset_revision = EXCLUDED.asset_revision, updated_at = now()`, cursor, nullStr(next.AssetID),
				nullRev(next)); err != nil {
				return mapErr(err)
			}
		}
		return nil
	})
	return transitions, err
}

func nullRev(c *lifecycle.Cursor) any {
	if c.AssetID == "" {
		return nil
	}
	return c.Revision
}

// ConfirmDeletion implements lifecycle.Store.
func (s *Store) ConfirmDeletion(ctx context.Context, assetID, actor, reason string, allowed []lifecycle.Status) (lifecycle.DeletionResult, error) {
	res := lifecycle.DeletionResult{AssetID: assetID, Invalidated: map[string]int{}}
	allowedS := make([]string, len(allowed))
	for i, a := range allowed {
		allowedS[i] = string(a)
	}
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var lc string
		var rev int
		if err := tx.QueryRow(ctx, `SELECT generation, lifecycle, current_revision FROM assets WHERE id = $1::uuid FOR UPDATE`,
			assetID).Scan(&res.GenerationBefore, &lc, &rev); err != nil {
			return mapErr(err)
		}
		if lc != "active" {
			return fmt.Errorf("%w: asset is %s", lifecycle.ErrConflict, lc)
		}
		var status string
		err := tx.QueryRow(ctx, `SELECT status FROM asset_integrity WHERE asset_id = $1::uuid AND asset_revision = $2`,
			assetID, rev).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			status = string(lifecycle.StatusActive)
		} else if err != nil {
			return mapErr(err)
		}
		ok := false
		for _, a := range allowedS {
			ok = ok || a == status
		}
		if !ok {
			return fmt.Errorf("%w: integrity status %s does not allow a confirmed deletion", lifecycle.ErrConflict, status)
		}
		if err := tx.QueryRow(ctx, `UPDATE assets SET lifecycle = 'deleted', generation = generation + 1, updated_at = now()
			WHERE id = $1::uuid RETURNING generation`, assetID).Scan(&res.GenerationAfter); err != nil {
			return mapErr(err)
		}
		steps := []struct{ name, sql string }{
			{"revisions", `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1::uuid AND lifecycle = 'active'`},
			{"integrity", `UPDATE asset_integrity SET status = 'deleted', candidate_status = NULL, candidate_count = 0,
				status_changed_at = now(), updated_at = now() WHERE asset_id = $1::uuid AND status <> 'deleted'`},
			{"artifacts", `UPDATE artifacts SET lifecycle = 'deleted' WHERE asset_id = $1::uuid AND lifecycle <> 'deleted'`},
			{"vectors", `UPDATE embedding_vectors SET lifecycle = 'deleted' WHERE asset_id = $1::uuid AND lifecycle <> 'deleted'`},
			{"observations", `UPDATE observations SET lifecycle = 'deleted' WHERE asset_id = $1::uuid AND lifecycle <> 'deleted'`},
			{"previews", `UPDATE upload_security_previews SET lifecycle = 'deleted' WHERE lifecycle <> 'deleted'
				AND verdict_id IN (SELECT id FROM upload_security_verdicts WHERE asset_id = $1::uuid)`},
			{"ai_edges", `UPDATE graph_edges SET status = 'retired', updated_at = now()
				WHERE origin = 'ai' AND status IN ('active', 'candidate')
				  AND (from_node IN (SELECT id FROM graph_nodes WHERE asset_id = $1::uuid)
				    OR to_node IN (SELECT id FROM graph_nodes WHERE asset_id = $1::uuid))`},
			{"writeback_proposals", `UPDATE writeback_proposals SET state = 'superseded', error_code = 'asset_deleted',
				updated_at = now() WHERE asset_id = $1::uuid AND state IN ('proposed', 'approved')`},
			{"intents", `UPDATE deletion_intents SET state = 'confirmed', closed_at = now()
				WHERE asset_id = $1::uuid AND state = 'requested'`},
		}
		for _, st := range steps {
			tag, err := tx.Exec(ctx, st.sql, assetID)
			if err != nil {
				return fmt.Errorf("confirm deletion (%s): %w", st.name, mapErr(err))
			}
			res.Invalidated[st.name] = int(tag.RowsAffected())
		}
		inv, _ := json.Marshal(res.Invalidated)
		_, err = tx.Exec(ctx, `INSERT INTO lifecycle_events (asset_id, asset_revision, from_status, to_status, actor, reason,
				generation_before, generation_after, invalidated)
			VALUES ($1::uuid, $2, $3, 'deleted', $4, $5, $6, $7, $8::jsonb)`,
			assetID, rev, status, actor, reason, res.GenerationBefore, res.GenerationAfter, string(inv))
		return mapErr(err)
	})
	if err != nil {
		return lifecycle.DeletionResult{}, err
	}
	return res, nil
}

// RecordIntent implements lifecycle.Store.
func (s *Store) RecordIntent(ctx context.Context, assetID, by, reason string) (lifecycle.Intent, lifecycle.Status, error) {
	var in lifecycle.Intent
	var st string
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var lc string
		var rev int
		if err := tx.QueryRow(ctx, `SELECT lifecycle, current_revision FROM assets WHERE id = $1::uuid FOR UPDATE`, assetID).Scan(&lc, &rev); err != nil {
			return mapErr(err)
		}
		if lc != "active" {
			return fmt.Errorf("%w: asset is %s", lifecycle.ErrConflict, lc)
		}
		if err := tx.QueryRow(ctx, `INSERT INTO deletion_intents (asset_id, requested_by, reason) VALUES ($1::uuid, $2, $3)
			RETURNING id::text, asset_id::text, requested_by, coalesce(reason, ''), state, created_at`,
			assetID, by, nullStr(reason)).Scan(&in.ID, &in.AssetID, &in.RequestedBy, &in.Reason, &in.State, &in.CreatedAt); err != nil {
			return mapErr(err)
		}
		err := tx.QueryRow(ctx, `SELECT status FROM asset_integrity WHERE asset_id = $1::uuid AND asset_revision = $2`, assetID, rev).Scan(&st)
		if errors.Is(err, pgx.ErrNoRows) {
			st = string(lifecycle.StatusActive)
			return nil
		}
		return mapErr(err)
	})
	return in, lifecycle.Status(st), err
}

// CancelIntent implements lifecycle.Store.
func (s *Store) CancelIntent(ctx context.Context, assetID, by string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE deletion_intents SET state = 'canceled', closed_at = now()
		WHERE asset_id = $1::uuid AND state = 'requested'`, assetID)
	if err != nil {
		return mapErr(err)
	}
	if tag.RowsAffected() == 0 {
		return lifecycle.ErrNotFound
	}
	return nil
}

// Overview implements lifecycle.Store.
func (s *Store) Overview(ctx context.Context, recent int) (lifecycle.Overview, error) {
	ov := lifecycle.Overview{ByStatus: map[lifecycle.Status]int{}, RecentScans: []lifecycle.ScanSummary{}}
	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM asset_integrity GROUP BY status`)
	if err != nil {
		return ov, mapErr(err)
	}
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			rows.Close()
			return ov, err
		}
		ov.ByStatus[lifecycle.Status(st)] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ov, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM asset_integrity WHERE quarantined),
		(SELECT count(*) FROM deletion_intents WHERE state = 'requested')`).Scan(&ov.Quarantined, &ov.OpenIntents); err != nil {
		return ov, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `SELECT id::text, state, checked, transitions, coalesce(error_code, ''), started_at, finished_at
		FROM integrity_scans ORDER BY started_at DESC, id LIMIT $1`, recent)
	if err != nil {
		return ov, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var sc lifecycle.ScanSummary
		if err := rows.Scan(&sc.ID, &sc.State, &sc.Checked, &sc.Transitions, &sc.ErrorCode, &sc.StartedAt, &sc.FinishedAt); err != nil {
			return ov, err
		}
		ov.RecentScans = append(ov.RecentScans, sc)
	}
	return ov, rows.Err()
}

// Asset implements lifecycle.Store.
func (s *Store) Asset(ctx context.Context, assetID string, limit int) (lifecycle.AssetView, error) {
	v := lifecycle.AssetView{Observations: []lifecycle.ObservationView{}, Events: []lifecycle.EventView{}}
	var st, cand *string
	var count *int
	var q *bool
	err := s.pool.QueryRow(ctx, `SELECT a.id::text, a.lifecycle, a.generation, a.current_revision, ai.status, ai.candidate_status,
			ai.candidate_count, ai.quarantined, ai.last_verified_at
		FROM assets a LEFT JOIN asset_integrity ai ON ai.asset_id = a.id AND ai.asset_revision = a.current_revision
		WHERE a.id = $1::uuid`, assetID).Scan(&v.AssetID, &v.Lifecycle, &v.Generation, &v.Revision, &st, &cand, &count, &q, &v.LastVerifiedAt)
	if err != nil {
		return v, mapErr(err)
	}
	v.Status = lifecycle.StatusActive
	if st != nil {
		v.Status = lifecycle.Status(*st)
	}
	if cand != nil {
		v.CandidateStatus = lifecycle.Status(*cand)
	}
	if count != nil {
		v.CandidateCount = *count
	}
	if q != nil {
		v.Quarantined = *q
	}
	var in lifecycle.Intent
	err = s.pool.QueryRow(ctx, `SELECT id::text, asset_id::text, requested_by, coalesce(reason, ''), state, created_at
		FROM deletion_intents WHERE asset_id = $1::uuid AND state = 'requested'`, assetID).Scan(&in.ID, &in.AssetID,
		&in.RequestedBy, &in.Reason, &in.State, &in.CreatedAt)
	switch {
	case err == nil:
		v.OpenIntent = &in
	case !errors.Is(err, pgx.ErrNoRows):
		return v, mapErr(err)
	}
	rows, err := s.pool.Query(ctx, `SELECT kind, scan_id::text, observed_at FROM integrity_observations
		WHERE asset_id = $1::uuid ORDER BY id DESC LIMIT $2`, assetID, limit)
	if err != nil {
		return v, mapErr(err)
	}
	for rows.Next() {
		var o lifecycle.ObservationView
		var k string
		if err := rows.Scan(&k, &o.ScanID, &o.ObservedAt); err != nil {
			rows.Close()
			return v, err
		}
		o.Kind = lifecycle.Kind(k)
		v.Observations = append(v.Observations, o)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return v, err
	}
	rows, err = s.pool.Query(ctx, `SELECT coalesce(from_status, ''), to_status, actor, reason, created_at FROM lifecycle_events
		WHERE asset_id = $1::uuid ORDER BY id DESC LIMIT $2`, assetID, limit)
	if err != nil {
		return v, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var e lifecycle.EventView
		if err := rows.Scan(&e.FromStatus, &e.ToStatus, &e.Actor, &e.Reason, &e.CreatedAt); err != nil {
			return v, err
		}
		v.Events = append(v.Events, e)
	}
	return v, rows.Err()
}
