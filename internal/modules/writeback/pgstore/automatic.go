package pgstore

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

var _ writeback.AutomationStore = (*Store)(nil)

func (s *Store) Bootstrap(ctx context.Context, enabled bool) error {
	return postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO writeback_settings(singleton,enabled,updated_by) VALUES(true,$1,'bootstrap') ON CONFLICT(singleton) DO NOTHING`, enabled)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO writeback_settings_events(revision,enabled,actor) SELECT revision,enabled,updated_by FROM writeback_settings WHERE singleton AND revision=1 ON CONFLICT DO NOTHING`)
		return err
	})
}
func (s *Store) Settings(ctx context.Context) (writeback.Settings, error) {
	var st writeback.Settings
	err := s.pool.QueryRow(ctx, `SELECT enabled,revision,updated_at,updated_by FROM writeback_settings WHERE singleton`).Scan(&st.Enabled, &st.Revision, &st.UpdatedAt, &st.UpdatedBy)
	return st, mapErr(err)
}
func (s *Store) SetEnabled(ctx context.Context, enabled bool, actor string) (writeback.Settings, error) {
	var st writeback.Settings
	if actor == "" || len(actor) > 64 {
		return st, writeback.ErrInvalidArgument
	}
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT enabled,revision,updated_at,updated_by FROM writeback_settings WHERE singleton FOR UPDATE`).Scan(&st.Enabled, &st.Revision, &st.UpdatedAt, &st.UpdatedBy); err != nil {
			return err
		}
		if st.Enabled == enabled {
			return nil
		}
		if err := tx.QueryRow(ctx, `UPDATE writeback_settings SET enabled=$1,revision=revision+1,updated_by=$2,updated_at=now() WHERE singleton RETURNING enabled,revision,updated_at,updated_by`, enabled, actor).Scan(&st.Enabled, &st.Revision, &st.UpdatedAt, &st.UpdatedBy); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO writeback_settings_events(revision,enabled,actor) VALUES($1,$2,$3)`, st.Revision, enabled, actor)
		return err
	})
	return st, mapErr(err)
}
func (s *Store) ClaimRequest(ctx context.Context, lease time.Duration) (writeback.Request, error) {
	var r writeback.Request
	err := s.pool.QueryRow(ctx, `WITH candidate AS (
      SELECT id FROM writeback_requests WHERE state IN ('queued','blocked','processing') AND due_at<=clock_timestamp()
      AND (state<>'processing' OR lease_until<clock_timestamp())
      ORDER BY due_at,id FOR UPDATE SKIP LOCKED LIMIT 1)
      UPDATE writeback_requests r SET state='processing',claim_token=gen_random_uuid(),lease_until=clock_timestamp()+make_interval(secs => $1::double precision),updated_at=now()
      FROM candidate c WHERE r.id=c.id
      RETURNING r.id::text,r.asset_id::text,r.asset_revision,r.asset_generation,r.snapshot_id::text,r.settings_revision,r.booru_instance_id,r.external_post_id,r.actor,r.claim_token::text,r.failures`, lease.Seconds()).Scan(&r.ID, &r.AssetID, &r.Revision, &r.Generation, &r.SnapshotID, &r.SettingsRevision, &r.Post.Instance, &r.Post.PostID, &r.Actor, &r.ClaimToken, &r.Failures)
	return r, mapErr(err)
}
func (s *Store) FinishRequest(ctx context.Context, r writeback.Request, state, reason string, failure bool, delay time.Duration) error {
	return postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		n := 0
		if failure {
			n = 1
		}
		result, err := tx.Exec(ctx, `UPDATE writeback_requests SET state=$3,reason=$4,failures=failures+$5,claim_token=NULL,lease_until=NULL,due_at=clock_timestamp()+make_interval(secs => $6::double precision),updated_at=now() WHERE id=$1::uuid AND claim_token=$2::uuid AND state='processing'`, r.ID, r.ClaimToken, state, reason, n, delay.Seconds())
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return writeback.ErrFenced
		}
		if state == "skipped" || state == "stale" || state == "failed" {
			_, err = tx.Exec(ctx, `UPDATE writeback_proposals SET state='superseded',error_code='request_closed',updated_at=now() WHERE request_id=$1::uuid AND state IN ('proposed','approved')`, r.ID)
		}
		return err
	})
}
func (s *Store) RequestSubject(ctx context.Context, r writeback.Request) (writeback.Subject, error) {
	sub, err := s.Subject(ctx, r.AssetID)
	if err != nil {
		return sub, err
	}
	if sub.Revision != r.Revision || sub.Generation != r.Generation || sub.Post != r.Post || sub.SnapshotID != r.SnapshotID {
		return sub, writeback.ErrFenced
	}
	// The immutable adopted snapshot is the only evidence source. Never read
	// an unrelated latest classification into an older authorized request.
	sub.TechnicalTags = nil
	sub.TechnicalPolicy = ""
	return sub, nil
}
func (s *Store) RequestProposals(ctx context.Context, id string) ([]writeback.Proposal, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+proposalCols+` FROM writeback_proposals WHERE request_id=$1::uuid ORDER BY created_at,id LIMIT 2000`, id)
	if err != nil {
		return nil, err
	}
	return collectProposals(rows)
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Both the transaction before sending and the immediate pre-HTTP check use
// exactly the same SQL predicate. No API/worker process-local policy cache.
func authorize(ctx context.Context, q queryRower, ids []string) (bool, error) {
	if len(ids) == 0 {
		return false, nil
	}
	var n int
	err := q.QueryRow(ctx, `SELECT count(*) FROM writeback_proposals p
      JOIN writeback_requests r ON r.id=p.request_id
      JOIN writeback_settings ws ON ws.singleton AND ws.enabled AND ws.revision=r.settings_revision
      JOIN assets a ON a.id=r.asset_id AND a.current_revision=r.asset_revision AND a.generation=r.asset_generation AND a.lifecycle='active'
      JOIN asset_revisions ar ON ar.asset_id=a.id AND ar.revision=r.asset_revision AND ar.lifecycle='active'
      JOIN asset_storage st ON st.asset_id=a.id AND st.asset_revision=ar.revision AND st.state='stored'
      JOIN booru_posts bp ON bp.id=st.booru_post_id AND bp.booru_instance_id=r.booru_instance_id AND bp.external_post_id=r.external_post_id
      WHERE p.id=ANY($1::uuid[]) AND p.op='add' AND p.state IN ('approved','sending')
      AND r.state IN ('processing','queued','blocked')
      AND p.asset_id=r.asset_id AND p.asset_revision=r.asset_revision AND p.asset_generation=r.asset_generation
      AND p.snapshot_id=r.snapshot_id AND p.booru_instance_id=r.booru_instance_id AND p.external_post_id=r.external_post_id
      AND r.snapshot_id=(SELECT id FROM semantic_snapshots WHERE asset_id=r.asset_id AND asset_revision=r.asset_revision ORDER BY snapshot_version DESC LIMIT 1)
      AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=r.asset_id AND ai.asset_revision=r.asset_revision AND ai.status<>'active')
      AND NOT EXISTS(SELECT 1 FROM writeback_suppressions sup WHERE sup.booru_instance_id=p.booru_instance_id AND sup.external_post_id=p.external_post_id AND sup.tag=p.tag)
      AND NOT EXISTS(SELECT 1 FROM writeback_incidents i WHERE i.booru_instance_id=p.booru_instance_id AND i.external_post_id=p.external_post_id AND i.state='open')
      AND (r.job_id IS NULL OR EXISTS(SELECT 1 FROM jobs j WHERE j.id=r.job_id AND j.writeback_revision=r.settings_revision AND NOT j.writeback_opt_out AND j.cancel_requested_at IS NULL))`, ids).Scan(&n)
	return n == len(ids), err
}
func (s *Store) AuthorizeProposals(ctx context.Context, ids []string) (bool, error) {
	return authorize(ctx, s.pool, ids)
}
func (s *Store) RequestCounts(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `SELECT state,count(*) FROM writeback_requests GROUP BY state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		out[k] = n
	}
	return out, rows.Err()
}
