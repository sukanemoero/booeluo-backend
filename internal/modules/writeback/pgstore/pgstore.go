// Package pgstore is the PostgreSQL implementation of writeback.Store
// (migration 0020_writeback; it also reads 0021 asset_integrity, 0011
// classifications and 0013 semantic snapshots).
package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

// Store implements writeback.Store.
type Store struct{ pool *pgxpool.Pool }

// New returns a Store.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var _ writeback.Store = (*Store)(nil)

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return writeback.ErrNotFound
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "22P02": // invalid uuid text
			return fmt.Errorf("%w: %s", writeback.ErrNotFound, pe.Message)
		case "23514", "22021", "22001":
			return fmt.Errorf("%w: %s", writeback.ErrInvalidArgument, pe.Message)
		case "23505":
			return fmt.Errorf("%w: %s", writeback.ErrConflict, pe.Message)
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

// Subject implements writeback.Store.
func (s *Store) Subject(ctx context.Context, assetID string) (writeback.Subject, error) {
	var sub writeback.Subject
	var inst, snapID, snapPolicy, techPolicy *string
	var post *int64
	var content []byte
	var tech []string
	err := s.pool.QueryRow(ctx, `
		SELECT a.id::text, a.current_revision, a.generation,
		       CASE WHEN ar.lifecycle <> 'active' THEN 'revision_' || ar.lifecycle ELSE a.lifecycle END,
		       coalesce(st.state, ''), bp.booru_instance_id, bp.external_post_id, coalesce(ai.status, ''),
		       ss.id::text, ss.policy_version, ss.content, ic.technical_tags, ic.policy_version
		FROM assets a
		JOIN asset_revisions ar ON ar.asset_id = a.id AND ar.revision = a.current_revision
		LEFT JOIN asset_storage st ON st.asset_id = a.id AND st.asset_revision = a.current_revision
		LEFT JOIN booru_posts bp ON bp.id = st.booru_post_id
		LEFT JOIN asset_integrity ai ON ai.asset_id = a.id AND ai.asset_revision = a.current_revision
		LEFT JOIN LATERAL (
			SELECT s.id, s.policy_version, s.content FROM semantic_snapshots s
			WHERE s.asset_id = a.id AND s.asset_revision = a.current_revision
			ORDER BY s.snapshot_version DESC LIMIT 1) ss ON true
		LEFT JOIN LATERAL (
			SELECT c.technical_tags, c.policy_version FROM image_measurements m
			JOIN image_classifications c ON c.measurement_id = m.id
			WHERE m.asset_id = a.id AND m.asset_revision = a.current_revision
			ORDER BY c.created_at DESC, c.policy_version DESC LIMIT 1) ic ON true
		WHERE a.id = $1::uuid`, assetID).Scan(&sub.AssetID, &sub.Revision, &sub.Generation, &sub.Lifecycle,
		&sub.StorageState, &inst, &post, &sub.Integrity, &snapID, &snapPolicy, &content, &tech, &techPolicy)
	if err != nil {
		return writeback.Subject{}, mapErr(err)
	}
	if inst != nil && post != nil {
		sub.Post, sub.HasPost = writeback.PostKey{Instance: *inst, PostID: *post}, true
	}
	if snapID != nil {
		sub.SnapshotID, sub.SnapshotPolicy, sub.SnapshotContent = *snapID, *snapPolicy, content
	}
	if techPolicy != nil {
		sub.TechnicalTags, sub.TechnicalPolicy = tech, *techPolicy
	}
	return sub, nil
}

const proposalCols = `id::text, booru_instance_id, external_post_id, asset_id::text, asset_revision, asset_generation,
	coalesce(snapshot_id::text, ''), domain, op, tag, policy_version, state, expected_tags, expected_change,
	coalesce(evidence::text, ''), attempt, coalesce(attempt_token::text, ''), coalesce(error_code, ''),
	coalesce(decided_by, ''), decided_at, coalesce(decision_note, ''), applied_at, created_at, updated_at, coalesce(request_id::text,'')`

func scanProposal(row pgx.Row) (writeback.Proposal, error) {
	var p writeback.Proposal
	var domain, op, state, evidence string
	var change *int64
	err := row.Scan(&p.ID, &p.Post.Instance, &p.Post.PostID, &p.AssetID, &p.AssetRevision, &p.AssetGeneration,
		&p.SnapshotID, &domain, &op, &p.Tag, &p.PolicyVersion, &state, &p.ExpectedTags, &change, &evidence,
		&p.Attempt, &p.AttemptToken, &p.ErrorCode, &p.DecidedBy, &p.DecidedAt, &p.DecisionNote, &p.AppliedAt,
		&p.CreatedAt, &p.UpdatedAt, &p.RequestID)
	if err != nil {
		return p, err
	}
	p.Domain, p.Op, p.State = writeback.Domain(domain), writeback.Op(op), writeback.State(state)
	if change != nil {
		p.ExpectedChange, p.HasChange = *change, true
	}
	if evidence != "" {
		p.Evidence = []byte(evidence)
	}
	return p, nil
}

func collectProposals(rows pgx.Rows) ([]writeback.Proposal, error) {
	defer rows.Close()
	var out []writeback.Proposal
	for rows.Next() {
		p, err := scanProposal(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

var openStates = []string{"proposed", "approved", "sending", "ambiguous"}

// Ledger implements writeback.Store.
func (s *Store) Ledger(ctx context.Context, k writeback.PostKey) (writeback.PostLedger, error) {
	l := writeback.PostLedger{Origins: map[string]writeback.Origin{}, Suppressed: map[string]string{}}
	rows, err := s.pool.Query(ctx, `SELECT tag, proposal_id::text, domain, state FROM writeback_tag_origins
		WHERE booru_instance_id = $1 AND external_post_id = $2`, k.Instance, k.PostID)
	if err != nil {
		return l, mapErr(err)
	}
	for rows.Next() {
		var o writeback.Origin
		var d string
		if err := rows.Scan(&o.Tag, &o.ProposalID, &d, &o.State); err != nil {
			rows.Close()
			return l, err
		}
		o.Domain = writeback.Domain(d)
		l.Origins[o.Tag] = o
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return l, err
	}
	rows, err = s.pool.Query(ctx, `SELECT tag, reason FROM writeback_suppressions
		WHERE booru_instance_id = $1 AND external_post_id = $2`, k.Instance, k.PostID)
	if err != nil {
		return l, mapErr(err)
	}
	for rows.Next() {
		var t, r string
		if err := rows.Scan(&t, &r); err != nil {
			rows.Close()
			return l, err
		}
		l.Suppressed[t] = r
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return l, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM writeback_incidents
		WHERE booru_instance_id = $1 AND external_post_id = $2 AND state = 'open')`, k.Instance, k.PostID).Scan(&l.OpenIncident); err != nil {
		return l, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `SELECT `+proposalCols+` FROM writeback_proposals
		WHERE booru_instance_id = $1 AND external_post_id = $2 AND state = ANY($3) ORDER BY created_at, id`,
		k.Instance, k.PostID, openStates)
	if err != nil {
		return l, mapErr(err)
	}
	l.Open, err = collectProposals(rows)
	return l, mapErr(err)
}

// InsertProposals implements writeback.Store.
func (s *Store) InsertProposals(ctx context.Context, ps []writeback.NewProposal) ([]writeback.Proposal, error) {
	var out []writeback.Proposal
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		out = out[:0]
		for _, p := range ps {
			if !p.Domain.Valid() || (p.Op != writeback.OpAdd && p.Op != writeback.OpRemove) {
				return fmt.Errorf("%w: domain/op", writeback.ErrInvalidArgument)
			}
			if _, err := writeback.SanitizeTag(p.Tag); err != nil {
				return err
			}
			state, by := "proposed", any(nil)
			var at any
			if p.AutoApprove {
				state, by, at = "approved", "policy:guarded_auto", time.Now().UTC()
			}
			var change any
			if p.HasChange {
				change = p.ExpectedChange
			}
			var ev any
			if len(p.Evidence) > 0 {
				ev = string(p.Evidence)
			}
			expected := p.ExpectedTags
			if expected == nil {
				expected = []string{}
			}
			row := tx.QueryRow(ctx, `
				INSERT INTO writeback_proposals (booru_instance_id, external_post_id, asset_id, asset_revision,
					asset_generation, snapshot_id, domain, op, tag, policy_version, state, expected_tags, expected_change,
					evidence, decided_by, decided_at, request_id)
				VALUES ($1, $2, $3::uuid, $4, $5, $6::uuid, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, $15, $16, $17::uuid)
				ON CONFLICT DO NOTHING
				RETURNING `+proposalCols,
				p.Post.Instance, p.Post.PostID, p.AssetID, p.AssetRevision, p.AssetGeneration, nullStr(p.SnapshotID),
				string(p.Domain), string(p.Op), p.Tag, p.PolicyVersion, state, expected, change, ev, by, at, nullStr(p.RequestID))
			got, err := scanProposal(row)
			if errors.Is(err, pgx.ErrNoRows) {
				continue // open slot taken
			}
			if err != nil {
				return mapErr(err)
			}
			out = append(out, got)
		}
		return nil
	})
	return out, err
}

// Proposal implements writeback.Store.
func (s *Store) Proposal(ctx context.Context, id string) (writeback.Proposal, error) {
	p, err := scanProposal(s.pool.QueryRow(ctx, `SELECT `+proposalCols+` FROM writeback_proposals WHERE id = $1::uuid`, id))
	return p, mapErr(err)
}

// Proposals implements writeback.Store.
func (s *Store) Proposals(ctx context.Context, f writeback.ProposalFilter) ([]writeback.Proposal, error) {
	states := make([]string, len(f.States))
	for i, st := range f.States {
		states[i] = string(st)
	}
	var inst any
	var post any
	if f.Post != nil {
		inst, post = f.Post.Instance, f.Post.PostID
	}
	rows, err := s.pool.Query(ctx, `SELECT `+proposalCols+` FROM writeback_proposals p
		WHERE (cardinality($1::text[]) = 0 OR state = ANY($1))
		  AND ($2::uuid IS NULL OR asset_id = $2::uuid)
		  AND ($3::text IS NULL OR (booru_instance_id = $3 AND external_post_id = $4))
		  AND ($5::uuid IS NULL OR (created_at, id) > (SELECT created_at, id FROM writeback_proposals WHERE id = $5::uuid))
		ORDER BY created_at, id LIMIT $6`, states, nullStr(f.AssetID), inst, post, nullStr(f.After), f.Limit)
	if err != nil {
		return nil, mapErr(err)
	}
	out, err := collectProposals(rows)
	return out, mapErr(err)
}

// Decide implements writeback.Store.
func (s *Store) Decide(ctx context.Context, id string, approve bool, by, note string) (writeback.Proposal, error) {
	var out writeback.Proposal
	err := postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		cur, err := scanProposal(tx.QueryRow(ctx, `SELECT `+proposalCols+` FROM writeback_proposals WHERE id = $1::uuid FOR UPDATE`, id))
		if err != nil {
			return mapErr(err)
		}
		if cur.State != writeback.StateProposed && !(!approve && cur.RequestID != "" && cur.State == writeback.StateApproved) {
			return fmt.Errorf("%w: proposal is %s", writeback.ErrConflict, cur.State)
		}
		state := "rejected"
		if approve {
			state = "approved"
		}
		out, err = scanProposal(tx.QueryRow(ctx, `UPDATE writeback_proposals SET state = $2, decided_by = $3, decided_at = now(),
			decision_note = $4, updated_at = now() WHERE id = $1::uuid RETURNING `+proposalCols, id, state, by, nullStr(note)))
		if err != nil {
			return mapErr(err)
		}
		if !approve && cur.Op == writeback.OpAdd {
			_, err = tx.Exec(ctx, `INSERT INTO writeback_suppressions (booru_instance_id, external_post_id, tag, reason,
				source_proposal_id, created_by) VALUES ($1, $2, $3, 'owner_rejected', $4::uuid, $5) ON CONFLICT DO NOTHING`,
				cur.Post.Instance, cur.Post.PostID, cur.Tag, cur.ID, by)
			return mapErr(err)
		}
		return nil
	})
	return out, err
}

func stateStrings(ss []writeback.State) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = string(s)
	}
	return out
}

// SetStates implements writeback.Store.
func (s *Store) SetStates(ctx context.Context, ids []string, from []writeback.State, to writeback.ProposalUpdate) (int, error) {
	if to.State == writeback.StateApplied || !to.State.Valid() {
		return 0, fmt.Errorf("%w: target state %q", writeback.ErrInvalidArgument, to.State)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE writeback_proposals SET state = $3, error_code = $4, updated_at = now()
		WHERE id = ANY($1::uuid[]) AND state = ANY($2)`, ids, stateStrings(from), string(to.State), nullStr(to.ErrorCode))
	if err != nil {
		return 0, mapErr(err)
	}
	return int(tag.RowsAffected()), nil
}

// RefreshExpectation implements writeback.Store.
func (s *Store) RefreshExpectation(ctx context.Context, ids []string, tags []string, change int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE writeback_proposals SET expected_tags = $2, expected_change = $3, updated_at = now()
		WHERE id = ANY($1::uuid[]) AND state IN ('proposed', 'approved')`, ids, tags, change)
	return mapErr(err)
}

// BeginAttempt implements writeback.Store.
func (s *Store) BeginAttempt(ctx context.Context, a writeback.Attempt) error {
	return postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if a.Automatic {
			if a.Op != writeback.OpAdd || !a.Guarded {
				return writeback.ErrFenced
			}
			if _, err := tx.Exec(ctx, `SELECT revision FROM writeback_settings WHERE singleton FOR SHARE`); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, a.Post.String()); err != nil {
				return err
			}
			allowed, err := authorize(ctx, tx, a.ProposalIDs)
			if err != nil {
				return err
			}
			if !allowed {
				return writeback.ErrFenced
			}
			var pending bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM writeback_proposals WHERE booru_instance_id=$1 AND external_post_id=$2 AND state IN ('sending','ambiguous'))`, a.Post.Instance, a.Post.PostID).Scan(&pending); err != nil {
				return err
			}
			if pending {
				return writeback.ErrConflict
			}
		}
		rows, err := tx.Query(ctx, `SELECT id::text, state, booru_instance_id, external_post_id, asset_id::text,
				asset_revision, asset_generation, op, tag
			FROM writeback_proposals WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, a.ProposalIDs)
		if err != nil {
			return mapErr(err)
		}
		type lock struct {
			state, inst, asset, op, tag string
			post, gen                   int64
			rev                         int
		}
		var locked []lock
		for rows.Next() {
			var l lock
			if err := rows.Scan(new(string), &l.state, &l.inst, &l.post, &l.asset, &l.rev, &l.gen, &l.op, &l.tag); err != nil {
				rows.Close()
				return err
			}
			locked = append(locked, l)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(locked) != len(a.ProposalIDs) {
			return fmt.Errorf("%w: unknown proposal", writeback.ErrConflict)
		}
		for _, l := range locked {
			if l.state != "approved" || l.inst != a.Post.Instance || l.post != a.Post.PostID || l.op != string(a.Op) {
				return fmt.Errorf("%w: proposal not approved for this post/op", writeback.ErrConflict)
			}
			var gen int64
			var lifecycle string
			var rev int
			if err := tx.QueryRow(ctx, `SELECT generation, lifecycle, current_revision FROM assets WHERE id = $1::uuid FOR SHARE`,
				l.asset).Scan(&gen, &lifecycle, &rev); err != nil {
				return mapErr(err)
			}
			if gen != l.gen || lifecycle != "active" || rev != l.rev {
				return fmt.Errorf("%w: asset %s", writeback.ErrFenced, l.asset)
			}
		}
		var frozen bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM writeback_incidents
			WHERE booru_instance_id = $1 AND external_post_id = $2 AND state = 'open')`, a.Post.Instance, a.Post.PostID).Scan(&frozen); err != nil {
			return mapErr(err)
		}
		if frozen {
			return fmt.Errorf("%w: post has an open incident", writeback.ErrConflict)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO writeback_attempts (attempt_token, booru_instance_id, external_post_id,
				proposal_ids, mode, guarded, op, tags, expected_tags)
			VALUES ($1::uuid, $2, $3, $4::uuid[], $5, $6, $7, $8, $9)`, a.Token, a.Post.Instance, a.Post.PostID,
			a.ProposalIDs, string(a.Mode), a.Guarded, string(a.Op), a.Tags, a.ExpectedTags); err != nil {
			return mapErr(err)
		}
		_, err = tx.Exec(ctx, `UPDATE writeback_proposals SET state = 'sending', attempt = attempt + 1,
			attempt_token = $2::uuid, error_code = NULL, updated_at = now() WHERE id = ANY($1::uuid[])`, a.ProposalIDs, a.Token)
		return mapErr(err)
	})
}

// FinishAttempt implements writeback.Store.
func (s *Store) FinishAttempt(ctx context.Context, r writeback.AttemptResult) error {
	return postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var inst string
		var post int64
		var rbTags any
		var rbChange any
		if r.HasReadback {
			rbTags, rbChange = r.ReadbackTags, r.ReadbackChange
			if r.ReadbackTags == nil {
				rbTags = []string{}
			}
		}
		var status any
		if r.HTTPStatus > 0 {
			status = r.HTTPStatus
		}
		err := tx.QueryRow(ctx, `UPDATE writeback_attempts SET outcome = $2, http_status = $3, error_code = $4,
				readback_tags = coalesce($5, readback_tags), readback_change = coalesce($6, readback_change), finished_at = now()
			WHERE attempt_token = $1::uuid RETURNING booru_instance_id, external_post_id`,
			r.Token, r.Outcome, status, nullStr(r.ErrorCode), rbTags, rbChange).Scan(&inst, &post)
		if err != nil {
			return mapErr(err)
		}
		for id, u := range r.States {
			// Reconciliation must never reopen an obsolete automatic request.
			// Keep legacy direct-service tests compatible, but terminalize
			// legacy approvals when runtime settings have been initialized.
			if u.State == writeback.StateApproved {
				var requestID string
				if err := tx.QueryRow(ctx, `SELECT coalesce(request_id::text,'') FROM writeback_proposals WHERE id=$1::uuid`, id).Scan(&requestID); err != nil {
					return err
				}
				if requestID != "" {
					ok, err := authorize(ctx, tx, []string{id})
					if err != nil {
						return err
					}
					if !ok {
						u = writeback.ProposalUpdate{State: writeback.StateSuperseded, ErrorCode: "request_closed"}
					}
				} else {
					var initialized bool
					if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM writeback_settings)`).Scan(&initialized); err != nil {
						return err
					}
					if initialized {
						u = writeback.ProposalUpdate{State: writeback.StateSuperseded, ErrorCode: "legacy_not_authorized"}
					}
				}
			}
			if !u.State.Valid() {
				return fmt.Errorf("%w: state %q", writeback.ErrInvalidArgument, u.State)
			}
			if _, err := tx.Exec(ctx, `UPDATE writeback_proposals SET state = $3, error_code = $4,
					applied_at = CASE WHEN $3 = 'applied' THEN now() ELSE applied_at END, updated_at = now()
				WHERE id = $1::uuid AND attempt_token = $2::uuid AND state IN ('sending', 'ambiguous')`,
				id, r.Token, string(u.State), nullStr(u.ErrorCode)); err != nil {
				return mapErr(err)
			}
		}
		for _, o := range r.AddedOrigins {
			if _, err := tx.Exec(ctx, `INSERT INTO writeback_tag_origins (booru_instance_id, external_post_id, tag,
					proposal_id, domain, state, applied_at) VALUES ($1, $2, $3, $4::uuid, $5, 'present', now())
				ON CONFLICT (booru_instance_id, external_post_id, tag) DO UPDATE SET proposal_id = EXCLUDED.proposal_id,
					domain = EXCLUDED.domain, state = 'present', applied_at = now(), updated_at = now()`,
				inst, post, o.Tag, o.ProposalID, string(o.Domain)); err != nil {
				return mapErr(err)
			}
		}
		if len(r.RemovedOrigins) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE writeback_tag_origins SET state = 'removed_by_booeluo', updated_at = now()
				WHERE booru_instance_id = $1 AND external_post_id = $2 AND tag = ANY($3) AND state = 'present'`,
				inst, post, r.RemovedOrigins); err != nil {
				return mapErr(err)
			}
		}
		for _, in := range r.Incidents {
			if _, err := tx.Exec(ctx, `INSERT INTO writeback_incidents (booru_instance_id, external_post_id, kind,
					attempt_token, tags) VALUES ($1, $2, $3, $4::uuid, $5)`, inst, post, in.Kind, r.Token, in.Tags); err != nil {
				return mapErr(err)
			}
		}
		return nil
	})
}

const attemptCols = `a.attempt_token::text, a.booru_instance_id, a.external_post_id, a.proposal_ids::text[], a.mode,
	a.guarded, a.op, a.tags, a.expected_tags, coalesce(a.outcome, ''), coalesce(a.http_status, 0),
	coalesce(a.error_code, ''), coalesce(a.readback_tags, '{}'), a.sent_at`

// Unfinished implements writeback.Store.
func (s *Store) Unfinished(ctx context.Context, olderThan time.Duration, limit int) ([]writeback.Attempt, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+attemptCols+` FROM writeback_attempts a
		WHERE EXISTS (SELECT 1 FROM writeback_proposals p WHERE p.attempt_token = a.attempt_token
			AND (p.state = 'ambiguous' OR (p.state = 'sending' AND a.sent_at < now() - make_interval(secs => $1))))
		ORDER BY a.sent_at, a.attempt_token LIMIT $2`, olderThan.Seconds(), limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []writeback.Attempt
	for rows.Next() {
		var a writeback.Attempt
		var mode, op string
		if err := rows.Scan(&a.Token, &a.Post.Instance, &a.Post.PostID, &a.ProposalIDs, &mode, &a.Guarded, &op,
			&a.Tags, &a.ExpectedTags, &a.Outcome, &a.HTTPStatus, &a.ErrorCode, &a.ReadbackTags, &a.SentAt); err != nil {
			return nil, err
		}
		a.Mode, a.Op = writeback.Mode(mode), writeback.Op(op)
		out = append(out, a)
	}
	return out, rows.Err()
}

// PostsWithOrigins implements writeback.Store.
func (s *Store) PostsWithOrigins(ctx context.Context, after writeback.PostKey, limit int) ([]writeback.PostKey, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT booru_instance_id, external_post_id FROM writeback_tag_origins
		WHERE state = 'present' AND (booru_instance_id, external_post_id) > ($1, $2)
		ORDER BY 1, 2 LIMIT $3`, after.Instance, after.PostID, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []writeback.PostKey
	for rows.Next() {
		var k writeback.PostKey
		if err := rows.Scan(&k.Instance, &k.PostID); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// ObserveExternalRemovals implements writeback.Store.
func (s *Store) ObserveExternalRemovals(ctx context.Context, k writeback.PostKey, tags []string) error {
	return postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			WITH gone AS (
				UPDATE writeback_tag_origins SET state = 'removed_externally', updated_at = now()
				WHERE booru_instance_id = $1 AND external_post_id = $2 AND tag = ANY($3) AND state = 'present'
				RETURNING tag, proposal_id)
			INSERT INTO writeback_suppressions (booru_instance_id, external_post_id, tag, reason, source_proposal_id, created_by)
			SELECT $1, $2, tag, 'user_removed', proposal_id, 'writeback:reconcile' FROM gone
			ON CONFLICT DO NOTHING`, k.Instance, k.PostID, tags)
		return mapErr(err)
	})
}

// SetCapability implements writeback.Store.
func (s *Store) SetCapability(ctx context.Context, c writeback.Capability) error {
	var v any
	if c.GuardVersion > 0 {
		v = c.GuardVersion
	}
	detail := c.Detail
	if len(detail) > 256 {
		detail = detail[:256]
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO writeback_capabilities (booru_instance_id, guard_version, verified, detail, checked_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (booru_instance_id) DO UPDATE SET guard_version = EXCLUDED.guard_version, verified = EXCLUDED.verified,
			detail = EXCLUDED.detail, checked_at = now()`, c.Instance, v, c.Verified, detail)
	return mapErr(err)
}

// Capability implements writeback.Store.
func (s *Store) Capability(ctx context.Context, instance string) (writeback.Capability, error) {
	c := writeback.Capability{Instance: instance}
	var v *int
	err := s.pool.QueryRow(ctx, `SELECT guard_version, verified, detail, checked_at FROM writeback_capabilities
		WHERE booru_instance_id = $1`, instance).Scan(&v, &c.Verified, &c.Detail, &c.CheckedAt)
	if err != nil {
		return writeback.Capability{}, mapErr(err)
	}
	if v != nil {
		c.GuardVersion = *v
	}
	return c, nil
}

// Stats implements writeback.Store.
func (s *Store) Stats(ctx context.Context) (writeback.Stats, error) {
	st := writeback.Stats{ByState: map[writeback.State]int{}}
	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM writeback_proposals GROUP BY state`)
	if err != nil {
		return st, mapErr(err)
	}
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			rows.Close()
			return st, err
		}
		st.ByState[writeback.State(state)] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	err = s.pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM writeback_incidents WHERE state = 'open'),
			(SELECT count(*) FROM writeback_suppressions),
			(SELECT count(*) FROM writeback_tag_origins WHERE state = 'present')`).Scan(&st.OpenIncidents, &st.Suppressions, &st.Origins)
	return st, mapErr(err)
}

const incidentCols = `id::text, booru_instance_id, external_post_id, kind, coalesce(attempt_token::text, ''), tags, state,
	coalesce(resolved_by, ''), coalesce(resolution_note, ''), created_at, resolved_at`

func scanIncident(row pgx.Row) (writeback.Incident, error) {
	var in writeback.Incident
	err := row.Scan(&in.ID, &in.Post.Instance, &in.Post.PostID, &in.Kind, &in.AttemptToken, &in.Tags, &in.State,
		&in.ResolvedBy, &in.Note, &in.CreatedAt, &in.ResolvedAt)
	return in, err
}

// Incidents implements writeback.Store.
func (s *Store) Incidents(ctx context.Context, openOnly bool, limit int) ([]writeback.Incident, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+incidentCols+` FROM writeback_incidents
		WHERE (NOT $1 OR state = 'open') ORDER BY created_at DESC, id LIMIT $2`, openOnly, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []writeback.Incident
	for rows.Next() {
		in, err := scanIncident(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, rows.Err()
}

// ResolveIncident implements writeback.Store.
func (s *Store) ResolveIncident(ctx context.Context, id, by, note string) (writeback.Incident, error) {
	in, err := scanIncident(s.pool.QueryRow(ctx, `UPDATE writeback_incidents SET state = 'resolved', resolved_by = $2,
		resolution_note = $3, resolved_at = now() WHERE id = $1::uuid AND state = 'open' RETURNING `+incidentCols,
		id, by, nullStr(note)))
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		if e2 := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM writeback_incidents WHERE id = $1::uuid)`, id).Scan(&exists); e2 != nil {
			return in, mapErr(e2)
		}
		if exists {
			return in, fmt.Errorf("%w: incident already resolved", writeback.ErrConflict)
		}
		return in, writeback.ErrNotFound
	}
	return in, mapErr(err)
}
