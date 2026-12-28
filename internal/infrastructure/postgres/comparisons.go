package postgres

// S4 ACG comparison and external transfer approval persistence (migration
// 0022).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// ---- External transfer approval ---------------------------------------------

// TransferStore records external transfer approvals.
type TransferStore struct{ pool *pgxpool.Pool }

// NewTransferStore returns a TransferStore.
func NewTransferStore(pool *pgxpool.Pool) *TransferStore { return &TransferStore{pool: pool} }

const approvalColumns = `id::text, asset_id::text, scope, approved_by, approved_at, note, coalesce(revoked_by, ''), revoked_at`

func scanApproval(row pgx.Row) (transfer.Approval, error) {
	var a transfer.Approval
	err := row.Scan(&a.ID, &a.AssetID, &a.Scope, &a.ApprovedBy, &a.ApprovedAt, &a.Note, &a.RevokedBy, &a.RevokedAt)
	return a, err
}

// visibleAsset checks that the asset is active and owned by the viewer
// (any owner for an administrator).
func visibleAsset(ctx context.Context, q queryRower, v knowledge.Viewer, assetID string) error {
	if !corecontent.ValidUUID(assetID) {
		return fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	var ok bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM assets WHERE id = $1 AND lifecycle = 'active'
		AND ($2::text IS NULL OR owner_principal = $2::text) AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = assets.id AND qi.quarantined))`, assetID, ownerArg(v)).Scan(&ok); err != nil {
		return mapErr(err)
	}
	if !ok {
		return fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	return nil
}

// Approve grants scope external_model for an asset the viewer owns (or
// any asset for an administrator). An existing active approval is
// returned unchanged (created=false).
func (s *TransferStore) Approve(ctx context.Context, v knowledge.Viewer, assetID, note string) (transfer.Approval, bool, error) {
	if len(note) > 512 {
		return transfer.Approval{}, false, fmt.Errorf("%w: note too long", jobs.ErrInvalidArgument)
	}
	var out transfer.Approval
	created := false
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := visibleAsset(ctx, tx, v, assetID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM assets WHERE id = $1 FOR UPDATE`, assetID); err != nil {
			return mapErr(err)
		}
		// Native external transfer consent is explicitly the owner's choice.
		var nativeForeign bool
		if err:=tx.QueryRow(ctx,`SELECT source_type='core_native' AND owner_principal<>$2 FROM assets WHERE id=$1`,assetID,v.Principal).Scan(&nativeForeign);err!=nil{return err}
		if nativeForeign{return jobs.ErrNotFound}
		a, err := scanApproval(tx.QueryRow(ctx, `SELECT `+approvalColumns+` FROM asset_transfer_approvals
			WHERE asset_id = $1 AND scope = $2 AND revoked_at IS NULL`, assetID, transfer.ScopeExternalModel))
		if err == nil {
			out = a
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return mapErr(err)
		}
		out, err = scanApproval(tx.QueryRow(ctx, `INSERT INTO asset_transfer_approvals (asset_id, scope, approved_by, note)
			VALUES ($1, $2, $3, $4) RETURNING `+approvalColumns, assetID, transfer.ScopeExternalModel, v.Principal, note))
		created = err == nil
		return mapErr(err)
	})
	return out, created, err
}

// Revoke revokes the active approval (jobs.ErrNotFound when none).
func (s *TransferStore) Revoke(ctx context.Context, v knowledge.Viewer, assetID string) (transfer.Approval, error) {
	var out transfer.Approval
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := visibleAsset(ctx, tx, v, assetID); err != nil {
			return err
		}
		a, err := scanApproval(tx.QueryRow(ctx, `UPDATE asset_transfer_approvals SET revoked_by = $3, revoked_at = now()
			WHERE asset_id = $1 AND scope = $2 AND revoked_at IS NULL RETURNING `+approvalColumns,
			assetID, transfer.ScopeExternalModel, v.Principal))
		if err != nil {
			return mapErr(wrapNotFound(err, "active transfer approval"))
		}
		out = a
		return nil
	})
	return out, err
}

// Approval returns the newest approval of an asset visible to the viewer
// (active or revoked; jobs.ErrNotFound when there was never one).
func (s *TransferStore) Approval(ctx context.Context, v knowledge.Viewer, assetID string) (transfer.Approval, error) {
	if err := visibleAsset(ctx, s.pool, v, assetID); err != nil {
		return transfer.Approval{}, err
	}
	a, err := scanApproval(s.pool.QueryRow(ctx, `SELECT `+approvalColumns+` FROM asset_transfer_approvals
		WHERE asset_id = $1 AND scope = $2 ORDER BY approved_at DESC, id DESC LIMIT 1`, assetID, transfer.ScopeExternalModel))
	if err != nil {
		return transfer.Approval{}, mapErr(wrapNotFound(err, "transfer approval"))
	}
	return a, nil
}

// ExternalTransferApproved implements transfer.Checker: the asset is
// active and has an active approval of scope external_model.
func (s *TransferStore) ExternalTransferApproved(ctx context.Context, assetID string) (bool, error) {
	if !corecontent.ValidUUID(assetID) {
		return false, nil
	}
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM asset_transfer_approvals t JOIN assets a ON a.id = t.asset_id
		WHERE t.asset_id = $1 AND t.scope = $2 AND t.revoked_at IS NULL AND a.lifecycle = 'active'
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined))`,
		assetID, transfer.ScopeExternalModel).Scan(&ok)
	return ok, mapErr(err)
}

var _ transfer.Checker = (*TransferStore)(nil)

// ---- Comparison -----------------------------------------------------------

// ComparisonStore persists comparison runs, pairs and results.
type ComparisonStore struct {
	pool  *pgxpool.Pool
	steps *StepStore
}

// NewComparisonStore returns a ComparisonStore.
func NewComparisonStore(pool *pgxpool.Pool) *ComparisonStore {
	return &ComparisonStore{pool: pool, steps: NewStepStore(pool)}
}

// CandidateSetCandidates returns the candidates of a candidate set in
// retrieval order (whole-image candidates; artifact-level candidates are
// reported as whole-image references of their revision).
func (s *ComparisonStore) CandidateSetCandidates(ctx context.Context, setID string) ([]comparison.Candidate, error) {
	if !corecontent.ValidUUID(setID) {
		return nil, fmt.Errorf("%w: candidate set", jobs.ErrNotFound)
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text, asset_id::text, asset_revision FROM retrieval_candidates
		WHERE set_id = $1 ORDER BY ordinal`, setID)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (comparison.Candidate, error) {
		var c comparison.Candidate
		err := r.Scan(&c.CandidateID, &c.Image.AssetID, &c.Image.Revision)
		return c, err
	})
}

// RunPlan is what a comparison selection step commits.
type RunPlan = comparison.RunPlan

// CommitPairs is the fenced commit of a comparison selection (fan-out)
// step: the run, its pairs and the manifest with one child per pair (the
// child's input reference is the pair id).
func (s *ComparisonStore) CommitPairs(ctx context.Context, l jobs.Lease, p RunPlan) (comparison.Run, error) {
	if err := p.Origin.Validate(); err != nil {
		return comparison.Run{}, err
	}
	if (p.Outcome == jobs.BranchExpanded) != (len(p.Pairs) > 0) || len(p.Pairs) > comparison.MaxPairs {
		return comparison.Run{}, fmt.Errorf("%w: outcome %s with %d pairs", jobs.ErrInvalidArgument, p.Outcome, len(p.Pairs))
	}
	run := comparison.Run{Origin: comparison.ImageRef{AssetID: p.Origin.AssetID, Revision: p.Origin.Revision},
		CandidateSetID: p.CandidateSetID, ContractVersion: comparison.ContractVersion, MaxPairs: p.MaxPairs, Skipped: p.Skipped,
		Outcome: p.Outcome}
	_, err := s.steps.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if err := bindJob(job, p.Origin); err != nil {
			return StepResult{}, err
		}
		if err := lockStoredRevision(ctx, tx, p.Origin); err != nil {
			return StepResult{}, err
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO comparison_runs (origin_asset_id, origin_revision, origin_sha256, candidate_set_id, contract_version,
			    max_pairs, skipped_count, pair_count, outcome, reason, job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, NULLIF($4, '')::uuid, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING id::text`,
			p.Origin.AssetID, p.Origin.Revision, p.Origin.StoredSHA256[:], p.CandidateSetID, comparison.ContractVersion,
			p.MaxPairs, p.Skipped, len(p.Pairs), string(p.Outcome), p.Reason, job.ID, st.ID, st.Attempt, st.FencingToken).Scan(&run.ID); err != nil {
			return StepResult{}, mapErr(fmt.Errorf("postgres: insert comparison run: %w", err))
		}
		var children []jobs.BranchChild
		for _, pr := range p.Pairs {
			if pr.A.AssetID != p.Origin.AssetID || pr.A.Revision != p.Origin.Revision {
				return StepResult{}, fmt.Errorf("%w: every pair starts at the origin", jobs.ErrInvalidArgument)
			}
			if err := tx.QueryRow(ctx, `
				INSERT INTO comparison_pairs (run_id, pair_key, a_asset_id, a_revision, a_region_id, b_asset_id, b_revision,
				    b_region_id, candidate_id)
				VALUES ($1, $2, $3, $4, NULLIF($5, '')::uuid, $6, $7, NULLIF($8, '')::uuid, NULLIF($9, '')::uuid) RETURNING id::text`,
				run.ID, pr.Key, pr.A.AssetID, pr.A.Revision, pr.A.RegionID, pr.B.AssetID, pr.B.Revision, pr.B.RegionID,
				pr.CandidateID).Scan(&pr.ID); err != nil {
				return StepResult{}, mapErr(fmt.Errorf("postgres: insert comparison pair %s: %w", pr.Key, err))
			}
			run.Pairs = append(run.Pairs, comparison.PairView{Pair: pr, RunID: run.ID, State: comparison.StatePending})
			children = append(children, jobs.BranchChild{Key: pr.Key, InputRef: pr.ID})
		}
		res, _ := json.Marshal(map[string]any{"comparison_run_id": run.ID, "outcome": p.Outcome, "reason": p.Reason,
			"pair_count": len(p.Pairs), "skipped": p.Skipped, "candidate_set_id": p.CandidateSetID})
		return StepResult{Output: res, Branch: &BranchDecision{Outcome: p.Outcome, Children: children}}, nil
	})
	if err != nil {
		return comparison.Run{}, err
	}
	return run, nil
}

const pairColumns = `p.id::text, p.run_id::text, p.pair_key, p.a_asset_id::text, p.a_revision, coalesce(p.a_region_id::text, ''),
	p.b_asset_id::text, p.b_revision, coalesce(p.b_region_id::text, ''), coalesce(p.candidate_id::text, ''),
	r.profile_id, r.request_ref, r.policy_version, r.real_person,
	r.character_verdict, r.character_model_verdict, r.character_confidence, r.character_adjustment,
	r.work_verdict, r.work_model_verdict, r.work_confidence, r.work_adjustment,
	coalesce(r.evidence_duplicates_dropped, 0), coalesce(r.evidence_over_cap_dropped, 0),
	coalesce(cs.state, ''), coalesce(cs.error_code, '')`

// pairFrom joins a pair with its result and with the latest pair child
// step of the selection step that planned it (the child's input reference
// is the pair id). The step decides the state of a pair without a result.
const pairFrom = `comparison_pairs p
	JOIN comparison_runs cr ON cr.id = p.run_id
	LEFT JOIN comparison_results r ON r.pair_id = p.id
	LEFT JOIN LATERAL (SELECT s.state, s.error_code FROM job_steps s
	    WHERE s.parent_step_id = cr.step_id AND s.branch_input_ref = p.id::text
	    ORDER BY s.created_at DESC LIMIT 1) cs ON true`

// pairState is the state of a pair (comparison.PairView.State) from its
// result and its child step: judged with a result; without one, a failed
// step is refused (transfer_not_approved: nothing was sent) or failed, a
// canceled or superseded step is canceled, anything else is pending. The
// reason is the step's error code (or its state when canceled).
func pairState(judged bool, stepState, errorCode string) (string, string) {
	switch {
	case judged:
		return comparison.StateJudged, ""
	case stepState == string(jobs.StateFailed) && errorCode == comparison.ReasonTransferNotApproved:
		return comparison.StateRefused, errorCode
	case stepState == string(jobs.StateFailed):
		if errorCode == "" {
			errorCode = "failed"
		}
		return comparison.StateFailed, errorCode
	case stepState == string(jobs.StateCanceled) || stepState == string(jobs.StateSuperseded):
		return comparison.StateCanceled, stepState
	}
	return comparison.StatePending, ""
}

func scanPair(row pgx.Row) (comparison.PairView, error) {
	var p comparison.PairView
	var profile, reqRef, policy, cv, cmv, ca, wv, wmv, wa *string
	var real *bool
	var cc, wc *float64
	var stepState, stepCode string
	if err := row.Scan(&p.ID, &p.RunID, &p.Key, &p.A.AssetID, &p.A.Revision, &p.A.RegionID, &p.B.AssetID, &p.B.Revision,
		&p.B.RegionID, &p.CandidateID, &profile, &reqRef, &policy, &real, &cv, &cmv, &cc, &ca, &wv, &wmv, &wc, &wa,
		&p.Dropped.Duplicates, &p.Dropped.OverCap, &stepState, &stepCode); err != nil {
		return p, err
	}
	p.State, p.Reason = pairState(profile != nil, stepState, stepCode)
	if profile != nil {
		p.ProfileID, p.Policy, p.RealPerson = *profile, *policy, *real
		if reqRef != nil {
			p.RequestRef = *reqRef
		}
		p.Judgments = []comparison.Judgment{
			{Dimension: comparison.DimCharacter, Verdict: comparison.Verdict(*cv), ModelVerdict: comparison.Verdict(*cmv), Confidence: cc, Adjustment: *ca},
			{Dimension: comparison.DimWork, Verdict: comparison.Verdict(*wv), ModelVerdict: comparison.Verdict(*wmv), Confidence: wc, Adjustment: *wa},
		}
	}
	return p, nil
}

func (s *ComparisonStore) evidenceOf(ctx context.Context, pairID string) ([]comparison.Evidence, error) {
	rows, err := s.pool.Query(ctx, `SELECT dimension, relation, cue, image_side, note FROM comparison_evidence
		WHERE pair_id = $1 ORDER BY ordinal`, pairID)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (comparison.Evidence, error) {
		var e comparison.Evidence
		var dim, rel string
		err := r.Scan(&dim, &rel, &e.Cue, &e.Image, &e.Note)
		e.Dimension, e.Relation = comparison.Dimension(dim), comparison.Relation(rel)
		return e, err
	})
}

// Pair returns a pair with its result (internal use: workers).
func (s *ComparisonStore) Pair(ctx context.Context, id string) (comparison.PairView, error) {
	if !corecontent.ValidUUID(id) {
		return comparison.PairView{}, fmt.Errorf("%w: comparison pair", jobs.ErrNotFound)
	}
	p, err := scanPair(s.pool.QueryRow(ctx, `SELECT `+pairColumns+` FROM `+pairFrom+` WHERE p.id = $1`, id))
	if err != nil {
		return comparison.PairView{}, mapErr(wrapNotFound(err, "comparison pair"))
	}
	if p.State == comparison.StateJudged {
		if p.Evidence, err = s.evidenceOf(ctx, p.ID); err != nil {
			return comparison.PairView{}, err
		}
	}
	return p, nil
}

// visiblePairFilter: neither side quarantined (any viewer), and for a
// non-administrator both sides active and owned by the viewer.
const visiblePairFilter = `NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id IN (p.a_asset_id, p.b_asset_id) AND qi.quarantined)
	AND ($2::text IS NULL OR (
	EXISTS (SELECT 1 FROM assets x WHERE x.id = p.a_asset_id AND x.lifecycle = 'active' AND x.owner_principal = $2::text) AND
	EXISTS (SELECT 1 FROM assets x WHERE x.id = p.b_asset_id AND x.lifecycle = 'active' AND x.owner_principal = $2::text)))`

// PairView returns a pair visible to the viewer: both images must be
// visible to a non-administrator.
func (s *ComparisonStore) PairView(ctx context.Context, v knowledge.Viewer, id string) (comparison.PairView, error) {
	if !corecontent.ValidUUID(id) {
		return comparison.PairView{}, fmt.Errorf("%w: comparison pair", jobs.ErrNotFound)
	}
	p, err := scanPair(s.pool.QueryRow(ctx, `SELECT `+pairColumns+` FROM `+pairFrom+` WHERE p.id = $1 AND `+visiblePairFilter, id, ownerArg(v)))
	if err != nil {
		return comparison.PairView{}, mapErr(wrapNotFound(err, "comparison pair"))
	}
	if p.State == comparison.StateJudged {
		if p.Evidence, err = s.evidenceOf(ctx, p.ID); err != nil {
			return comparison.PairView{}, err
		}
	}
	return p, nil
}

// MaxComparisonRunsPage bounds a run listing.
const MaxComparisonRunsPage = 20

// Runs lists the newest comparison runs of an origin asset visible to the
// viewer, with their pairs. Pairs whose other image is not visible to the
// viewer are left out and counted in hidden.
func (s *ComparisonStore) Runs(ctx context.Context, v knowledge.Viewer, assetID string, limit int) ([]comparison.Run, int, error) {
	if err := visibleAsset(ctx, s.pool, v, assetID); err != nil {
		return nil, 0, err
	}
	if limit < 1 || limit > MaxComparisonRunsPage {
		limit = MaxComparisonRunsPage
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text, origin_asset_id::text, origin_revision, coalesce(candidate_set_id::text, ''),
		contract_version, max_pairs, skipped_count, outcome FROM comparison_runs
		WHERE origin_asset_id = $1 ORDER BY created_at DESC, id LIMIT $2`, assetID, limit)
	if err != nil {
		return nil, 0, mapErr(err)
	}
	runs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (comparison.Run, error) {
		var run comparison.Run
		var outcome string
		err := r.Scan(&run.ID, &run.Origin.AssetID, &run.Origin.Revision, &run.CandidateSetID, &run.ContractVersion,
			&run.MaxPairs, &run.Skipped, &outcome)
		run.Outcome = jobs.BranchOutcome(outcome)
		return run, err
	})
	if err != nil {
		return nil, 0, mapErr(err)
	}
	hidden := 0
	for i := range runs {
		var total int
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM comparison_pairs WHERE run_id = $1`, runs[i].ID).Scan(&total); err != nil {
			return nil, 0, mapErr(err)
		}
		rows, err := s.pool.Query(ctx, `SELECT `+pairColumns+` FROM `+pairFrom+` WHERE p.run_id = $1 AND `+visiblePairFilter+` ORDER BY p.pair_key`,
			runs[i].ID, ownerArg(v))
		if err != nil {
			return nil, 0, mapErr(err)
		}
		pairs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (comparison.PairView, error) { return scanPair(r) })
		if err != nil {
			return nil, 0, mapErr(err)
		}
		for j := range pairs {
			if pairs[j].State == comparison.StateJudged {
				if pairs[j].Evidence, err = s.evidenceOf(ctx, pairs[j].ID); err != nil {
					return nil, 0, err
				}
			}
		}
		runs[i].Pairs = pairs
		hidden += total - len(pairs)
	}
	return runs, hidden, nil
}

// PairResult is what a comparison pair child step commits.
type PairResult = comparison.ResultCommit

// CompletePair is the fenced commit of a comparison pair child step: the
// result, its evidence items and the comparison observations on the
// origin revision, then the step completion.
func (s *ComparisonStore) CompletePair(ctx context.Context, l jobs.Lease, r PairResult) error {
	if err := comparison.ValidateResult(r.Result); err != nil {
		return err
	}
	_, err := s.steps.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if err := bindJob(job, r.A); err != nil {
			return StepResult{}, err
		}
		if st.BranchInputRef != r.PairID {
			return StepResult{}, fmt.Errorf("%w: step input is pair %s, not %s", jobs.ErrInvalidArgument, st.BranchInputRef, r.PairID)
		}
		var aID, bID string
		var aRev, bRev int
		if err := tx.QueryRow(ctx, `SELECT a_asset_id::text, a_revision, b_asset_id::text, b_revision FROM comparison_pairs WHERE id = $1`,
			r.PairID).Scan(&aID, &aRev, &bID, &bRev); err != nil {
			return StepResult{}, mapErr(wrapNotFound(err, "comparison pair"))
		}
		if aID != r.A.AssetID || aRev != r.A.Revision || bID != r.B.AssetID || bRev != r.B.Revision {
			return StepResult{}, fmt.Errorf("%w: result does not match the planned pair", jobs.ErrInvalidArgument)
		}
		// Both compared revisions must still be active and stored with
		// the compared digests.
		for _, ref := range []corecontent.RevisionRef{r.A, r.B} {
			if err := lockStoredRevision(ctx, tx, ref); err != nil {
				return StepResult{}, err
			}
		}
		var obsIDs [2]*string
		for i, o := range []*evidence.Observation{r.CharacterObs, r.WorkObs} {
			if o == nil {
				continue
			}
			id, err := insertObservationTx(ctx, tx, st, *o, r.ObservationLinks)
			if err != nil {
				return StepResult{}, err
			}
			obsIDs[i] = &id
		}
		c, w := r.Result.Character, r.Result.Work
		if _, err := tx.Exec(ctx, `
			INSERT INTO comparison_results (pair_id, profile_id, contract_version, policy_version, a_sha256, b_sha256,
			    a_artifact_id, b_artifact_id, real_person, character_verdict, character_model_verdict, character_confidence,
			    character_adjustment, work_verdict, work_model_verdict, work_confidence, work_adjustment, request_ref,
			    character_observation_id, work_observation_id, job_id, step_id, attempt, fencing_token,
			    evidence_duplicates_dropped, evidence_over_cap_dropped)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, NULLIF($18, ''), $19, $20,
			    $21, $22, $23, $24, $25, $26)`,
			r.PairID, r.ProfileID, comparison.ContractVersion, comparison.PolicyVersion, r.A.StoredSHA256[:], r.B.StoredSHA256[:],
			r.AArtifactID, r.BArtifactID, r.Result.RealPersonDetected, string(c.Verdict), string(c.ModelVerdict), c.Confidence,
			c.Adjustment, string(w.Verdict), string(w.ModelVerdict), w.Confidence, w.Adjustment, r.RequestRef, obsIDs[0], obsIDs[1],
			job.ID, st.ID, st.Attempt, st.FencingToken, r.Result.Dropped.Duplicates, r.Result.Dropped.OverCap); err != nil {
			return StepResult{}, mapErr(fmt.Errorf("postgres: insert comparison result: %w", err))
		}
		for i, e := range r.Result.Evidence {
			if _, err := tx.Exec(ctx, `INSERT INTO comparison_evidence (pair_id, ordinal, dimension, relation, cue, image_side, note)
				VALUES ($1, $2, $3, $4, $5, $6, $7)`, r.PairID, i, string(e.Dimension), string(e.Relation), e.Cue, e.Image, e.Note); err != nil {
				return StepResult{}, mapErr(err)
			}
		}
		res, _ := json.Marshal(map[string]any{"pair_id": r.PairID, "character": c.Verdict, "work": w.Verdict,
			"real_person": r.Result.RealPersonDetected, "evidence": len(r.Result.Evidence), "evidence_dropped": r.Result.Dropped})
		return StepResult{Output: res}, nil
	})
	return err
}

var _ comparison.Store = (*ComparisonStore)(nil)
