package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Plan-extension runtime (S2): readiness of optional dependencies and
// fan-in, typed failure history, and the generic fenced result commit with
// fan-out expansion. Semantics: internal/core/jobs/plan_branches.go and
// jobs.Ready / jobs.SettleJob (the SQL below implements jobs.Ready).

// readyPredicate is the SQL form of jobs.Ready for a step aliased s: a
// pending step whose required (static) dependencies succeeded, whose
// optional dependencies are terminal and, for a fan-in step whose parent
// succeeded, whose parent's manifest exists, matches the persisted
// children, and whose children are all terminal (and succeeded unless the
// manifest's children are optional). Dependencies resolve among static
// steps only (parent_step_id IS NULL): children share their template name.
const readyPredicate = `(s.state = 'pending'
	AND NOT EXISTS (SELECT 1 FROM job_steps d
	    WHERE d.job_id = s.job_id AND d.parent_step_id IS NULL
	      AND d.name = ANY (s.depends_on) AND d.state <> 'succeeded')
	AND NOT EXISTS (SELECT 1 FROM job_steps d
	    WHERE d.job_id = s.job_id AND d.parent_step_id IS NULL
	      AND d.name = ANY (s.optional_depends_on)
	      AND d.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded'))
	AND (s.fan_in_of IS NULL OR EXISTS (SELECT 1 FROM job_steps p
	    WHERE p.job_id = s.job_id AND p.parent_step_id IS NULL AND p.name = s.fan_in_of
	      AND (p.state IN ('failed', 'canceled', 'superseded')
	        OR (p.state = 'succeeded' AND EXISTS (SELECT 1 FROM job_step_branches b
	            WHERE b.step_id = p.id
	              AND b.child_count = (SELECT count(*) FROM job_steps c WHERE c.parent_step_id = p.id)
	              AND NOT EXISTS (SELECT 1 FROM job_steps c WHERE c.parent_step_id = p.id
	                  AND (c.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded')
	                    OR (NOT b.children_optional AND c.state <> 'succeeded')))))))))`

// fanInBlockedPredicate selects a pending fan-in step (alias s) that can
// never become ready: its parent succeeded but has no manifest, the
// children do not match the manifest, or a required child ended without
// success (jobs.SettleJob decides the outcome).
const fanInBlockedPredicate = `(s.state = 'pending' AND s.fan_in_of IS NOT NULL AND EXISTS (
	SELECT 1 FROM job_steps p
	WHERE p.job_id = s.job_id AND p.parent_step_id IS NULL AND p.name = s.fan_in_of AND p.state = 'succeeded'
	  AND (NOT EXISTS (SELECT 1 FROM job_step_branches b WHERE b.step_id = p.id)
	    OR EXISTS (SELECT 1 FROM job_step_branches b WHERE b.step_id = p.id
	        AND (b.child_count <> (SELECT count(*) FROM job_steps c WHERE c.parent_step_id = p.id)
	          OR (NOT b.children_optional AND EXISTS (SELECT 1 FROM job_steps c
	              WHERE c.parent_step_id = p.id AND c.state IN ('failed', 'canceled', 'superseded'))))))))`

// classOf returns the failure class recorded for f: its own class, else
// the class of a runtime-assigned code, else transient for a transient
// failure. A permanent failure without a class stays unclassified
// (handlers should set jobs.Failure.Class).
func classOf(f jobs.Failure) jobs.FailureClass {
	if f.Class != "" {
		return f.Class
	}
	switch f.Code {
	case jobs.CodeLeaseExpired, jobs.CodeRedispatchExhausted:
		return jobs.ClassTransient
	case jobs.CodeDispatchInvalid:
		return jobs.ClassInvalidInput
	case jobs.CodeFanInInconsistent:
		return jobs.ClassDataIntegrity
	case jobs.CodeDependencyFailed, jobs.CodeDependencyCanceled, jobs.CodeInputInvalidated:
		return ""
	}
	if f.Category == jobs.CategoryTransient {
		return jobs.ClassTransient
	}
	return ""
}

// recordFailure appends one row to the safe failure history
// (job_step_failures) for st's current attempt. due is the scheduled retry
// time (nil: no retry scheduled). The message passes jobs.SafeMessage.
func recordFailure(ctx context.Context, tx pgx.Tx, st jobs.Step, f jobs.Failure, due *time.Time) error {
	if f.Class == "" || f.Class.Category() != f.Category {
		return nil // unclassified or inconsistent: the step row keeps the error
	}
	next := f.Class.DefaultNextAction()
	retryable := due != nil
	if retryable {
		next = jobs.NextRetryScheduled
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO job_step_failures (job_id, step_id, attempt, fencing_token, failure_class, error_category,
		                               error_code, source, message, retryable, next_action, next_retry_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		st.JobID, st.ID, st.Attempt, st.FencingToken, f.Class, f.Category, f.Code, st.Name,
		jobs.SafeMessage(f.Message), retryable, next, due)
	if err != nil {
		return fmt.Errorf("postgres: record failure history: %w", err)
	}
	return nil
}

// Step result bounds.
const MaxStepResultBytes = 16 << 10

// BranchDecision is a fan-out step's expansion decision, committed with
// its result (jobs.BranchManifest without the identities the store fills
// in).
type BranchDecision struct {
	Outcome  jobs.BranchOutcome
	Children []jobs.BranchChild
}

// StepResult is what a generic step commit records.
type StepResult struct {
	// Output is the step's bounded JSON object result (job_step_results),
	// or nil for none. It must carry identities and small values only (no
	// image bytes, prompts, secrets or URLs).
	Output json.RawMessage
	// Branch is required exactly for a fan-out step (its plan StepSpec
	// has FanOut) and must be nil otherwise.
	Branch *BranchDecision
}

// CommittedStep reports a generic completion.
type CommittedStep struct {
	Job  jobs.Job
	Step jobs.Step
	// Children are the child steps created by a fan-out expansion.
	Children []jobs.Step
}

// StepTx is the domain part of a generic step commit, run inside the
// fenced transaction after the lease, cancellation and input checks and
// before the step is marked succeeded. It writes the step's domain rows
// (for example attributes, observations or vectors) with tx and returns
// the result to record. Returning an error rolls everything back.
type StepTx func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error)

// CompleteStep commits a step result without domain rows (CompleteStepWith
// with a function returning res).
func (s *StepStore) CompleteStep(ctx context.Context, l jobs.Lease, res StepResult) (CommittedStep, error) {
	return s.CompleteStepWith(ctx, l, func(context.Context, pgx.Tx, jobs.Job, jobs.Step) (StepResult, error) {
		return res, nil
	})
}

// CompleteStepWith is the generic fenced result commit of a step: in one
// transaction it locks the job, verifies the lease (owner, fencing token,
// dispatch generation, unexpired: jobs.ErrFenced / jobs.ErrStaleDispatch /
// jobs.ErrLeaseLost), honors a cancel request (the step becomes canceled,
// jobs.ErrCanceled, fn is not called), verifies that the bound input is
// still active (jobs.ErrInputInvalidated), runs fn, then records the
// result row, marks the step succeeded and, for a fan-out step, writes the
// branch manifest and exactly its children (pending, depending on the
// parent) in the same commit, appends the events and refreshes the job
// state. A fan-out step commits at most one manifest: the fenced attempt
// is the only writer, and job_step_branches has one row per step.
func (s *StepStore) CompleteStepWith(ctx context.Context, l jobs.Lease, fn StepTx) (CommittedStep, error) {
	if fn == nil {
		return CommittedStep{}, fmt.Errorf("%w: commit function is required", jobs.ErrInvalidArgument)
	}
	var out CommittedStep
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		out = CommittedStep{}
		job, err := getJob(ctx, tx, l.JobID, true)
		if err != nil {
			return err
		}
		st, err := checkLease(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: result rejected", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		active, err := inputActive(ctx, tx, job)
		if err != nil {
			return err
		}
		if !active {
			return fmt.Errorf("%w: asset revision or generation changed", jobs.ErrInputInvalidated)
		}
		res, err := fn(ctx, tx, job, st)
		if err != nil {
			return err
		}
		spec, err := planStep(job, st)
		if err != nil {
			return err
		}
		if len(res.Output) > 0 {
			if err := validResultObject(res.Output); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO job_step_results (step_id, job_id, attempt, fencing_token, result)
				VALUES ($1, $2, $3, $4, $5)`, st.ID, job.ID, st.Attempt, st.FencingToken, []byte(res.Output)); err != nil {
				return mapErr(fmt.Errorf("postgres: write step result: %w", err))
			}
		}
		if err := enqueueSnapshotWriteback(ctx, tx, job, st, res.Output); err != nil {
			return err
		}
		var manifest *jobs.BranchManifest
		switch {
		case spec.FanOut == nil && res.Branch != nil:
			return fmt.Errorf("%w: step %s is not a fan-out step", jobs.ErrInvalidArgument, st.Name)
		case spec.FanOut != nil && res.Branch == nil:
			return fmt.Errorf("%w: fan-out step %s must commit a branch decision", jobs.ErrInvalidArgument, st.Name)
		case spec.FanOut != nil:
			m := jobs.BranchManifest{JobID: job.ID, ParentStepID: st.ID, ParentStep: st.Name, Kind: spec.FanOut.Kind,
				Outcome: res.Branch.Outcome, Children: res.Branch.Children, Attempt: st.Attempt, FencingToken: st.FencingToken}
			if err := m.Validate(*spec.FanOut); err != nil {
				return err
			}
			manifest = &m
		}
		if _, err := tx.Exec(ctx, `
			UPDATE job_steps SET state = 'succeeded', lease_owner = NULL, lease_expires_at = NULL,
			       error_category = NULL, error_code = NULL, error_message = NULL,
			       finished_at = now(), updated_at = now()
			WHERE id = $1`, st.ID); err != nil {
			return err
		}
		ev := map[string]any{"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "result": len(res.Output) > 0}
		if manifest != nil {
			ev["branch_outcome"], ev["child_count"] = manifest.Outcome, len(manifest.Children)
		}
		if _, err := appendEvent(ctx, tx, job.ID, EventStepSucceeded, ev); err != nil {
			return err
		}
		if manifest != nil {
			children, err := expand(ctx, tx, st, spec, *manifest)
			if err != nil {
				return err
			}
			out.Children = children
		}
		if _, err := refreshJobState(ctx, tx, job.ID, job.State); err != nil {
			return err
		}
		if out.Job, err = getJob(ctx, tx, job.ID, false); err != nil {
			return err
		}
		out.Step, err = scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1", st.ID))
		return err
	})
	if err != nil {
		return CommittedStep{}, mapErr(err)
	}
	if outcome != nil {
		return CommittedStep{}, outcome
	}
	return out, nil
}

// EventStepExpanded records a committed fan-out manifest.
const EventStepExpanded = "step.expanded"

// expand writes the manifest of parent (locked, being marked succeeded)
// and its children.
func expand(ctx context.Context, tx pgx.Tx, parent jobs.Step, spec jobs.StepSpec, m jobs.BranchManifest) ([]jobs.Step, error) {
	f := spec.FanOut
	digest := m.Digest()
	if _, err := tx.Exec(ctx, `
		INSERT INTO job_step_branches (step_id, job_id, kind, child_step, outcome, child_count, max_children,
		                               children_optional, manifest_digest, attempt, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		parent.ID, parent.JobID, m.Kind, f.Child.Name, m.Outcome, len(m.Children), f.MaxChildren,
		f.ChildrenOptional, digest[:], m.Attempt, m.FencingToken); err != nil {
		return nil, mapErr(fmt.Errorf("postgres: write branch manifest: %w", err))
	}
	// A child of an optional parent is optional too: its failure must not
	// fail the job the parent could not fail.
	optional := f.ChildrenOptional || parent.Optional
	children := make([]jobs.Step, 0, len(m.Children))
	keys := make([]string, 0, len(m.Children))
	for _, c := range m.Children {
		var id string
		if err := tx.QueryRow(ctx, `
			INSERT INTO job_steps (job_id, name, depends_on, profile_id, max_attempts, optional,
			                       parent_step_id, branch_key, branch_input_ref)
			VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, $8, $9)
			RETURNING id`,
			parent.JobID, f.Child.Name, []string{parent.Name}, f.Child.ProfileID, f.Child.MaxAttempts, optional,
			parent.ID, c.Key, c.InputRef).Scan(&id); err != nil {
			return nil, mapErr(fmt.Errorf("postgres: insert child step %q: %w", c.Key, err))
		}
		st, err := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1", id))
		if err != nil {
			return nil, err
		}
		children = append(children, st)
		keys = append(keys, c.Key)
	}
	if _, err := appendEvent(ctx, tx, parent.JobID, EventStepExpanded, map[string]any{
		"step_id": parent.ID, "step": parent.Name, "kind": m.Kind, "outcome": m.Outcome,
		"child_step": f.Child.Name, "child_count": len(m.Children), "children_optional": optional,
		"branch_keys": keys, "manifest_digest": fmt.Sprintf("%x", digest),
	}); err != nil {
		return nil, err
	}
	return children, nil
}

// planStep returns the static plan spec of st from the job's immutable
// plan document (for a child: its template, with the parent's name).
func planStep(job jobs.Job, st jobs.Step) (jobs.StepSpec, error) {
	if st.IsChild() {
		return jobs.StepSpec{Name: st.Name, ProfileID: st.ProfileID, MaxAttempts: st.MaxAttempts, Optional: st.Optional}, nil
	}
	p, err := jobs.ParseDocument(job.Plan)
	if err != nil {
		return jobs.StepSpec{}, fmt.Errorf("postgres: job %s plan document: %w", job.ID, err)
	}
	spec, ok := p.StepByName(st.Name)
	if !ok {
		return jobs.StepSpec{}, fmt.Errorf("%w: step %s is not in the job's plan", jobs.ErrInvalidArgument, st.Name)
	}
	return spec, nil
}

func validResultObject(b json.RawMessage) error {
	if len(b) > MaxStepResultBytes || !json.Valid(b) {
		return fmt.Errorf("%w: step result must be valid JSON of at most %d bytes", jobs.ErrInvalidArgument, MaxStepResultBytes)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil {
		return fmt.Errorf("%w: step result must be a JSON object", jobs.ErrInvalidArgument)
	}
	return nil
}

// StepResultRecord is a committed generic step result.
type StepResultRecord struct {
	StepID       string
	Attempt      int
	FencingToken int64
	Result       json.RawMessage
	CreatedAt    time.Time
}

// Result returns the committed generic result of a step (jobs.ErrNotFound
// when none was recorded).
func (s *StepStore) Result(ctx context.Context, stepID string) (StepResultRecord, error) {
	var r StepResultRecord
	var b []byte
	err := s.pool.QueryRow(ctx, `SELECT step_id::text, attempt, fencing_token, result, created_at
		FROM job_step_results WHERE step_id = $1`, stepID).Scan(&r.StepID, &r.Attempt, &r.FencingToken, &b, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return StepResultRecord{}, fmt.Errorf("%w: step result", jobs.ErrNotFound)
	}
	r.Result = b
	return r, mapErr(err)
}

// Branches returns the committed manifests of a job's fan-out steps keyed
// by parent step ID.
func (s *JobStore) Branches(ctx context.Context, jobID string) (map[string]jobs.BranchState, error) {
	return loadBranches(ctx, s.pool, jobID)
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func loadBranches(ctx context.Context, q querier, jobID string) (map[string]jobs.BranchState, error) {
	rows, err := q.Query(ctx, `SELECT step_id::text, outcome, child_count, children_optional
		FROM job_step_branches WHERE job_id = $1`, jobID)
	if err != nil {
		return nil, mapErr(err)
	}
	out := map[string]jobs.BranchState{}
	defer rows.Close()
	for rows.Next() {
		var id string
		var b jobs.BranchState
		if err := rows.Scan(&id, &b.Outcome, &b.ChildCount, &b.ChildrenOptional); err != nil {
			return nil, err
		}
		out[id] = b
	}
	return out, mapErr(rows.Err())
}

// MaxFailurePage bounds Failures.
const MaxFailurePage = 200

// Failures returns up to limit history rows of a job (stepID "" for every
// step) with id > after, oldest first.
func (s *JobStore) Failures(ctx context.Context, jobID, stepID string, after int64, limit int) ([]jobs.StepFailure, error) {
	if limit < 1 || limit > MaxFailurePage {
		limit = MaxFailurePage
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, step_id::text, attempt, fencing_token, failure_class, error_category, error_code, source, message,
		       retryable, next_action, next_retry_at, coalesce(request_ref, ''), occurred_at
		FROM job_step_failures
		WHERE job_id = $1 AND ($2 = '' OR step_id::text = $2) AND id > $3
		ORDER BY id LIMIT $4`, jobID, stepID, after, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.StepFailure, error) {
		var f jobs.StepFailure
		var fencing int64
		err := r.Scan(&f.ID, &f.StepID, &f.Attempt, &fencing, &f.Class, new(string), &f.Code, &f.Source, &f.Message,
			&f.Retryable, &f.NextAction, &f.NextRetryAt, &f.RequestRef, &f.OccurredAt)
		return f, err
	})
}
