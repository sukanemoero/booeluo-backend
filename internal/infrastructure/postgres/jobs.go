package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Event types written by this package.
const (
	EventJobAccepted         = "job.accepted"
	EventJobStateChanged     = "job.state_changed"
	EventJobCancelRequested  = "job.cancel_requested"
	EventStepQueued          = "step.queued"
	EventStepRunning         = "step.running"
	EventStepSucceeded       = "step.succeeded"
	EventStepRetryScheduled  = "step.retry_scheduled"
	EventStepAttemptFailed   = "step.attempt_failed"
	EventStepFailed          = "step.failed"
	EventStepCancelRequested = "step.cancel_requested"
	EventStepCanceled        = "step.canceled"
	EventStepLeaseExpired    = "step.lease_expired"
	EventStepRedispatched    = "step.redispatched"
	EventStepSuperseded      = "step.superseded"
	EventStepReset           = "step.reset"
	EventJobRetried          = "job.retried"
)

// Event listing bounds.
const (
	MaxEventPage     = 1000
	MaxEventPayload  = 16 << 10
	defaultEventPage = 100
)

var eventTypeRe = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)

// JobStore persists jobs, their steps at creation, cancellation and events.
type JobStore struct {
	pool *pgxpool.Pool
}

// NewJobStore returns a JobStore using pool.
func NewJobStore(pool *pgxpool.Pool) *JobStore { return &JobStore{pool: pool} }

// Create atomically inserts an accepted job, its pending steps and the
// initial job.accepted event.
//
// Request idempotency: (principal, scope, idempotency key) is unique. A
// replay with the same request hash returns the existing job with
// created=false (even if the asset was invalidated since); a different hash
// returns jobs.ErrConflict. Concurrent identical requests create one job.
// The plan must accept the input's source type (jobs.PlanAcceptsSource:
// p0-embedding-v1 binds fixture and staged_mock inputs, p1-storage-v1 only
// staged_upload); otherwise jobs.ErrPlanSourceMismatch (with
// jobs.ErrInvalidArgument), checked after access so it reveals nothing
// about another principal's input.
//
// A new job requires an active asset revision; otherwise
// jobs.ErrInputInvalidated (or jobs.ErrNotFound) is returned.
//
// Asset access: a fixture asset may be bound by any principal; a staged
// input (staged_mock or staged_upload) only by the principal that uploaded
// it (assets.owner_principal) unless nj.AnyStagedOwner is set (admin). Any
// other asset is jobs.ErrNotFound, checked before its lifecycle, so the
// result does not reveal whether another principal's input exists or is
// active. A staged_upload revision whose staged input was released after
// verified permanent storage (StagingStore.ReleaseStaged) is
// jobs.ErrInputInvalidated: its bytes now live only in the Booru.
func (s *JobStore) Create(ctx context.Context, nj jobs.NewJob) (job jobs.Job, created bool, err error) {
	if err := nj.Validate(); err != nil {
		return jobs.Job{}, false, err
	}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		existing, found, err := findJobByKey(ctx, tx, nj)
		if err != nil || found {
			job = existing
			return err
		}

		var gen int64
		var assetLC, revLC string
		var source jobs.SourceType
		err = tx.QueryRow(ctx, `
			SELECT a.generation, a.lifecycle, r.lifecycle, a.source_type
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			WHERE a.id = $1 AND r.revision = $2
			  AND (a.source_type = 'fixture' OR $3::boolean OR a.owner_principal = $4)
			FOR SHARE OF a, r`, nj.AssetID, nj.AssetRevision, nj.AnyStagedOwner, nj.Principal).Scan(&gen, &assetLC, &revLC, &source)
		if err != nil {
			return mapErr(wrapNotFound(err, "asset revision"))
		}
		if !jobs.PlanAcceptsSource(nj.PlanVersion, source) {
			return fmt.Errorf("%w: %w: plan %s cannot be bound to a %s input", jobs.ErrInvalidArgument,
				jobs.ErrPlanSourceMismatch, nj.PlanVersion, source)
		}
		if assetLC != string(jobs.AssetActive) || revLC != string(jobs.RevisionActive) {
			return fmt.Errorf("%w: asset revision is not active", jobs.ErrInputInvalidated)
		}
		released, err := stagingReleased(ctx, tx, nj.AssetID, nj.AssetRevision)
		if err != nil {
			return err
		}
		if released {
			return fmt.Errorf("%w: the staged input was released after permanent storage", jobs.ErrInputInvalidated)
		}

		job, created, err = insertJob(ctx, tx, nj, gen)
		return err
	})
	if err != nil {
		return jobs.Job{}, false, err
	}
	return job, created, nil
}

// insertJob inserts an accepted job bound to an active asset revision with
// generation gen, its pending steps and the job.accepted event, in tx. A
// concurrent request with the same (principal, scope, key) that committed
// first is returned instead (inserted=false), or jobs.ErrConflict when its
// request hash differs.
func insertJob(ctx context.Context, tx pgx.Tx, nj jobs.NewJob, gen int64) (job jobs.Job, inserted bool, err error) {
	return insertJobWithID(ctx,tx,nj,gen,"")
}

// A Core admission has a preallocated UUID already bound to its durable
// authorization receipt. Legacy callers continue using a generated UUID.
func insertJobWithID(ctx context.Context, tx pgx.Tx, nj jobs.NewJob, gen int64, reservedID string) (job jobs.Job, inserted bool, err error) {
	if reservedID!=""&&!jobs.ValidTraceID(reservedID){return job,false,jobs.ErrInvalidArgument}
	var id string
	wrev, wreason, e := writebackAdmission(ctx, tx, nj.WritebackOptOut, jobs.IsSemanticPlan(nj.PlanVersion))
	if e != nil {
		return job, false, e
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO jobs (principal, scope, idempotency_key, request_hash, asset_id, asset_revision,
		                  asset_generation, plan_version, plan, trace_id, upload_batch, writeback_opt_out, writeback_revision, writeback_reason, upload_filename, id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, coalesce(NULLIF($10, '')::uuid, gen_random_uuid()), NULLIF($11, ''), $12, $13, $14, NULLIF($15,''),coalesce(NULLIF($16,'')::uuid,gen_random_uuid()))
		ON CONFLICT (principal, scope, idempotency_key) DO NOTHING
		RETURNING id`,
		nj.Principal, nj.Scope, nj.IdempotencyKey, nj.RequestHash[:], nj.AssetID, nj.AssetRevision,
		gen, nj.PlanVersion, []byte(nj.Plan), nj.TraceID, nj.UploadBatch, nj.WritebackOptOut, wrev, wreason, nj.OriginalFilename,reservedID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		// A concurrent request with the same key committed first.
		existing, found, err := findJobByKey(ctx, tx, nj)
		if err == nil && !found {
			err = fmt.Errorf("%w: idempotency key race", jobs.ErrConflict)
		}
		return existing, false, err
	}
	if err != nil {
		return jobs.Job{}, false, mapErr(fmt.Errorf("postgres: insert job: %w", err))
	}
	for _, st := range nj.Steps {
		deps := st.DependsOn
		if deps == nil {
			deps = []string{}
		}
		optDeps := st.OptionalDependsOn
		if optDeps == nil {
			optDeps = []string{}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO job_steps (job_id, name, depends_on, profile_id, max_attempts,
			                       optional, optional_depends_on, fan_in_of)
			VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, NULLIF($8, ''))`,
			id, st.Name, deps, st.ProfileID, st.MaxAttempts, st.Optional, optDeps, st.FanIn); err != nil {
			return jobs.Job{}, false, mapErr(fmt.Errorf("postgres: insert step %q: %w", st.Name, err))
		}
	}
	if _, err := appendEvent(ctx, tx, id, EventJobAccepted, map[string]any{"plan_version": nj.PlanVersion}); err != nil {
		return jobs.Job{}, false, err
	}
	job, err = getJob(ctx, tx, id, false)
	return job, err == nil, err
}

func findJobByKey(ctx context.Context, tx pgx.Tx, nj jobs.NewJob) (jobs.Job, bool, error) {
	j, err := scanJob(tx.QueryRow(ctx, jobSelect+" WHERE principal = $1 AND scope = $2 AND idempotency_key = $3",
		nj.Principal, nj.Scope, nj.IdempotencyKey))
	if errors.Is(err, jobs.ErrNotFound) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, err
	}
	if j.RequestHash != nj.RequestHash {
		return jobs.Job{}, true, fmt.Errorf("%w: idempotency key was used for a different request", jobs.ErrConflict)
	}
	return j, true, nil
}

// Get returns a job.
func (s *JobStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, jobSelect+" WHERE id = $1", id))
	return j, mapErr(err)
}

// Steps returns a job's steps ordered by creation.
func (s *JobStore) Steps(ctx context.Context, jobID string) ([]jobs.Step, error) {
	rows, err := s.pool.Query(ctx, stepSelect+" WHERE job_id = $1 ORDER BY created_at, name", jobID)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Step, error) { return scanStep(r) })
}

// RequestCancel cancels a job: pending, queued and retry_wait steps become
// canceled; running steps become cancel_requested (their owner acknowledges,
// or lease reclaim finishes the cancellation). Results are no longer
// accepted for cancel_requested steps. A job whose steps are all terminal is
// returned unchanged. The operation is idempotent.
func (s *JobStore) RequestCancel(ctx context.Context, jobID string) (jobs.Job, error) {
	var job jobs.Job
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		j, err := getJob(ctx, tx, jobID, true)
		if err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM job_steps WHERE job_id = $1
			AND state NOT IN ('succeeded', 'failed', 'canceled', 'superseded'))`, jobID).Scan(&active); err != nil {
			return err
		}
		if !active {
			job = j
			return nil
		}
		if j.CancelRequestedAt == nil {
			if _, err := tx.Exec(ctx, `UPDATE jobs SET cancel_requested_at = now(), updated_at = now() WHERE id = $1`, jobID); err != nil {
				return err
			}
			if _, err := appendEvent(ctx, tx, jobID, EventJobCancelRequested, nil); err != nil {
				return err
			}
		}
		if err := transitionSteps(ctx, tx, jobID, `
			UPDATE job_steps SET state = 'canceled', due_at = NULL, finished_at = now(), updated_at = now()
			WHERE job_id = $1 AND state IN ('pending', 'queued', 'retry_wait')
			RETURNING id, name`, EventStepCanceled); err != nil {
			return err
		}
		if err := transitionSteps(ctx, tx, jobID, `
			UPDATE job_steps SET state = 'cancel_requested', updated_at = now()
			WHERE job_id = $1 AND state = 'running'
			RETURNING id, name`, EventStepCancelRequested); err != nil {
			return err
		}
		if _, err := refreshJobState(ctx, tx, jobID, j.State); err != nil {
			return err
		}
		job, err = getJob(ctx, tx, jobID, false)
		return err
	})
	return job, mapErr(err)
}

// Retry explicitly retries a failed job on its original, immutable plan:
// failed steps and steps canceled because a dependency failed or was
// canceled (jobs.CanRetryReset) go back to pending with a fresh budget
// (attempt and redispatch_count reset to 0, error and dispatch record
// cleared). Fencing token and dispatch generation are kept, so messages and
// attempts of earlier rounds stay fenced. Succeeded steps keep their result
// and are not rerun. The plan, profile bindings and step definitions are
// unchanged (immutability triggers). jobs.retry_count is incremented and a
// job.retried event plus one step.reset event per step are recorded; the
// Coordinator then schedules the steps as usual.
//
// Refusals (nothing changes):
//   - jobs.ErrCanceled: cancellation of the job was requested.
//   - jobs.ErrInvalidTransition: the job is not failed (succeeded,
//     canceled, superseded and in-progress jobs are never retried), a step
//     is still in progress, nothing is retryable, or the job reached
//     jobs.MaxJobRetries.
//   - jobs.ErrInputInvalidated: the bound asset revision is no longer
//     active, the asset generation moved, a step was superseded, or the
//     staged_upload input was released; the job is never revived on
//     invalidated input.
//   - storage.ErrReconcileRequired: a storage job (p1-storage-v1 or
//     p1-storage-v2) whose storage is unresolved, or not stored/failed
//     after a recorded send (a post may exist); only
//     JobStore.ReconcileStorage re-arms it.
//   - jobs.ErrConflict: the retry would reset a metadata step while another
//     job's metadata step on the same asset revision is still in progress
//     (at most one per revision, see CreateMetadataRefresh).
//
// A released staged_upload input refuses only a retry that resets the
// ingestion step (it needs the staged bytes); a retry that resets only a
// metadata step (p1-storage-v2 whose storage is stored, or
// p1-metadata-refresh-v1) reads the Booru and is allowed.
//
// Authorization is the caller's (API) responsibility.
func (s *JobStore) Retry(ctx context.Context, jobID string) (jobs.Job, error) {
	var job jobs.Job
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		j, err := getJob(ctx, tx, jobID, true)
		if err != nil {
			return err
		}
		if j.CancelRequestedAt != nil {
			return fmt.Errorf("%w: job cancellation was requested; a canceled job is never retried", jobs.ErrCanceled)
		}
		if j.State != jobs.StateFailed {
			return fmt.Errorf("%w: job is %s; only failed jobs can be retried", jobs.ErrInvalidTransition, j.State)
		}
		if j.RetryCount >= jobs.MaxJobRetries {
			return fmt.Errorf("%w: job reached the retry limit of %d", jobs.ErrInvalidTransition, jobs.MaxJobRetries)
		}
		rows, err := tx.Query(ctx, stepSelect+" WHERE job_id = $1 ORDER BY created_at, name FOR UPDATE", jobID)
		if err != nil {
			return err
		}
		steps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Step, error) { return scanStep(r) })
		if err != nil {
			return err
		}
		var reset []jobs.Step
		for _, st := range steps {
			switch {
			case st.State == jobs.StateSuperseded:
				return fmt.Errorf("%w: step %s was superseded", jobs.ErrInputInvalidated, st.Name)
			case !st.State.Terminal() && st.State != jobs.StatePending:
				return fmt.Errorf("%w: step %s is still %s", jobs.ErrInvalidTransition, st.Name, st.State)
			case jobs.CanRetryReset(st):
				reset = append(reset, st)
			}
		}
		if len(reset) == 0 {
			return fmt.Errorf("%w: no step can be retried", jobs.ErrInvalidTransition)
		}
		if err := storageGate(ctx, tx, j); err != nil {
			return err
		}
		active, err := inputActive(ctx, tx, j)
		if err != nil {
			return err
		}
		if !active {
			return fmt.Errorf("%w: bound input revision is no longer active", jobs.ErrInputInvalidated)
		}
		resetsIngestion, resetsMetadata := false, false
		for _, st := range reset {
			resetsIngestion = resetsIngestion || st.Name == jobs.P1IngestionStep
			resetsMetadata = resetsMetadata || st.Name == jobs.P1MetadataStep
		}
		if resetsIngestion || j.PlanVersion == jobs.P0PlanVersion {
			released, err := stagingReleased(ctx, tx, j.AssetID, j.AssetRevision)
			if err != nil {
				return err
			}
			if released {
				return fmt.Errorf("%w: the staged input was released after permanent storage", jobs.ErrInputInvalidated)
			}
		}
		if jobs.VerifiesStored(j.PlanVersion) && !resetsIngestion {
			if _, err := lockStorageRow(ctx, tx, j.AssetID, j.AssetRevision); err != nil {
				return err
			}
			var busy bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs x WHERE x.asset_id=$1 AND x.asset_revision=$2 AND x.id<>$3 AND EXISTS (SELECT 1 FROM job_steps st WHERE st.job_id=x.id AND st.state NOT IN ('succeeded','failed','canceled','superseded')))`, j.AssetID, j.AssetRevision, j.ID).Scan(&busy); err != nil {
				return err
			}
			if busy {
				return jobs.ErrContentRatingRefreshBusy
			}
		}
		if resetsMetadata && jobs.AcquiresMetadata(j.PlanVersion) {
			// Serialize with CreateMetadataRefresh on the storage record.
			if _, err := lockStorageRow(ctx, tx, j.AssetID, j.AssetRevision); err != nil {
				return err
			}
			busy, err := activeMetadataJob(ctx, tx, j.AssetID, j.AssetRevision, j.ID)
			if err != nil {
				return err
			}
			if busy != "" {
				return fmt.Errorf("%w: another metadata job of this asset revision is still in progress", jobs.ErrConflict)
			}
		}
		if err := resetSteps(ctx, tx, j, reset); err != nil {
			return err
		}
		job, err = getJob(ctx, tx, jobID, false)
		return err
	})
	if err != nil {
		return jobs.Job{}, mapErr(err)
	}
	return job, nil
}

// resetSteps puts the given terminal steps of job j (locked) back to
// pending with a fresh attempt and redispatch budget, increments
// jobs.retry_count, appends job.retried and one step.reset per step, and
// refreshes the job state (Retry, ReconcileStorage).
func resetSteps(ctx context.Context, tx pgx.Tx, j jobs.Job, reset []jobs.Step) error {
	jobID := j.ID
	ids := make([]string, len(reset))
	names := make([]string, len(reset))
	for i, st := range reset {
		ids[i], names[i] = st.ID, st.Name
	}
	if _, err := tx.Exec(ctx, `
		UPDATE job_steps
		SET state = 'pending', attempt = 0, capacity_deferrals = 0, redispatch_count = 0, lease_owner = NULL, lease_expires_at = NULL,
		    due_at = NULL, dispatched_at = NULL, dispatch_message_id = NULL,
		    error_category = NULL, error_code = NULL, error_message = NULL, finished_at = NULL, updated_at = now()
		WHERE id = ANY ($1)`, ids); err != nil {
		return mapErr(err)
	}
	var count int
	if err := tx.QueryRow(ctx, `UPDATE jobs SET retry_count = retry_count + 1, updated_at = now()
		WHERE id = $1 RETURNING retry_count`, jobID).Scan(&count); err != nil {
		return mapErr(err)
	}
	if _, err := appendEvent(ctx, tx, jobID, EventJobRetried, map[string]any{
		"retry_count": count, "plan_version": j.PlanVersion, "steps": names,
	}); err != nil {
		return err
	}
	for _, st := range reset {
		if _, err := appendEvent(ctx, tx, jobID, EventStepReset, map[string]any{
			"step_id": st.ID, "step": st.Name, "previous_state": st.State,
			"previous_attempt": st.Attempt, "previous_error_code": st.ErrorCode,
		}); err != nil {
			return err
		}
	}
	_, err := refreshJobState(ctx, tx, jobID, j.State)
	return err
}

func transitionSteps(ctx context.Context, tx pgx.Tx, jobID, sql, event string) error {
	rows, err := tx.Query(ctx, sql, jobID)
	if err != nil {
		return err
	}
	type idName struct{ id, name string }
	changed, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (idName, error) {
		var x idName
		err := r.Scan(&x.id, &x.name)
		return x, err
	})
	if err != nil {
		return err
	}
	for _, c := range changed {
		if _, err := appendEvent(ctx, tx, jobID, event, map[string]any{"step_id": c.id, "step": c.name}); err != nil {
			return err
		}
	}
	return nil
}

// AppendEvent appends an event to a job and returns its cursor.
func (s *JobStore) AppendEvent(ctx context.Context, jobID, typ string, payload any) (int64, error) {
	var seq int64
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		seq, err = appendEvent(ctx, tx, jobID, typ, payload)
		return err
	})
	return seq, mapErr(err)
}

// ListEvents returns up to limit events of a job with seq > after, in cursor
// order. Because cursors are assigned under the job row lock, a reader never
// observes seq n+1 committed before seq n.
func (s *JobStore) ListEvents(ctx context.Context, jobID string, after int64, limit int) ([]jobs.Event, error) {
	if limit <= 0 {
		limit = defaultEventPage
	}
	if limit > MaxEventPage {
		limit = MaxEventPage
	}
	rows, err := s.pool.Query(ctx, `
		SELECT job_id, seq, type, payload, created_at FROM job_events
		WHERE job_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`, jobID, after, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Event, error) {
		var e jobs.Event
		var p []byte
		err := r.Scan(&e.JobID, &e.Seq, &e.Type, &p, &e.CreatedAt)
		e.Payload = p
		return e, err
	})
}

// appendEvent allocates the next per-job cursor by incrementing
// jobs.last_event_seq. The UPDATE takes the job row lock until commit, so
// cursors are gapless and become visible in cursor order.
func appendEvent(ctx context.Context, tx pgx.Tx, jobID, typ string, payload any) (int64, error) {
	if !eventTypeRe.MatchString(typ) {
		return 0, fmt.Errorf("%w: event type %q", jobs.ErrInvalidArgument, typ)
	}
	if payload == nil {
		payload = map[string]any{}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("%w: event payload: %v", jobs.ErrInvalidArgument, err)
	}
	if len(b) > MaxEventPayload {
		return 0, fmt.Errorf("%w: event payload exceeds %d bytes", jobs.ErrInvalidArgument, MaxEventPayload)
	}
	var seq int64
	err = tx.QueryRow(ctx, `UPDATE jobs SET last_event_seq = last_event_seq + 1 WHERE id = $1 RETURNING last_event_seq`, jobID).Scan(&seq)
	if err != nil {
		return 0, mapErr(wrapNotFound(err, "job"))
	}
	if _, err := tx.Exec(ctx, `INSERT INTO job_events (job_id, seq, type, payload) VALUES ($1, $2, $3, $4)`, jobID, seq, typ, b); err != nil {
		return 0, fmt.Errorf("postgres: insert event: %w", err)
	}
	return seq, nil
}

// refreshJobState recomputes the aggregate state from the steps and records
// a job.state_changed event when it changed. prev is the state read under
// the job lock at the start of the transaction.
func refreshJobState(ctx context.Context, tx pgx.Tx, jobID string, prev jobs.State) (jobs.State, error) {
	rows, err := tx.Query(ctx, `SELECT state, optional, coalesce(error_code, '') FROM job_steps WHERE job_id = $1`, jobID)
	if err != nil {
		return "", err
	}
	outcomes, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.StepOutcome, error) {
		var o jobs.StepOutcome
		err := r.Scan(&o.State, &o.Optional, &o.Code)
		return o, err
	})
	if err != nil {
		return "", err
	}
	// Optional steps that ended without success do not fail the job
	// (jobs.AggregateOutcomes); without optional steps this is Aggregate.
	agg := jobs.AggregateOutcomes(outcomes)
	allTerminal := len(outcomes) > 0
	for _, o := range outcomes {
		if !o.State.Terminal() {
			allTerminal = false
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET state = $2, updated_at = now(),
		       finished_at = CASE WHEN $3 THEN coalesce(finished_at, now()) ELSE NULL END
		WHERE id = $1`, jobID, agg, allTerminal); err != nil {
		return "", err
	}
	if agg != prev {
		if _, err := appendEvent(ctx, tx, jobID, EventJobStateChanged, map[string]any{"from": prev, "to": agg}); err != nil {
			return "", err
		}
	}
	return agg, nil
}

const jobSelect = `
	SELECT id, principal, scope, idempotency_key, request_hash, asset_id, asset_revision, asset_generation,
	       plan_version, plan, state, trace_id::text, retry_count, last_event_seq, created_at, updated_at,
	       cancel_requested_at, finished_at, writeback_opt_out, writeback_revision, writeback_reason
	FROM jobs`

// getJob reads a job, optionally locking its row (FOR UPDATE). Every
// transaction that changes a job's steps locks the job first.
func getJob(ctx context.Context, tx pgx.Tx, id string, lock bool) (jobs.Job, error) {
	q := jobSelect + " WHERE id = $1"
	if lock {
		q += " FOR UPDATE"
	}
	return scanJob(tx.QueryRow(ctx, q, id))
}

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	var hash, plan []byte
	err := row.Scan(&j.ID, &j.Principal, &j.Scope, &j.IdempotencyKey, &hash, &j.AssetID, &j.AssetRevision,
		&j.AssetGeneration, &j.PlanVersion, &plan, &j.State, &j.TraceID, &j.RetryCount, &j.LastEventSeq, &j.CreatedAt, &j.UpdatedAt,
		&j.CancelRequestedAt, &j.FinishedAt, &j.WritebackOptOut, &j.WritebackRevision, &j.WritebackReason)
	if err != nil {
		return jobs.Job{}, wrapNotFound(err, "job")
	}
	copy(j.RequestHash[:], hash)
	j.Plan = plan
	return j, nil
}
