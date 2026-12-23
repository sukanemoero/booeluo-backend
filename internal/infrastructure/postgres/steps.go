package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Outbox message bounds.
const (
	MaxOutboxPayload = 64 << 10
	MaxReclaimBatch  = 1000
)

var subjectRe = regexp.MustCompile(`^[a-z0-9_-]+(\.[a-z0-9_-]+)*$`)

// OutboxMessage is a versioned message to publish after commit.
type OutboxMessage struct {
	Subject       string
	SchemaVersion int
	Payload       json.RawMessage
	// Route binds the outbox row, at creation and for good, to the
	// messaging backend and route revision it must be published with
	// (migration 0014). The zero value is messaging.DefaultRoute().
	Route messaging.Route
}

func (m OutboxMessage) validate() error {
	if m.Route != (messaging.Route{}) {
		if err := m.Route.Validate(); err != nil {
			return fmt.Errorf("%w: outbox route: %v", jobs.ErrInvalidArgument, err)
		}
	}
	if !subjectRe.MatchString(m.Subject) || len(m.Subject) > 255 {
		return fmt.Errorf("%w: outbox subject %q", jobs.ErrInvalidArgument, m.Subject)
	}
	if m.SchemaVersion < 1 {
		return fmt.Errorf("%w: outbox schema version must be positive", jobs.ErrInvalidArgument)
	}
	if len(m.Payload) == 0 || len(m.Payload) > MaxOutboxPayload || !json.Valid(m.Payload) {
		return fmt.Errorf("%w: outbox payload must be valid JSON of at most %d bytes", jobs.ErrInvalidArgument, MaxOutboxPayload)
	}
	return nil
}

// StepStore implements the step execution primitives: dispatch, claim,
// lease renewal, fenced completion and failure, and expired-lease reclaim.
//
// Policy summary:
//   - Claim increments attempt and fencing token and sets
//     lease_expires_at = clock_timestamp() + lease. attempt counts claims.
//   - An expired lease counts as a used attempt: reclaim moves running to
//     retry_wait (due after the given delay) when attempt < max_attempts,
//     otherwise to failed with error lease_expired; cancel_requested becomes
//     canceled. Reclaim bumps the fencing token so the old holder is fenced
//     even before a new claim.
//   - Fail moves a transient failure to retry_wait while attempts remain and
//     to failed otherwise; permanent failures fail immediately.
//   - The retry_wait -> queued transition (Queue) bumps the dispatch
//     generation and inserts a new outbox row with a new message ID; the
//     step records the dispatch time and message ID (dispatched_at,
//     dispatch_message_id) so a lost dispatch can be detected and
//     redispatched (SchedulerStore.RecoverDispatches, queued -> queued).
//   - Queue and Claim supersede a step whose bound input is no longer
//     active instead of dispatching or starting it; a running attempt
//     reports invalidated input with Supersede.
type StepStore struct {
	pool *pgxpool.Pool
}

// NewStepStore returns a StepStore using pool.
func NewStepStore(pool *pgxpool.Pool) *StepStore { return &StepStore{pool: pool} }

// Get returns a step.
func (s *StepStore) Get(ctx context.Context, stepID string) (jobs.Step, error) {
	st, err := scanStep(s.pool.QueryRow(ctx, stepSelect+" WHERE id = $1", stepID))
	return st, mapErr(err)
}

// Queue transitions a pending step (dependencies succeeded) or a due
// retry_wait step to queued, bumps its dispatch generation and inserts the
// dispatch outbox row in the same transaction. build receives the new
// dispatch identity (including a fresh message ID and the job's trace ID)
// and returns the message.
//
// If the job's bound input revision is no longer active (or the asset
// generation moved), the step is superseded instead (CodeInputInvalidated),
// that outcome is committed and jobs.ErrInputInvalidated is returned.
func (s *StepStore) Queue(ctx context.Context, stepID string, build func(jobs.Dispatch) (OutboxMessage, error)) (jobs.Dispatch, error) {
	if build == nil {
		return jobs.Dispatch{}, fmt.Errorf("%w: message builder is required", jobs.ErrInvalidArgument)
	}
	var d jobs.Dispatch
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := lockJobOfStep(ctx, tx, stepID)
		if err != nil {
			return err
		}
		if job.CancelRequestedAt != nil {
			return fmt.Errorf("%w: job cancellation was requested", jobs.ErrCanceled)
		}
		st, err := lockStep(ctx, tx, stepID)
		if err != nil {
			return err
		}
		res, err := queueLocked(ctx, tx, job, st, build)
		if err != nil {
			return err
		}
		switch {
		case res.superseded:
			outcome = fmt.Errorf("%w: step %s superseded", jobs.ErrInputInvalidated, st.Name)
		case res.invalid != nil:
			outcome = fmt.Errorf("step %s failed (%s): %w", st.Name, jobs.CodeDispatchInvalid, res.invalid)
		}
		d = res.dispatch
		return nil
	})
	if err != nil {
		return jobs.Dispatch{}, mapErr(err)
	}
	if outcome != nil {
		return jobs.Dispatch{}, outcome
	}
	return d, nil
}

type queueResult struct {
	dispatch   jobs.Dispatch
	superseded bool
	// invalid is the build/validation error when the step was failed with
	// CodeDispatchInvalid instead of being queued.
	invalid error
}

// queueLocked queues st (locked, of the locked job) if it is eligible:
// pending with every dependency succeeded, or retry_wait and due (database
// time). An ineligible step returns jobs.ErrInvalidTransition. An eligible
// step whose input is no longer active is superseded instead.
func queueLocked(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, build func(jobs.Dispatch) (OutboxMessage, error)) (queueResult, error) {
	// Serialize capacity-wait dispatch credits with other coordinators and
	// the native ledger. The gate still performs the real reservation.
	if st.State == jobs.StateRetryWait && st.CapacityAccount != "" {
		var account string
		if err := tx.QueryRow(ctx, `SELECT id FROM budget_accounts WHERE id = $1 FOR UPDATE SKIP LOCKED`, st.CapacityAccount).Scan(&account); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return queueResult{}, fmt.Errorf("%w: capacity account is busy", jobs.ErrInvalidTransition)
			}
			return queueResult{}, err
		}
	}
	var eligible bool
	err := tx.QueryRow(ctx, `
		SELECT `+readyPredicate+` OR `+retryReadyPredicate+`
		FROM job_steps s WHERE s.id = $1`, st.ID).Scan(&eligible)
	if err != nil {
		return queueResult{}, err
	}
	if !eligible {
		switch st.State {
		case jobs.StatePending:
			return queueResult{}, fmt.Errorf("%w: step %s dependencies have not succeeded", jobs.ErrInvalidTransition, st.Name)
		case jobs.StateRetryWait:
			return queueResult{}, fmt.Errorf("%w: step %s retry is not due yet", jobs.ErrInvalidTransition, st.Name)
		}
		return queueResult{}, fmt.Errorf("%w: step %s is %s", jobs.ErrInvalidTransition, st.Name, st.State)
	}
	active, err := inputActive(ctx, tx, job)
	if err != nil {
		return queueResult{}, err
	}
	if !active {
		return queueResult{superseded: true}, supersedeLocked(ctx, tx, job, st, "bound input revision is no longer active")
	}
	d, err := dispatchStep(ctx, tx, job, st, build, "")
	if errors.Is(err, errDispatchInvalid) {
		return queueResult{invalid: err}, failDispatchInvalid(ctx, tx, job, st, err)
	}
	return queueResult{dispatch: d}, err
}

// errDispatchInvalid marks a deterministic dispatch build or validation
// failure: the message for this step can never be built, so retrying it
// every tick would only block other candidates.
var errDispatchInvalid = errors.New("dispatch message invalid")

// classifyBuildErr wraps deterministic build errors (invalid or
// unsupported envelope, invalid outbox message) with errDispatchInvalid;
// anything else is returned as a plain error (rolled back, retried later).
func classifyBuildErr(err error) error {
	if errors.Is(err, messaging.ErrInvalidMessage) || errors.Is(err, messaging.ErrUnsupportedVersion) ||
		errors.Is(err, jobs.ErrInvalidArgument) {
		return fmt.Errorf("%w: %w", errDispatchInvalid, err)
	}
	return fmt.Errorf("postgres: build outbox message: %w", err)
}

// failDispatchInvalid records the truthful terminal outcome of a step whose
// dispatch can never be built: failed, category permanent,
// CodeDispatchInvalid. Nothing else was written in the transaction.
func failDispatchInvalid(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, cause error) error {
	return terminateLocked(ctx, tx, job, st, jobs.StateFailed, jobs.CategoryPermanent, jobs.CodeDispatchInvalid,
		truncateError("dispatch message cannot be built: "+cause.Error()), EventStepFailed, nil)
}

// dispatchStep moves st (locked; pending, retry_wait or queued) to queued
// with a new dispatch generation, records the dispatch time and message ID,
// inserts the outbox row built by build and appends the event:
// step.queued, or step.redispatched when reason is non-empty (queued ->
// queued, counted in redispatch_count).
func dispatchStep(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, build func(jobs.Dispatch) (OutboxMessage, error), reason string) (jobs.Dispatch, error) {
	if err := jobs.CheckTransition(st.State, jobs.StateQueued); err != nil {
		return jobs.Dispatch{}, err
	}
	redispatch := 0
	if reason != "" {
		redispatch = 1
	}
	d := jobs.Dispatch{JobID: job.ID, StepID: st.ID, StepName: st.Name, AssetID: job.AssetID,
		AssetRevision: job.AssetRevision, ProfileID: st.ProfileID, TraceID: job.TraceID,
		DispatchGeneration: st.DispatchGeneration + 1}
	if err := tx.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&d.MessageID); err != nil {
		return jobs.Dispatch{}, err
	}
	// Build and validate the message before writing anything, so a
	// deterministic failure (errDispatchInvalid) leaves the transaction
	// clean for the caller to record the terminal outcome.
	msg, err := build(d)
	if err != nil {
		return jobs.Dispatch{}, classifyBuildErr(err)
	}
	if err := msg.validate(); err != nil {
		return jobs.Dispatch{}, fmt.Errorf("%w: %w", errDispatchInvalid, err)
	}
	var gen int64
	if err := tx.QueryRow(ctx, `
		UPDATE job_steps
		SET state = 'queued', dispatch_generation = dispatch_generation + 1, due_at = NULL,
		    dispatched_at = clock_timestamp(), dispatch_message_id = $2,
		    redispatch_count = redispatch_count + $3, updated_at = now()
		WHERE id = $1
		RETURNING dispatch_generation`, st.ID, d.MessageID, redispatch).Scan(&gen); err != nil {
		return jobs.Dispatch{}, mapErr(err)
	}
	if gen != d.DispatchGeneration { // impossible under the step lock
		return jobs.Dispatch{}, fmt.Errorf("postgres: dispatch generation moved concurrently (%d, expected %d)", gen, d.DispatchGeneration)
	}
	route := msg.Route
	if route == (messaging.Route{}) {
		route = messaging.DefaultRoute()
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (message_id, subject, schema_version, payload, job_id, step_id, backend, route_revision)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		d.MessageID, msg.Subject, msg.SchemaVersion, []byte(msg.Payload), d.JobID, d.StepID, route.Backend, route.Revision); err != nil {
		return jobs.Dispatch{}, mapErr(fmt.Errorf("postgres: insert outbox: %w", err))
	}
	event := EventStepQueued
	payload := map[string]any{"step_id": st.ID, "step": st.Name, "dispatch_generation": d.DispatchGeneration,
		"backend": route.Backend, "route_revision": route.Revision}
	if reason != "" {
		event = EventStepRedispatched
		payload["reason"] = reason
		payload["previous_generation"] = st.DispatchGeneration
		payload["redispatch_count"] = st.RedispatchCount + 1
	}
	if _, err := appendEvent(ctx, tx, job.ID, event, payload); err != nil {
		return jobs.Dispatch{}, err
	}
	_, err = refreshJobState(ctx, tx, job.ID, job.State)
	return d, err
}

// inputActive reports whether the job's bound input is still usable: the
// asset and revision are active and the asset generation is the one the job
// was accepted with. It takes share locks on the asset and revision rows
// (lock order: job, step, asset).
func inputActive(ctx context.Context, tx pgx.Tx, job jobs.Job) (bool, error) {
	var gen int64
	var assetLC, revLC string
	err := tx.QueryRow(ctx, `
		SELECT a.generation, a.lifecycle, r.lifecycle
		FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
		WHERE a.id = $1 AND r.revision = $2
		FOR SHARE OF a, r`, job.AssetID, job.AssetRevision).Scan(&gen, &assetLC, &revLC)
	if err != nil {
		return false, wrapNotFound(err, "asset revision")
	}
	return gen == job.AssetGeneration && assetLC == string(jobs.AssetActive) && revLC == string(jobs.RevisionActive), nil
}

// supersedeLocked records the truthful terminal outcome of a step whose
// input was invalidated: superseded with CodeInputInvalidated. The lease (if
// any) is cleared; the fencing token is unchanged, so a stale holder stays
// fenced by state.
func supersedeLocked(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, message string) error {
	return terminateLocked(ctx, tx, job, st, jobs.StateSuperseded, jobs.CategoryPermanent, jobs.CodeInputInvalidated, message, EventStepSuperseded, nil)
}

// terminateLocked moves st (locked) to a terminal state with an error
// record, appends event (with extra payload fields) and refreshes the job
// state.
func terminateLocked(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, to jobs.State, cat jobs.ErrorCategory, code, message, event string, extra map[string]any) error {
	if err := markTerminal(ctx, tx, job, st, to, cat, code, message, event, extra); err != nil {
		return err
	}
	_, err := refreshJobState(ctx, tx, job.ID, job.State)
	return err
}

// markTerminal is terminateLocked without the job state refresh, for
// callers that change several steps of a job and refresh once.
func markTerminal(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, to jobs.State, cat jobs.ErrorCategory, code, message, event string, extra map[string]any) error {
	if err := jobs.CheckTransition(st.State, to); err != nil {
		return err
	}
	if !to.Terminal() {
		return fmt.Errorf("%w: %s is not terminal", jobs.ErrInvalidArgument, to)
	}
	class := classOf(jobs.Failure{Category: cat, Code: code})
	if to != jobs.StateFailed {
		class = "" // settlements and supersession are outcomes, not failures
	}
	if _, err := tx.Exec(ctx, `
		UPDATE job_steps SET state = $2, lease_owner = NULL, lease_expires_at = NULL, due_at = NULL,
		       error_category = $3, error_code = $4, error_message = $5, failure_class = NULLIF($6, ''),
		       finished_at = now(), updated_at = now()
		WHERE id = $1`, st.ID, to, cat, code, message, string(class)); err != nil {
		return mapErr(err)
	}
	if class != "" {
		if err := recordFailure(ctx, tx, st, jobs.Failure{Category: cat, Code: code, Message: message, Class: class}, nil); err != nil {
			return err
		}
	}
	payload := map[string]any{"step_id": st.ID, "step": st.Name, "from": st.State, "state": to,
		"attempt": st.Attempt, "error_category": cat, "error_code": code}
	if class != "" {
		payload["failure_class"] = class
	}
	for k, v := range extra {
		payload[k] = v
	}
	_, err := appendEvent(ctx, tx, job.ID, event, payload)
	return err
}

// lockStep reads and locks a step row (after its job, see package doc).
func lockStep(ctx context.Context, tx pgx.Tx, stepID string) (jobs.Step, error) {
	st, err := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1 FOR UPDATE", stepID))
	return st, mapErr(err)
}

// ClaimRequest asks to start an attempt for a dispatched step.
type ClaimRequest = jobs.ClaimRequest

// Claim atomically starts an attempt: only a queued step whose dispatch
// generation matches can be claimed, so of several competing claims exactly
// one wins. Errors: jobs.ErrStaleDispatch (generation mismatch),
// jobs.ErrConflict (already owned by an attempt), jobs.ErrCanceled,
// jobs.ErrInvalidTransition (any other state, e.g. terminal).
//
// Claim pre-checks the bound input: if the asset revision is no longer
// active (or the asset generation moved), no attempt starts; the step is
// superseded (CodeInputInvalidated), that outcome is committed and
// jobs.ErrInputInvalidated is returned, so the message can be acknowledged
// on durable evidence.
func (s *StepStore) Claim(ctx context.Context, r ClaimRequest) (jobs.Lease, error) {
	if err := jobs.ValidateOwner(r.Owner); err != nil {
		return jobs.Lease{}, err
	}
	if err := jobs.ValidateLeaseDuration(r.Lease); err != nil {
		return jobs.Lease{}, err
	}
	if r.DispatchGeneration < 1 {
		return jobs.Lease{}, fmt.Errorf("%w: dispatch generation must be positive", jobs.ErrInvalidArgument)
	}
	l := jobs.Lease{StepID: r.StepID, Owner: r.Owner, DispatchGeneration: r.DispatchGeneration}
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := lockJobOfStep(ctx, tx, r.StepID)
		if err != nil {
			return err
		}
		l.JobID = job.ID
		st, err := lockStep(ctx, tx, r.StepID)
		if err != nil {
			return err
		}
		if st.State == jobs.StateQueued && st.DispatchGeneration == r.DispatchGeneration && job.CancelRequestedAt == nil {
			// Do not start an attempt on input that is no longer active:
			// record the truthful outcome instead.
			active, err := inputActive(ctx, tx, job)
			if err != nil {
				return err
			}
			if !active {
				outcome = fmt.Errorf("%w: step %s superseded", jobs.ErrInputInvalidated, st.Name)
				return supersedeLocked(ctx, tx, job, st, "bound input revision is no longer active")
			}
		}
		var name string
		err = tx.QueryRow(ctx, `
			UPDATE job_steps
			SET state = 'running', lease_owner = $3, attempt = attempt + 1, fencing_token = fencing_token + 1,
			    lease_expires_at = clock_timestamp() + $4::interval,
			    started_at = coalesce(started_at, now()), updated_at = now()
			WHERE id = $1 AND state = 'queued' AND dispatch_generation = $2 AND attempt - capacity_deferrals < max_attempts
			RETURNING name, attempt, fencing_token, lease_expires_at, attempt - capacity_deferrals`,
			r.StepID, r.DispatchGeneration, r.Owner, r.Lease).Scan(&name, &l.Attempt, &l.FencingToken, &l.ExpiresAt, &l.RetryUsed)
		if errors.Is(err, pgx.ErrNoRows) {
			st, gerr := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1", r.StepID))
			if gerr != nil {
				return gerr
			}
			switch {
			case st.DispatchGeneration != r.DispatchGeneration:
				return fmt.Errorf("%w: step generation is %d, message has %d", jobs.ErrStaleDispatch, st.DispatchGeneration, r.DispatchGeneration)
			case st.State.Leased():
				return fmt.Errorf("%w: step is already owned by an attempt", jobs.ErrConflict)
			case st.State == jobs.StateCanceled || job.CancelRequestedAt != nil:
				return fmt.Errorf("%w: step is %s", jobs.ErrCanceled, st.State)
			}
			return fmt.Errorf("%w: step is %s", jobs.ErrInvalidTransition, st.State)
		}
		if err != nil {
			return err
		}
		if _, err := appendEvent(ctx, tx, job.ID, EventStepRunning, map[string]any{
			"step_id": r.StepID, "step": name, "attempt": l.Attempt,
		}); err != nil {
			return err
		}
		_, err = refreshJobState(ctx, tx, job.ID, job.State)
		return err
	})
	if err != nil {
		return jobs.Lease{}, mapErr(err)
	}
	if outcome != nil {
		return jobs.Lease{}, outcome
	}
	return l, nil
}

// Renew extends the lease of the current owner to clock_timestamp() + d.
// It only succeeds for the matching owner and fencing token while the lease
// is unexpired, and returns the renewed lease with the step's state:
// cancel_requested tells the attempt to stop.
func (s *StepStore) Renew(ctx context.Context, l jobs.Lease, d time.Duration) (jobs.Lease, jobs.State, error) {
	if err := jobs.ValidateLeaseDuration(d); err != nil {
		return jobs.Lease{}, "", err
	}
	var state jobs.State
	err := s.pool.QueryRow(ctx, `
		UPDATE job_steps SET lease_expires_at = clock_timestamp() + $5::interval, updated_at = now()
		WHERE id = $1 AND lease_owner = $2 AND fencing_token = $3 AND dispatch_generation = $4
		  AND state IN ('running', 'cancel_requested') AND lease_expires_at > clock_timestamp()
		RETURNING lease_expires_at, state`,
		l.StepID, l.Owner, l.FencingToken, l.DispatchGeneration, d).Scan(&l.ExpiresAt, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		// Diagnose without changing anything.
		var lerr error
		_ = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			_, lerr = checkLease(ctx, tx, l)
			return nil
		})
		if lerr == nil {
			lerr = fmt.Errorf("%w: lease changed concurrently", jobs.ErrFenced)
		}
		return jobs.Lease{}, "", lerr
	}
	if err != nil {
		return jobs.Lease{}, "", mapErr(err)
	}
	return l, state, nil
}

// EmbeddingResult describes a committed embedding completion.
type EmbeddingResult = jobs.EmbeddingResult

// CompleteEmbedding commits an embedding result in one transaction,
// conditioned on: matching owner, fencing token and dispatch generation;
// unexpired lease; the job not being canceled; the bound asset revision
// still active with the generation the job was accepted with; and a valid
// vector of the step profile's dimension. It writes the effective embedding
// (unique per asset revision and profile), marks the step succeeded,
// refreshes the job aggregate and appends events.
//
// Stale attempts get jobs.ErrFenced, jobs.ErrLeaseLost or
// jobs.ErrStaleDispatch; invalidated input gets jobs.ErrInputInvalidated;
// an invalid vector (rejected by jobs.ValidateVector, by pgvector's input
// parser or by the profile dimension key) gets jobs.ErrInvalidVector; a
// deadlock or serialization failure gets jobs.ErrRetryable. In all these
// cases nothing changes. If cancellation was requested, cancel wins: the
// step becomes canceled, no result is written and jobs.ErrCanceled is
// returned.
func (s *StepStore) CompleteEmbedding(ctx context.Context, l jobs.Lease, vector []float32) (EmbeddingResult, error) {
	var res EmbeddingResult
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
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
		var gen int64
		var assetLC, revLC string
		err = tx.QueryRow(ctx, `
			SELECT a.generation, a.lifecycle, r.lifecycle
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			WHERE a.id = $1 AND r.revision = $2
			FOR SHARE OF a, r`, job.AssetID, job.AssetRevision).Scan(&gen, &assetLC, &revLC)
		if err != nil {
			return wrapNotFound(err, "asset revision")
		}
		if gen != job.AssetGeneration || assetLC != string(jobs.AssetActive) || revLC != string(jobs.RevisionActive) {
			return fmt.Errorf("%w: asset revision or generation changed", jobs.ErrInputInvalidated)
		}
		if st.ProfileID == "" {
			return fmt.Errorf("%w: step %s has no profile binding", jobs.ErrInvalidArgument, st.Name)
		}
		p, err := getProfile(ctx, tx, st.ProfileID)
		if err != nil {
			return err
		}
		if err := jobs.ValidateVector(vector, p.Dimension); err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO embeddings (asset_id, asset_revision, profile_id, dimension, embedding,
			                        job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5::text::public.vector, $6, $7, $8, $9)
			ON CONFLICT (asset_id, asset_revision, profile_id) DO NOTHING
			RETURNING id`,
			job.AssetID, job.AssetRevision, p.ID, p.Dimension, FormatVector(vector),
			job.ID, st.ID, st.Attempt, st.FencingToken).Scan(&res.EmbeddingID)
		if errors.Is(err, pgx.ErrNoRows) {
			res.Reused = true
			err = tx.QueryRow(ctx, `SELECT id FROM embeddings WHERE asset_id = $1 AND asset_revision = $2 AND profile_id = $3`,
				job.AssetID, job.AssetRevision, p.ID).Scan(&res.EmbeddingID)
		}
		if err != nil {
			return mapVectorErr(fmt.Errorf("postgres: write embedding: %w", err))
		}
		if _, err := tx.Exec(ctx, `
			UPDATE job_steps SET state = 'succeeded', lease_owner = NULL, lease_expires_at = NULL,
			       error_category = NULL, error_code = NULL, error_message = NULL,
			       finished_at = now(), updated_at = now()
			WHERE id = $1`, st.ID); err != nil {
			return err
		}
		if _, err := appendEvent(ctx, tx, job.ID, EventStepSucceeded, map[string]any{
			"step_id": st.ID, "step": st.Name, "attempt": st.Attempt,
			"embedding_id": res.EmbeddingID, "result_reused": res.Reused,
		}); err != nil {
			return err
		}
		_, err = refreshJobState(ctx, tx, job.ID, job.State)
		return err
	})
	if err != nil {
		return EmbeddingResult{}, mapErr(err)
	}
	if outcome != nil {
		return EmbeddingResult{}, outcome
	}
	return res, nil
}

// Fail records a failed attempt reported by its owner, under the same lease
// conditions as completion. A transient failure with attempts remaining
// moves to retry_wait due at clock_timestamp() + retryDelay; otherwise the
// step fails terminally. If cancellation was requested the step becomes
// canceled. It returns the resulting step state.
func (s *StepStore) Fail(ctx context.Context, l jobs.Lease, f jobs.Failure, retryDelay time.Duration) (jobs.State, error) {
	if err := f.Validate(); err != nil {
		return "", err
	}
	if retryDelay < 0 || retryDelay > jobs.MaxRetryDelay {
		return "", fmt.Errorf("%w: retry delay must be within 0..%s", jobs.ErrInvalidArgument, jobs.MaxRetryDelay)
	}
	var result jobs.State
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := getJob(ctx, tx, l.JobID, true)
		if err != nil {
			return err
		}
		st, err := checkLease(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			result = jobs.StateCanceled
			return finishCanceled(ctx, tx, job, st)
		}
		result, err = failStep(ctx, tx, job, st, f, retryDelay, EventStepAttemptFailed)
		return err
	})
	if err != nil {
		return "", mapErr(err)
	}
	return result, nil
}

// Supersede records that the owning attempt found its bound input
// invalidated (for example CompleteEmbedding returned
// jobs.ErrInputInvalidated): the step becomes superseded with
// CodeInputInvalidated, under the same lease conditions as completion
// (owner, fencing token, dispatch generation, unexpired lease). The outcome
// must be truthful: if the input is in fact still active,
// jobs.ErrInvalidTransition is returned and nothing changes. If cancellation
// was requested, cancel wins and the step becomes canceled. message is a
// safe reason (validated like Failure.Message; empty gets a default). It
// returns the resulting step state. Dependents are settled by the
// Coordinator.
func (s *StepStore) Supersede(ctx context.Context, l jobs.Lease, message string) (jobs.State, error) {
	if message == "" {
		message = "bound input revision is no longer active"
	}
	if err := (jobs.Failure{Category: jobs.CategoryPermanent, Code: jobs.CodeInputInvalidated, Message: message}).Validate(); err != nil {
		return "", err
	}
	var result jobs.State
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := getJob(ctx, tx, l.JobID, true)
		if err != nil {
			return err
		}
		st, err := checkLease(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			result = jobs.StateCanceled
			return finishCanceled(ctx, tx, job, st)
		}
		active, err := inputActive(ctx, tx, job)
		if err != nil {
			return err
		}
		if active {
			return fmt.Errorf("%w: the bound input is still active; report a failure instead", jobs.ErrInvalidTransition)
		}
		result = jobs.StateSuperseded
		return supersedeLocked(ctx, tx, job, st, message)
	})
	if err != nil {
		return "", mapErr(err)
	}
	return result, nil
}

// Reclaimed reports one expired lease recovered by ReclaimExpired.
type Reclaimed struct {
	JobID   string
	StepID  string
	Step    string
	TraceID string
	Attempt int
	// From is the leased state before reclaim (running or
	// cancel_requested); State is the resulting state.
	From  jobs.State
	State jobs.State
}

// ReclaimExpired recovers up to limit steps whose lease expired (see the
// StepStore policy). retryDelay maps the expired attempt number to the
// backoff before the step is due again; nil means due immediately. Each step
// is reclaimed in its own transaction under the job lock, so concurrent
// reclaimers and late completions cannot both win. A step whose reclaim
// fails does not stop the batch: the remaining steps are reclaimed and the
// errors are returned joined with the committed results.
func (s *StepStore) ReclaimExpired(ctx context.Context, limit int, retryDelay func(attempt int) time.Duration) ([]Reclaimed, error) {
	if limit < 1 || limit > MaxReclaimBatch {
		return nil, fmt.Errorf("%w: reclaim limit must be 1..%d", jobs.ErrInvalidArgument, MaxReclaimBatch)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM job_steps
		WHERE state IN ('running', 'cancel_requested') AND lease_expires_at <= clock_timestamp()
		ORDER BY lease_expires_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	var out []Reclaimed
	var errs []error
	for _, id := range ids {
		var rec *Reclaimed
		err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			job, err := lockJobOfStep(ctx, tx, id)
			if err != nil {
				return err
			}
			var expired bool
			st, err := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1 FOR UPDATE", id))
			if err != nil {
				return err
			}
			if !st.State.Leased() {
				return nil
			}
			if err := tx.QueryRow(ctx, `SELECT lease_expires_at <= clock_timestamp() FROM job_steps WHERE id = $1`, id).Scan(&expired); err != nil {
				return err
			}
			if !expired {
				return nil // renewed concurrently
			}
			if _, err := tx.Exec(ctx, `UPDATE job_steps SET fencing_token = fencing_token + 1 WHERE id = $1`, id); err != nil {
				return err
			}
			rec = &Reclaimed{JobID: job.ID, StepID: id, Step: st.Name, TraceID: job.TraceID, Attempt: st.Attempt, From: st.State}
			if st.State == jobs.StateCancelRequested {
				rec.State = jobs.StateCanceled
				return finishCanceled(ctx, tx, job, st)
			}
			var delay time.Duration
			if retryDelay != nil {
				delay = min(max(retryDelay(st.RetryUsed()), 0), jobs.MaxRetryDelay)
			}
			rec.State, err = failStep(ctx, tx, job, st, jobs.Failure{
				Category: jobs.CategoryTransient, Code: jobs.CodeLeaseExpired,
				Message: "attempt lease expired before completion",
			}, delay, EventStepLeaseExpired)
			return err
		})
		if err != nil {
			// One failing step must not block the others: record the
			// error and continue; the step is retried next time.
			errs = append(errs, fmt.Errorf("step %s: %w", id, mapErr(err)))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if rec != nil {
			out = append(out, *rec)
		}
	}
	return out, errors.Join(errs...)
}

// failStep moves a leased running step to retry_wait or failed. It records
// the cause event (attempt failed or lease expired) followed by the outcome
// event (retry scheduled or failed).
func failStep(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, f jobs.Failure, delay time.Duration, event string) (jobs.State, error) {
	next := jobs.StateFailed
	if jobs.ShouldRetry(f.Category, st.RetryUsed(), st.MaxAttempts) {
		next = jobs.StateRetryWait
	}
	if err := jobs.CheckTransition(st.State, next); err != nil {
		return "", err
	}
	class := classOf(f)
	var due *time.Time
	if err := tx.QueryRow(ctx, `
		UPDATE job_steps SET state = $2, lease_owner = NULL, lease_expires_at = NULL,
		       due_at = CASE WHEN $2 = 'retry_wait' THEN clock_timestamp() + $3::interval END,
		       finished_at = CASE WHEN $2 = 'failed' THEN now() END,
		       error_category = $4, error_code = $5, error_message = $6, failure_class = NULLIF($7, ''),
		       updated_at = now()
		WHERE id = $1
		RETURNING due_at`, st.ID, next, delay, f.Category, f.Code, f.Message, string(class)).Scan(&due); err != nil {
		return "", err
	}
	if class != "" {
		f.Class = class
		if err := recordFailure(ctx, tx, st, f, due); err != nil {
			return "", err
		}
	}
	ev := map[string]any{
		"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "state": next,
		"error_category": f.Category, "error_code": f.Code,
	}
	if class != "" {
		ev["failure_class"] = class
	}
	if due != nil {
		ev["next_retry_at"] = due.UTC().Format(time.RFC3339Nano)
	}
	if _, err := appendEvent(ctx, tx, job.ID, event, ev); err != nil {
		return "", err
	}
	outcome := EventStepFailed
	if next == jobs.StateRetryWait {
		outcome = EventStepRetryScheduled
	}
	if _, err := appendEvent(ctx, tx, job.ID, outcome, map[string]any{
		"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "max_attempts": st.MaxAttempts,
	}); err != nil {
		return "", err
	}
	_, err := refreshJobState(ctx, tx, job.ID, job.State)
	return next, err
}

// finishCanceled completes cancellation of a cancel_requested step.
func finishCanceled(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) error {
	if _, err := tx.Exec(ctx, `
		UPDATE job_steps SET state = 'canceled', lease_owner = NULL, lease_expires_at = NULL,
		       finished_at = now(), updated_at = now()
		WHERE id = $1`, st.ID); err != nil {
		return err
	}
	if _, err := appendEvent(ctx, tx, job.ID, EventStepCanceled, map[string]any{"step_id": st.ID, "step": st.Name}); err != nil {
		return err
	}
	_, err := refreshJobState(ctx, tx, job.ID, job.State)
	return err
}

// lockJobOfStep locks the job row of a step (job first, see package doc).
func lockJobOfStep(ctx context.Context, tx pgx.Tx, stepID string) (jobs.Job, error) {
	var jobID string
	if err := tx.QueryRow(ctx, `SELECT job_id FROM job_steps WHERE id = $1`, stepID).Scan(&jobID); err != nil {
		return jobs.Job{}, mapErr(wrapNotFound(err, "step"))
	}
	return getJob(ctx, tx, jobID, true)
}

// checkLease locks the step row and verifies the attempt still owns it.
// Order of checks: ownership/token (ErrFenced), dispatch generation
// (ErrStaleDispatch), expiry (ErrLeaseLost).
func checkLease(ctx context.Context, tx pgx.Tx, l jobs.Lease) (jobs.Step, error) {
	var live bool
	st, err := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id = $1 FOR UPDATE", l.StepID))
	if err != nil {
		return jobs.Step{}, mapErr(err)
	}
	if st.JobID != l.JobID {
		return jobs.Step{}, fmt.Errorf("%w: lease job does not match step", jobs.ErrInvalidArgument)
	}
	if !st.State.Leased() || st.LeaseOwner != l.Owner || st.FencingToken != l.FencingToken {
		return jobs.Step{}, fmt.Errorf("%w: step is %s with token %d", jobs.ErrFenced, st.State, st.FencingToken)
	}
	if st.DispatchGeneration != l.DispatchGeneration {
		return jobs.Step{}, fmt.Errorf("%w: step generation is %d", jobs.ErrStaleDispatch, st.DispatchGeneration)
	}
	if err := tx.QueryRow(ctx, `SELECT lease_expires_at > clock_timestamp() FROM job_steps WHERE id = $1`, l.StepID).Scan(&live); err != nil {
		return jobs.Step{}, err
	}
	if !live {
		return jobs.Step{}, fmt.Errorf("%w: lease expired", jobs.ErrLeaseLost)
	}
	return st, nil
}

const stepSelect = `
	SELECT id, job_id, name, depends_on, profile_id, state, attempt, max_attempts, lease_owner, lease_expires_at,
	       fencing_token, dispatch_generation, dispatched_at, dispatch_message_id::text, redispatch_count,
	       due_at, error_category, error_code, error_message,
	       created_at, updated_at, started_at, finished_at,
	       optional, optional_depends_on, coalesce(fan_in_of, ''), coalesce(parent_step_id::text, ''),
	       branch_key, branch_input_ref, coalesce(failure_class, ''),
	       capacity_deferrals, coalesce(capacity_wait_account, ''), capacity_wait_since
	FROM job_steps`

func scanStep(row pgx.Row) (jobs.Step, error) {
	var s jobs.Step
	var profile, owner, msgID, cat, code, msg *string
	err := row.Scan(&s.ID, &s.JobID, &s.Name, &s.DependsOn, &profile, &s.State, &s.Attempt, &s.MaxAttempts,
		&owner, &s.LeaseExpiresAt, &s.FencingToken, &s.DispatchGeneration, &s.DispatchedAt, &msgID, &s.RedispatchCount,
		&s.DueAt, &cat, &code, &msg,
		&s.CreatedAt, &s.UpdatedAt, &s.StartedAt, &s.FinishedAt,
		&s.Optional, &s.OptionalDependsOn, &s.FanInOf, &s.ParentStepID, &s.BranchKey, &s.BranchInputRef, &s.FailureClass,
		&s.CapacityDeferrals, &s.CapacityAccount, &s.CapacityWaitSince)
	if err != nil {
		return jobs.Step{}, wrapNotFound(err, "step")
	}
	deref := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	s.ProfileID, s.LeaseOwner, s.ErrorCode, s.ErrorMessage = deref(profile), deref(owner), deref(code), deref(msg)
	s.DispatchMessageID = deref(msgID)
	s.ErrorCategory = jobs.ErrorCategory(deref(cat))
	if len(s.OptionalDependsOn) == 0 {
		s.OptionalDependsOn = nil
	}
	return s, nil
}

// FormatVector renders v in pgvector text input format, e.g. "[1,-0.5,3e-07]".
// Components use the shortest representation that round-trips float32.
func FormatVector(v []float32) string {
	var b strings.Builder
	b.Grow(len(v)*10 + 2)
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}
