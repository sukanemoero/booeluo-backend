package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// MaxScheduleBatch bounds the candidates one SchedulerStore call handles.
const MaxScheduleBatch = 1000

// SchedulerStore implements the Coordinator's durable scheduling primitives.
// The Coordinator owns these transitions (no other role performs them):
//
//   - QueueDue: pending steps whose dependencies succeeded and due retry_wait
//     steps -> queued, with a new dispatch generation and the dispatch outbox
//     row in the same transaction (or superseded when the input is no longer
//     active).
//   - ReclaimExpired: expired leases -> retry_wait / failed / canceled
//     (StepStore.ReclaimExpired policy).
//   - RecoverDispatches: queued steps whose current dispatch was lost ->
//     redispatched (queued -> queued, new generation and outbox row) or
//     failed with jobs.CodeRedispatchExhausted (jobs.RedispatchPolicy).
//   - SettleBlocked: pending dependents of failed, canceled or superseded
//     steps -> canceled / superseded (jobs.SettleDependents), so every job
//     reaches a truthful terminal aggregate.
//
// Concurrency: candidates are selected without locks, then each candidate is
// handled in its own transaction that locks the job row with FOR UPDATE
// SKIP LOCKED (a job locked by another coordinator, worker or API
// transaction is skipped until the next tick), locks the step and re-checks
// every condition under the lock. Two coordinators can therefore run ticks
// concurrently without double-queuing or double-redispatching; P0 runs one
// replica. A crash or cancellation mid-transaction rolls back the whole
// change (state, outbox row and events together).
//
// Per-candidate failures do not stop the batch: the remaining candidates are
// processed and the errors are returned joined, together with the changes
// that were committed. A canceled context stops the batch. Transient
// failures (database errors) roll the candidate back and it is retried next
// tick. A deterministic failure to build or validate a step's dispatch
// message is not retried: the step fails with jobs.CodeDispatchInvalid
// (permanent), so it cannot hold its place at the head of the candidate
// order and starve other work.
type SchedulerStore struct {
	pool  *pgxpool.Pool
	steps *StepStore
	build func(jobs.Dispatch) (OutboxMessage, error)
	plan  messaging.RoutePlan
}

// NewSchedulerStore returns a SchedulerStore using pool. Dispatch messages
// carry the versioned envelope with the job's trace ID (DispatchMessage(""))
// and are bound to the legacy route default/1.
func NewSchedulerStore(pool *pgxpool.Pool) *SchedulerStore {
	return &SchedulerStore{pool: pool, steps: NewStepStore(pool), build: DispatchMessage(""), plan: messaging.DefaultRoutePlan()}
}

// NewRoutedSchedulerStore returns a SchedulerStore that binds every new
// dispatch to plan.RouteFor(step) (register the plan first with
// RouteStore.Ensure). RecoverDispatches also redispatches a queued step
// whose current dispatch row is still pending on a route that is no longer
// the step's route (route_changed): the old row is marked dead in the same
// transaction and the new generation fences any late copy of it.
func NewRoutedSchedulerStore(pool *pgxpool.Pool, plan messaging.RoutePlan) *SchedulerStore {
	s := NewSchedulerStore(pool)
	s.plan = plan
	s.build = RoutedDispatchMessage("", plan)
	return s
}

// RoutedDispatchMessage is DispatchMessage with the route of plan.
func RoutedDispatchMessage(traceID string, plan messaging.RoutePlan) func(jobs.Dispatch) (OutboxMessage, error) {
	build := DispatchMessage(traceID)
	return func(d jobs.Dispatch) (OutboxMessage, error) {
		m, err := build(d)
		m.Route = plan.RouteFor(d.StepName)
		return m, err
	}
}

// RedispatchReasonRouteChanged: the step's dispatch row was still pending
// on a route that is no longer the step's route.
const RedispatchReasonRouteChanged = "route_changed"

func checkBatch(limit int) error {
	if limit < 1 || limit > MaxScheduleBatch {
		return fmt.Errorf("%w: batch limit must be 1..%d", jobs.ErrInvalidArgument, MaxScheduleBatch)
	}
	return nil
}

type candidate struct{ jobID, stepID string }

// errSkipCandidate is returned by a candidate handler that found the
// candidate no longer eligible. It makes WithTx roll back (so nothing the
// handler might have written can commit) and eachCandidate treats it as a
// silent skip, not an error.
var errSkipCandidate = errors.New("candidate skipped")

func (s *SchedulerStore) candidates(ctx context.Context, sql string, args ...any) ([]candidate, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (candidate, error) {
		var c candidate
		err := r.Scan(&c.jobID, &c.stepID)
		return c, err
	})
}

// eachCandidate runs fn for every candidate in its own transaction after
// locking the job row (SKIP LOCKED; a locked job is skipped). fn returns the
// changes it committed.
func (s *SchedulerStore) eachCandidate(ctx context.Context, cs []candidate, fn func(tx pgx.Tx, job jobs.Job, stepID string) ([]jobs.StepChange, error)) ([]jobs.StepChange, error) {
	var out []jobs.StepChange
	var errs []error
	for _, c := range cs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		var changes []jobs.StepChange
		err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			changes = nil
			job, ok, err := lockJobSkipLocked(ctx, tx, c.jobID)
			if err != nil {
				return err
			}
			if !ok {
				return errSkipCandidate // job busy in another transaction
			}
			changes, err = fn(tx, job, c.stepID)
			return err
		})
		if errors.Is(err, errSkipCandidate) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("job %s step %s: %w", c.jobID, c.stepID, mapErr(err)))
			continue
		}
		out = append(out, changes...)
	}
	return out, errors.Join(errs...)
}

// lockJobSkipLocked locks a job row unless another transaction holds it.
func lockJobSkipLocked(ctx context.Context, tx pgx.Tx, jobID string) (jobs.Job, bool, error) {
	j, err := scanJob(tx.QueryRow(ctx, jobSelect+" WHERE id = $1 FOR UPDATE SKIP LOCKED", jobID))
	if errors.Is(err, jobs.ErrNotFound) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, mapErr(err)
	}
	return j, true, nil
}

// QueueDue queues up to limit eligible steps: pending steps whose
// dependencies all succeeded and retry_wait steps whose due time passed
// (database time), oldest first, skipping jobs with a cancel request. Each
// queued step gets a new dispatch generation and its dispatch outbox row in
// the same transaction (StepStore.Queue semantics); a step whose input is no
// longer active is superseded instead. A step that is no longer eligible
// when locked (handled concurrently) is skipped.
func (s *SchedulerStore) QueueDue(ctx context.Context, limit int) ([]jobs.StepChange, error) {
	if err := checkBatch(limit); err != nil {
		return nil, err
	}
	cs, err := s.candidates(ctx, `
		SELECT s.job_id, s.id FROM job_steps s JOIN jobs j ON j.id = s.job_id
		WHERE j.cancel_requested_at IS NULL AND (
		      `+readyPredicate+` OR `+retryReadyPredicate+`)
		ORDER BY coalesce(s.capacity_wait_since, s.due_at, s.created_at), s.id
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return s.eachCandidate(ctx, cs, func(tx pgx.Tx, job jobs.Job, stepID string) ([]jobs.StepChange, error) {
		if job.CancelRequestedAt != nil {
			return nil, errSkipCandidate
		}
		st, err := lockStep(ctx, tx, stepID)
		if err != nil {
			return nil, err
		}
		res, err := queueLocked(ctx, tx, job, st, s.build)
		if errors.Is(err, jobs.ErrInvalidTransition) {
			// No longer eligible (handled concurrently): roll back.
			return nil, fmt.Errorf("%w: %w", errSkipCandidate, err)
		}
		if err != nil {
			return nil, err
		}
		ch := jobs.StepChange{JobID: job.ID, StepID: st.ID, Step: st.Name, TraceID: job.TraceID,
			From: st.State, To: jobs.StateQueued, Attempt: st.Attempt, DispatchGeneration: res.dispatch.DispatchGeneration}
		switch {
		case res.superseded:
			ch.To, ch.Code, ch.DispatchGeneration = jobs.StateSuperseded, jobs.CodeInputInvalidated, st.DispatchGeneration
		case res.invalid != nil:
			ch.To, ch.Code, ch.DispatchGeneration = jobs.StateFailed, jobs.CodeDispatchInvalid, st.DispatchGeneration
			ch.Reason = res.invalid.Error()
		}
		return []jobs.StepChange{ch}, nil
	})
}

// ReclaimExpired recovers up to limit expired leases (StepStore.ReclaimExpired)
// and reports them as step changes.
func (s *SchedulerStore) ReclaimExpired(ctx context.Context, limit int, retryDelay func(attempt int) time.Duration) ([]jobs.StepChange, error) {
	recs, err := s.steps.ReclaimExpired(ctx, limit, retryDelay)
	out := make([]jobs.StepChange, 0, len(recs))
	for _, r := range recs {
		ch := jobs.StepChange{JobID: r.JobID, StepID: r.StepID, Step: r.Step, TraceID: r.TraceID,
			From: r.From, To: r.State, Attempt: r.Attempt, Reason: jobs.CodeLeaseExpired}
		if r.State != jobs.StateCanceled {
			ch.Code = jobs.CodeLeaseExpired
		}
		out = append(out, ch)
	}
	return out, err
}

// SettleBlocked settles up to limit jobs that have pending steps blocked by
// a failed, canceled or superseded dependency (jobs.SettleDependents, applied
// transitively within the job): canceled with jobs.CodeDependencyFailed or
// jobs.CodeDependencyCanceled, or superseded with jobs.CodeInputInvalidated.
// All settlements of a job commit in one transaction with their events and
// the refreshed job state.
func (s *SchedulerStore) SettleBlocked(ctx context.Context, limit int) ([]jobs.StepChange, error) {
	if err := checkBatch(limit); err != nil {
		return nil, err
	}
	cs, err := s.candidates(ctx, `
		SELECT DISTINCT ON (s.job_id) s.job_id, s.id FROM job_steps s
		WHERE (s.state = 'pending' AND EXISTS (
		      SELECT 1 FROM job_steps d
		      WHERE d.job_id = s.job_id AND d.parent_step_id IS NULL AND d.name = ANY (s.depends_on)
		        AND d.state IN ('failed', 'canceled', 'superseded')))
		   OR `+fanInBlockedPredicate+`
		ORDER BY s.job_id
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return s.eachCandidate(ctx, cs, func(tx pgx.Tx, job jobs.Job, _ string) ([]jobs.StepChange, error) {
		rows, err := tx.Query(ctx, stepSelect+" WHERE job_id = $1 ORDER BY created_at, name FOR UPDATE", job.ID)
		if err != nil {
			return nil, err
		}
		steps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Step, error) { return scanStep(r) })
		if err != nil {
			return nil, err
		}
		byID := make(map[string]jobs.Step, len(steps))
		for _, st := range steps {
			byID[st.ID] = st
		}
		branches, err := loadBranches(ctx, tx, job.ID)
		if err != nil {
			return nil, err
		}
		settlements := jobs.SettleJob(steps, branches)
		if len(settlements) == 0 {
			return nil, errSkipCandidate
		}
		var out []jobs.StepChange
		for _, set := range settlements {
			st := byID[set.StepID]
			event, msg := EventStepCanceled, "a dependency was canceled; the step cannot run"
			switch set.Code {
			case jobs.CodeDependencyFailed:
				msg = "a dependency failed; the step cannot run"
			case jobs.CodeInputInvalidated:
				event, msg = EventStepSuperseded, "a dependency was superseded because the bound input is no longer active"
			case jobs.CodeFanInInconsistent:
				event, msg = EventStepFailed, "the fan-out manifest is missing or does not match its children"
			}
			if err := markTerminal(ctx, tx, job, st, set.To, jobs.CategoryPermanent, set.Code, msg, event, nil); err != nil {
				return nil, err
			}
			out = append(out, jobs.StepChange{JobID: job.ID, StepID: st.ID, Step: st.Name, TraceID: job.TraceID,
				From: st.State, To: set.To, Code: set.Code, Attempt: st.Attempt, DispatchGeneration: st.DispatchGeneration})
		}
		if _, err := refreshJobState(ctx, tx, job.ID, job.State); err != nil {
			return nil, err
		}
		return out, nil
	})
}

// RecoverDispatches handles up to limit queued steps whose current dispatch
// may be lost, as decided by p (jobs.RedispatchPolicy) at database time:
// redispatch with a new generation and outbox row (the old message is fenced
// at claim), fail with jobs.CodeRedispatchExhausted when the budget is used
// up, or supersede when the input is no longer active. Steps of jobs with a
// cancel request are left to cancellation.
//
// It also returns the number of queued steps whose dispatch row is still
// pending longer than the base stale threshold: the outbox is not
// publishing (for example the outbox role is down). Those are not
// redispatched (a new row would wait just the same) but reported so the
// condition is never silent.
func (s *SchedulerStore) RecoverDispatches(ctx context.Context, p jobs.RedispatchPolicy, limit int) ([]jobs.StepChange, int, error) {
	if err := checkBatch(limit); err != nil {
		return nil, 0, err
	}
	if err := p.Validate(); err != nil {
		return nil, 0, err
	}
	// Prefilter with the policy's thresholds; the decision is re-made in Go
	// (jobs.RedispatchPolicy.Decide) under the locks.
	steps, backends, revisions := s.plan.StepRoutes()
	cs, err := s.candidates(ctx, `
		SELECT s.job_id, s.id FROM job_steps s
		LEFT JOIN outbox o ON o.message_id = s.dispatch_message_id
		WHERE s.state = 'queued' AND (
		      (o.status = 'pending' AND (o.backend, o.route_revision) IS DISTINCT FROM (
		          coalesce((SELECT r.b FROM unnest($4::text[], $5::text[], $6::int[]) r(st, b, v) WHERE r.st = s.name), 'default'),
		          coalesce((SELECT r.v FROM unnest($4::text[], $5::text[], $6::int[]) r(st, b, v) WHERE r.st = s.name), 1)))
		   OR o.status = 'dead'
		   OR (o.status = 'published'
		       AND coalesce(o.published_at, s.dispatched_at)
		           <= clock_timestamp() - $1::interval * power(2, least(s.redispatch_count, $2)))
		   OR (o.id IS NULL
		       AND s.dispatched_at <= clock_timestamp() - $1::interval * power(2, least(s.redispatch_count, $2))))
		ORDER BY s.dispatched_at, s.id
		LIMIT $3`, p.StaleAfter, jobs.MaxStaleBackoffExponent, limit, steps, backends, revisions)
	if err != nil {
		return nil, 0, err
	}
	changes, err := s.eachCandidate(ctx, cs, func(tx pgx.Tx, job jobs.Job, stepID string) ([]jobs.StepChange, error) {
		return s.recoverDispatch(ctx, tx, job, stepID, p)
	})
	var lagging int
	if lerr := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM job_steps s JOIN outbox o ON o.message_id = s.dispatch_message_id
		WHERE s.state = 'queued' AND o.status = 'pending' AND s.dispatched_at <= clock_timestamp() - $1::interval`,
		p.StaleAfter).Scan(&lagging); lerr != nil {
		err = errors.Join(err, mapErr(lerr))
	}
	return changes, lagging, err
}

func (s *SchedulerStore) recoverDispatch(ctx context.Context, tx pgx.Tx, job jobs.Job, stepID string, p jobs.RedispatchPolicy) ([]jobs.StepChange, error) {
	if job.CancelRequestedAt != nil {
		return nil, errSkipCandidate
	}
	st, err := lockStep(ctx, tx, stepID)
	if err != nil {
		return nil, err
	}
	if st.State != jobs.StateQueued {
		return nil, errSkipCandidate
	}
	var status, backend *string
	var revision *int
	var publishedAt *time.Time
	var now time.Time
	if err := tx.QueryRow(ctx, `
		SELECT o.status, o.published_at, clock_timestamp(), o.backend, o.route_revision
		FROM (SELECT 1) x LEFT JOIN outbox o ON o.message_id = NULLIF($1, '')::uuid`,
		st.DispatchMessageID).Scan(&status, &publishedAt, &now, &backend, &revision); err != nil {
		return nil, err
	}
	if status != nil && *status == string(jobs.OutboxPending) && backend != nil &&
		(messaging.Route{Backend: *backend, Revision: *revision}) != s.plan.RouteFor(st.Name) {
		return s.rerouteDispatch(ctx, tx, job, st, messaging.Route{Backend: *backend, Revision: *revision})
	}
	ds := jobs.DispatchState{PublishedAt: publishedAt, RedispatchCount: st.RedispatchCount,
		Attempt: st.RetryUsed(), MaxAttempts: st.MaxAttempts, DispatchedAt: st.UpdatedAt}
	if st.DispatchedAt != nil {
		ds.DispatchedAt = *st.DispatchedAt
	}
	if status != nil {
		ds.Outbox = jobs.OutboxStatus(*status)
	}
	action, reason := p.Decide(ds, now)
	if action == jobs.DispatchWait {
		return nil, errSkipCandidate
	}
	ch := jobs.StepChange{JobID: job.ID, StepID: st.ID, Step: st.Name, TraceID: job.TraceID,
		From: st.State, Reason: reason, Attempt: st.Attempt, DispatchGeneration: st.DispatchGeneration}
	active, err := inputActive(ctx, tx, job)
	if err != nil {
		return nil, err
	}
	switch {
	case !active:
		ch.To, ch.Code = jobs.StateSuperseded, jobs.CodeInputInvalidated
		err = supersedeLocked(ctx, tx, job, st, "bound input revision is no longer active")
	case action == jobs.DispatchExhausted:
		ch.To, ch.Code = jobs.StateFailed, jobs.CodeRedispatchExhausted
		msg := fmt.Sprintf("dispatch lost (%s) and the redispatch budget is exhausted after %d redispatches", reason, st.RedispatchCount)
		err = terminateLocked(ctx, tx, job, st, jobs.StateFailed, jobs.CategoryTransient, jobs.CodeRedispatchExhausted, msg,
			EventStepFailed, map[string]any{"reason": reason, "redispatch_count": st.RedispatchCount, "max_redispatches": p.MaxRedispatches})
	default:
		var d jobs.Dispatch
		d, err = dispatchStep(ctx, tx, job, st, s.build, reason)
		ch.To, ch.DispatchGeneration = jobs.StateQueued, d.DispatchGeneration
		if errors.Is(err, errDispatchInvalid) {
			ch.To, ch.Code, ch.DispatchGeneration = jobs.StateFailed, jobs.CodeDispatchInvalid, st.DispatchGeneration
			err = failDispatchInvalid(ctx, tx, job, st, err)
		}
	}
	if err != nil {
		return nil, err
	}
	return []jobs.StepChange{ch}, nil
}

// rerouteDispatch handles a queued step whose current dispatch row is
// still pending on old, a route that is no longer the step's route: the
// old row is marked dead (its route binding never changes) and the step is
// redispatched with a new generation on the current route, as one audited
// transaction (event step.redispatched, reason route_changed). A copy of
// the old message that an outbox already published is fenced at claim by
// the generation. Superseded input and an exhausted redispatch budget are
// handled as for any lost dispatch.
func (s *SchedulerStore) rerouteDispatch(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, old messaging.Route) ([]jobs.StepChange, error) {
	ch := jobs.StepChange{JobID: job.ID, StepID: st.ID, Step: st.Name, TraceID: job.TraceID, From: st.State,
		Reason: RedispatchReasonRouteChanged, Attempt: st.Attempt, DispatchGeneration: st.DispatchGeneration}
	if _, err := tx.Exec(ctx, `
		UPDATE outbox SET status = 'dead', attempts = attempts + 1, claimed_by = NULL, claim_expires_at = NULL,
		       last_error = $2
		WHERE message_id = $1::uuid AND status = 'pending'`, st.DispatchMessageID,
		fmt.Sprintf("route %s/%d retired for step %s; redispatched on %s/%d", old.Backend, old.Revision, st.Name,
			s.plan.RouteFor(st.Name).Backend, s.plan.RouteFor(st.Name).Revision)); err != nil {
		return nil, mapErr(err)
	}
	active, err := inputActive(ctx, tx, job)
	if err != nil {
		return nil, err
	}
	switch {
	case !active:
		ch.To, ch.Code = jobs.StateSuperseded, jobs.CodeInputInvalidated
		err = supersedeLocked(ctx, tx, job, st, "bound input revision is no longer active")
	case st.RedispatchCount >= jobs.MaxRedispatches:
		ch.To, ch.Code = jobs.StateFailed, jobs.CodeRedispatchExhausted
		err = terminateLocked(ctx, tx, job, st, jobs.StateFailed, jobs.CategoryTransient, jobs.CodeRedispatchExhausted,
			"dispatch route changed and the redispatch budget is exhausted", EventStepFailed, nil)
	default:
		var d jobs.Dispatch
		d, err = dispatchStep(ctx, tx, job, st, s.build, RedispatchReasonRouteChanged)
		ch.To, ch.DispatchGeneration = jobs.StateQueued, d.DispatchGeneration
		if errors.Is(err, errDispatchInvalid) {
			ch.To, ch.Code, ch.DispatchGeneration = jobs.StateFailed, jobs.CodeDispatchInvalid, st.DispatchGeneration
			err = failDispatchInvalid(ctx, tx, job, st, err)
		}
	}
	if err != nil {
		return nil, err
	}
	return []jobs.StepChange{ch}, nil
}
