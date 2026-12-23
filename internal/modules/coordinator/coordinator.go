// Package coordinator is the scheduling feature module: it periodically
// advances durable job state in PostgreSQL. It never runs provider code,
// decodes images or depends on worker memory; every decision is re-made from
// the database, so a restarted coordinator resumes exactly where the durable
// state is.
//
// One tick runs these phases, each bounded by a batch size:
//
//  1. Reclaim expired leases: running -> retry_wait (due after capped
//     exponential backoff with full jitter) or failed when attempts are
//     exhausted; cancel_requested -> canceled.
//  2. Settle blocked dependents: pending steps of a failed, canceled or
//     superseded dependency -> canceled / superseded with an explicit code,
//     so jobs reach a truthful terminal aggregate.
//  3. Recover lost dispatches: queued steps whose current outbox row is dead,
//     or which stayed unclaimed after publish beyond the stale threshold ->
//     redispatch with a new generation (old messages are fenced at claim) or
//     fail with redispatch_exhausted once the budget is used up.
//  4. Queue due work: pending steps whose dependencies succeeded and due
//     retry_wait steps -> queued, with the dispatch outbox row in the same
//     transaction.
//
// Phases are independent: a failing phase is logged and the others still
// run. Tick is synchronous (tests call it directly). Run repeats ticks: at
// once while some phase hit its batch limit (a backlog), otherwise after the
// poll interval. Every transition is a per-candidate database transaction
// that locks the job (SKIP LOCKED) and re-checks its conditions, so repeated
// or concurrent ticks never duplicate logical work; a tick interrupted by
// shutdown or a crash leaves each candidate either fully changed or
// untouched.
package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Store is the durable scheduling state the coordinator needs (implemented
// by postgres.SchedulerStore).
type Store interface {
	ReclaimExpired(ctx context.Context, limit int, retryDelay func(attempt int) time.Duration) ([]jobs.StepChange, error)
	SettleBlocked(ctx context.Context, limit int) ([]jobs.StepChange, error)
	RecoverDispatches(ctx context.Context, p jobs.RedispatchPolicy, limit int) ([]jobs.StepChange, int, error)
	QueueDue(ctx context.Context, limit int) ([]jobs.StepChange, error)
}

// Options configures a Coordinator. All fields except Rand and Logger are
// required.
type Options struct {
	PollInterval     time.Duration
	BatchSize        int
	ReclaimBatchSize int
	Redispatch       jobs.RedispatchPolicy
	// Retry is the backoff before a step whose lease expired is due again.
	Retry jobs.RetryPolicy
	// Rand returns values in [0, 1) for jitter. Default math/rand/v2.
	Rand   func() float64
	Logger *slog.Logger
}

// Validate checks the required options.
func (o Options) Validate() error {
	if o.PollInterval <= 0 || o.BatchSize < 1 || o.ReclaimBatchSize < 1 {
		return errors.New("coordinator: poll interval and batch sizes are required")
	}
	if err := o.Redispatch.Validate(); err != nil {
		return fmt.Errorf("coordinator: %w", err)
	}
	if o.Retry.Base <= 0 || o.Retry.Max < o.Retry.Base || o.Retry.Max > jobs.MaxRetryDelay {
		return fmt.Errorf("coordinator: retry backoff must satisfy 0 < base <= max <= %s", jobs.MaxRetryDelay)
	}
	return nil
}

// Stats are cumulative counters (safe for concurrent reads).
type Stats struct {
	Ticks        int64
	FailedTicks  int64 // ticks in which at least one phase failed
	Queued       int64 // steps queued (including from retry_wait)
	Redispatched int64 // lost dispatches redispatched
	Reclaimed    int64 // expired leases reclaimed
	Settled      int64 // blocked dependents canceled or superseded
	Failed       int64 // steps failed by the coordinator (attempts or redispatch budget exhausted)
	Superseded   int64 // steps superseded because the input is no longer active
}

// Coordinator runs scheduling ticks.
type Coordinator struct {
	store Store
	opts  Options
	log   *slog.Logger

	ticks, failedTicks, queued, redispatched, reclaimed, settled, failed, superseded atomic.Int64
	// progress is the time (Unix nanoseconds) the run loop last completed
	// a tick, successful or not (liveness).
	progress atomic.Int64
}

// LastProgress returns when the run loop last completed a tick, failed
// ticks included (initially the construction time). A stale value means
// the loop is wedged, not that the database is unavailable.
func (c *Coordinator) LastProgress() time.Time { return time.Unix(0, c.progress.Load()) }

// New returns a Coordinator.
func New(store Store, opts Options) (*Coordinator, error) {
	if store == nil {
		return nil, errors.New("coordinator: store is required")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.Rand == nil {
		opts.Rand = rand.Float64
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	c := &Coordinator{store: store, opts: opts, log: log}
	c.progress.Store(time.Now().UnixNano())
	return c, nil
}

// Stats returns the current counters.
func (c *Coordinator) Stats() Stats {
	return Stats{
		Ticks: c.ticks.Load(), FailedTicks: c.failedTicks.Load(), Queued: c.queued.Load(),
		Redispatched: c.redispatched.Load(), Reclaimed: c.reclaimed.Load(), Settled: c.settled.Load(),
		Failed: c.failed.Load(), Superseded: c.superseded.Load(),
	}
}

// Result summarizes one tick.
type Result struct {
	Changes []jobs.StepChange
	// Backlog reports that some phase hit its batch limit, so more work may
	// be waiting.
	Backlog bool
	// LaggingDispatches counts queued steps whose dispatch row the outbox
	// has not published within the base stale threshold.
	LaggingDispatches int
}

// Tick runs one scheduling pass (all phases) and returns the committed
// changes. Errors of individual phases are joined; the other phases still
// run. A canceled ctx stops the tick early.
func (c *Coordinator) Tick(ctx context.Context) (Result, error) {
	c.ticks.Add(1)
	var res Result
	var errs []error
	phase := func(name string, limit int, run func() ([]jobs.StepChange, error)) {
		if ctx.Err() != nil {
			return
		}
		changes, err := run()
		c.record(changes)
		res.Changes = append(res.Changes, changes...)
		if len(changes) >= limit {
			res.Backlog = true
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	phase("reclaim expired leases", c.opts.ReclaimBatchSize, func() ([]jobs.StepChange, error) {
		return c.store.ReclaimExpired(ctx, c.opts.ReclaimBatchSize, c.retryDelay)
	})
	phase("settle blocked dependents", c.opts.BatchSize, func() ([]jobs.StepChange, error) {
		return c.store.SettleBlocked(ctx, c.opts.BatchSize)
	})
	phase("recover lost dispatches", c.opts.BatchSize, func() ([]jobs.StepChange, error) {
		changes, lagging, err := c.store.RecoverDispatches(ctx, c.opts.Redispatch, c.opts.BatchSize)
		res.LaggingDispatches = lagging
		return changes, err
	})
	phase("queue due steps", c.opts.BatchSize, func() ([]jobs.StepChange, error) {
		return c.store.QueueDue(ctx, c.opts.BatchSize)
	})
	if res.LaggingDispatches > 0 {
		c.log.Warn("queued steps wait for the outbox to publish their dispatch longer than the stale threshold; is the outbox role running?",
			"steps", res.LaggingDispatches, "threshold", c.opts.Redispatch.StaleAfter)
	}
	err := errors.Join(errs...)
	if err != nil {
		c.failedTicks.Add(1)
	}
	return res, err
}

func (c *Coordinator) retryDelay(attempt int) time.Duration {
	return c.opts.Retry.Delay(attempt, c.opts.Rand)
}

// record counts and logs committed changes.
func (c *Coordinator) record(changes []jobs.StepChange) {
	for _, ch := range changes {
		log := c.log.With("job_id", ch.JobID, "step_id", ch.StepID, "step", ch.Step, "trace_id", ch.TraceID,
			"from", ch.From, "to", ch.To, "attempt", ch.Attempt, "dispatch_generation", ch.DispatchGeneration)
		switch {
		case ch.To == jobs.StateSuperseded:
			c.superseded.Add(1)
			log.Warn("step superseded: bound input is no longer active", "error_code", ch.Code)
		case ch.Code == jobs.CodeLeaseExpired || ch.Reason == jobs.CodeLeaseExpired:
			c.reclaimed.Add(1)
			if ch.To == jobs.StateFailed {
				c.failed.Add(1)
				log.Error("expired lease reclaimed; attempts exhausted, step failed", "error_code", ch.Code)
			} else {
				log.Warn("expired lease reclaimed")
			}
		case ch.Code == jobs.CodeDependencyFailed || ch.Code == jobs.CodeDependencyCanceled:
			c.settled.Add(1)
			log.Info("blocked dependent settled", "error_code", ch.Code)
		case ch.Code == jobs.CodeDispatchInvalid:
			c.failed.Add(1)
			log.Error("dispatch message cannot be built; step failed", "error_code", ch.Code, "reason", ch.Reason)
		case ch.Code == jobs.CodeRedispatchExhausted:
			c.failed.Add(1)
			log.Error("dispatch lost and redispatch budget exhausted; step failed", "reason", ch.Reason, "error_code", ch.Code)
		case ch.From == jobs.StateQueued && ch.To == jobs.StateQueued:
			c.redispatched.Add(1)
			log.Warn("lost dispatch redispatched with a new generation", "reason", ch.Reason)
		case ch.To == jobs.StateQueued:
			c.queued.Add(1)
			log.Debug("step queued")
		default:
			log.Info("step changed", "error_code", ch.Code, "reason", ch.Reason)
		}
	}
}

// Run ticks until ctx is canceled, then returns nil. A tick in progress at
// cancellation stops at the next candidate; its open transaction is rolled
// back. Failed ticks are logged and retried after the poll interval, so a
// failing database never causes a hot loop.
func (c *Coordinator) Run(ctx context.Context) error {
	c.log.Info("coordinator started", "poll_interval", c.opts.PollInterval, "batch_size", c.opts.BatchSize,
		"reclaim_batch_size", c.opts.ReclaimBatchSize, "stale_dispatch_after", c.opts.Redispatch.StaleAfter,
		"max_redispatches", c.opts.Redispatch.MaxRedispatches)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			c.logStopped()
			return nil
		case <-timer.C:
		}
		res, err := c.Tick(ctx)
		c.progress.Store(time.Now().UnixNano())
		if err != nil && ctx.Err() == nil {
			c.log.Error("coordinator tick failed", "error", err)
		}
		wait := c.opts.PollInterval
		if err == nil && res.Backlog {
			wait = 0
		}
		timer.Reset(wait)
	}
}

func (c *Coordinator) logStopped() {
	s := c.Stats()
	c.log.Info("coordinator stopped", "ticks", s.Ticks, "failed_ticks", s.FailedTicks, "queued", s.Queued,
		"redispatched", s.Redispatched, "reclaimed", s.Reclaimed, "settled", s.Settled, "failed", s.Failed,
		"superseded", s.Superseded)
}
