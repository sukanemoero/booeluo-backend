// Package worker is the shared, image-agnostic worker runtime: it owns the
// execution protocol of a step attempt and delegates only the step-specific
// work to a Handler. It never publishes downstream work and contains no
// image or provider logic.
//
// Protocol for every delivery (see the P0 runtime contract):
//
//  1. Fetch at most the free capacity (Options.Concurrency in flight): each
//     slot pulls one message at a time, so a message is processed as soon
//     as it arrives and a freed slot fetches again immediately. The broker
//     ack timer is restarted (InProgress) on receipt, before the claim.
//  2. Strictly decode the dispatch envelope. A malformed or unsupported
//     message, a message for another step, an envelope inconsistent with the
//     durable step/job, or an unknown step is terminated (Term with a
//     logged reason): it can never succeed, so it is not redelivered.
//  3. Claim the step for the envelope's dispatch generation (database time,
//     fencing token). Durable proof that the dispatch is obsolete — stale
//     generation, step no longer claimable (terminal, retry_wait, ...),
//     canceled, or input invalidated (the claim commits the superseded
//     outcome) — is acknowledged. A step owned by another live attempt is
//     negatively acknowledged with a delay (never acknowledged away: the
//     broker delivery stays a recovery path until MaxDeliver, and the
//     database lease is reclaimed by the Coordinator). Database errors are
//     negatively acknowledged with a delay.
//  4. Run the handler with a deadline. While it runs, the lease is renewed
//     in the database (database time) and the broker ack timer is extended
//     (InProgress) every RenewInterval. A lost lease or ownership (fenced,
//     expired, stale, or no confirmed renewal for LeaseDuration -
//     RenewInterval) cancels
//     the handler and nothing is committed; cancel_requested observed on
//     renewal cancels the handler and the attempt is finished as canceled.
//  5. Commit: a handler result is committed by its Commit function
//     (fenced on owner, token, generation, unexpired lease and active
//     input). A handler error is recorded with StepStore.Fail (transient
//     with RetryPolicy delay, raised to the handler's Failure.RetryAfter
//     when it set one, or permanent); invalidated input with
//     StepStore.Supersede.
//  6. Acknowledge only after the outcome is durable. If the commit itself
//     fails (database unavailable, fenced, lease lost) the delivery is not
//     acknowledged (Nak with delay), so redelivery or lease reclaim
//     recovers. An application retry is scheduled in the database and the
//     delivery is then acknowledged: there is no second broker retry.
//  7. On shutdown (Run's context canceled) fetching stops; in-flight
//     attempts may finish within DrainDeadline, after which they are
//     canceled and recorded as a transient failure (worker_shutdown) so the
//     step is retried; if even that fails, the lease expires and is
//     reclaimed.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// StepStore is the durable step state the runtime needs (implemented by
// postgres.StepStore).
type StepStore interface {
	Get(ctx context.Context, stepID string) (jobs.Step, error)
	Claim(ctx context.Context, r jobs.ClaimRequest) (jobs.Lease, error)
	Renew(ctx context.Context, l jobs.Lease, d time.Duration) (jobs.Lease, jobs.State, error)
	Fail(ctx context.Context, l jobs.Lease, f jobs.Failure, retryDelay time.Duration) (jobs.State, error)
	Supersede(ctx context.Context, l jobs.Lease, message string) (jobs.State, error)
}

// JobReader reads jobs (implemented by postgres.JobStore).
type JobReader interface {
	Get(ctx context.Context, id string) (jobs.Job, error)
}

// Source fetches deliveries (implemented by natsjs.PullConsumer). Fetch
// returns at most max deliveries and waits no longer than ctx allows; a
// canceled or expired wait returns what arrived without an error.
type Source interface {
	Fetch(ctx context.Context, max int) ([]messaging.Delivery, error)
}

// Task is one claimed attempt handed to a Handler.
type Task struct {
	// Dispatch is the validated envelope.
	Dispatch messaging.Dispatch
	// Job and Step are the durable records read before the claim (the
	// step's attempt fields predate the claim; Lease is authoritative).
	Job  jobs.Job
	Step jobs.Step
	// Lease is the attempt's proof of ownership at claim time. Fenced
	// checkpoints may use it: renewals only extend the database expiry,
	// which the store checks in database time, and keep owner, fencing
	// token and dispatch generation unchanged.
	Lease jobs.Lease
	// Logger carries the attempt's correlation fields.
	Logger *slog.Logger
}

// Commit durably records a handler's result under lease (the latest renewed
// lease of the attempt). It must be a single fenced transaction (for
// example postgres.StepStore.CompleteEmbedding) and return the domain
// errors of that primitive.
type Commit func(ctx context.Context, lease jobs.Lease) error

// Handler executes the step-specific part of an attempt. Handle must honor
// ctx (canceled on lost lease, cancellation, timeout or shutdown), must not
// write durable state itself except through fenced checkpoints, and must
// not publish downstream work. A fenced checkpoint is a single transaction
// of a step-specific store that first verifies the attempt's lease (owner,
// fencing token, dispatch generation, unexpired) exactly like a Commit —
// for example storage.Store, which records an external send before the
// request and its observed outcome afterwards, because a side effect
// outside the database cannot wait for the Commit. A checkpoint never
// finishes the step; a fenced, stale or lost-lease checkpoint error must be
// returned unchanged (not as a *Failure), so the runtime records nothing
// for the stale attempt beyond what its own fenced calls allow. It
// returns a Commit for its result, or an error: a *Failure to classify it,
// an error wrapping jobs.ErrInputInvalidated when the bound input is no
// longer active, or any other error (recorded as a transient handler_error
// with a generic message).
type Handler interface {
	// Step is the step name the handler executes, e.g. "embedding".
	Step() string
	Handle(ctx context.Context, t Task) (Commit, error)
}

// Failure is a classified handler error. Message is persisted and must be
// safe (no secrets, file system paths or image content); Err is only
// logged.
type Failure struct {
	jobs.Failure
	Err error
	// RetryAfter is an optional minimum delay before the next attempt of a
	// transient failure (TransientAfter): the runtime schedules the retry
	// after max(backoff, RetryAfter), with RetryAfter capped at
	// jobs.MaxRetryDelay. It is not persisted (only the resulting due time
	// is) and is ignored for permanent failures.
	RetryAfter time.Duration
}

func (f *Failure) Error() string {
	if f.Err != nil {
		return fmt.Sprintf("%s (%s): %s: %v", f.Code, f.Category, f.Message, f.Err)
	}
	return fmt.Sprintf("%s (%s): %s", f.Code, f.Category, f.Message)
}

func (f *Failure) Unwrap() error { return f.Err }

// Permanent returns a permanent Failure: retrying cannot succeed.
func Permanent(code, message string, err error) error {
	return &Failure{Failure: jobs.Failure{Category: jobs.CategoryPermanent, Code: code, Message: message}, Err: err}
}

// Transient returns a transient Failure: a later attempt may succeed.
func Transient(code, message string, err error) error {
	return &Failure{Failure: jobs.Failure{Category: jobs.CategoryTransient, Code: code, Message: message}, Err: err}
}

// TransientAfter returns a transient Failure whose next attempt must not
// start before after has passed: use it when the handler knows the earliest
// time a retry can make progress (for example waiting for an earlier
// upload to become visible). The retry delay is max(backoff, after); after
// is capped at jobs.MaxRetryDelay, and after <= 0 behaves like Transient.
func TransientAfter(code, message string, after time.Duration, err error) error {
	return &Failure{Failure: jobs.Failure{Category: jobs.CategoryTransient, Code: code, Message: message}, Err: err,
		RetryAfter: max(after, 0)}
}

// Classified returns a Failure with a typed class (jobs.FailureClass);
// its category is the class's category, so a transient or
// resource_pressure class is retried with durable backoff (bounded by the
// step's max attempts) and every other class fails the step. The class is
// persisted with the step and its failure history (job_step_failures).
func Classified(class jobs.FailureClass, code, message string, err error) error {
	return &Failure{Failure: jobs.Failure{Category: class.Category(), Code: code, Message: message, Class: class}, Err: err}
}

// ClassifiedAfter is Classified with a minimum retry delay (see
// TransientAfter; ignored for a permanent class), e.g. a provider's
// supported Retry-After.
func ClassifiedAfter(class jobs.FailureClass, code, message string, after time.Duration, err error) error {
	return &Failure{Failure: jobs.Failure{Category: class.Category(), Code: code, Message: message, Class: class}, Err: err,
		RetryAfter: max(after, 0)}
}

// Error codes recorded by the runtime itself.
const (
	CodeHandlerError    = "handler_error"
	CodeHandlerPanic    = "handler_panic"
	CodeHandlerTimeout  = "handler_timeout"
	CodeWorkerShutdown  = "worker_shutdown"
	CodeCancelRequested = "cancel_requested"
	CodeInvalidResult   = "invalid_result"
	CodeCommitRejected  = "commit_rejected"
	CodeSupersedeDenied = "supersede_rejected"
)

// Action is what the runtime did with a delivery.
type Action string

// Actions.
const (
	ActionAck  Action = "ack"
	ActionNak  Action = "nak"
	ActionTerm Action = "term"
)

// Outcome reports how a delivery was settled.
type Outcome struct {
	Action Action
	// Reason is a short description for logs and tests.
	Reason string
	// State is the step state recorded by this attempt, if any.
	State jobs.State
	// Delay is the redelivery delay of a Nak.
	Delay time.Duration
	// SettleErr is the error of the Ack/Nak/Term call itself, if any.
	SettleErr error
}

// Options configures a Runtime. All durations are required.
type Options struct {
	// Owner identifies this worker process in leases (unique per process).
	Owner string
	// Concurrency bounds attempts in flight (and therefore messages
	// fetched). Default 1.
	Concurrency int
	// LeaseDuration is the database lease granted by a claim or renewal.
	LeaseDuration time.Duration
	// RenewInterval is the period of lease renewal and broker InProgress.
	// It must be at most half the lease duration (and below the broker's
	// AckWait, enforced by configuration).
	RenewInterval time.Duration
	// HandlerTimeout bounds one handler call.
	HandlerTimeout time.Duration
	// StoreTimeout bounds each store call and broker acknowledgement.
	StoreTimeout time.Duration
	// FetchMaxWait bounds one fetch wait (below the consumer's
	// MaxRequestExpires).
	FetchMaxWait time.Duration
	// NakDelay is the redelivery delay after a database or commit error.
	// A delivery whose step is owned by another live attempt is delayed by
	// LeaseDuration instead (by then that lease was renewed or lost).
	NakDelay time.Duration
	// DrainDeadline bounds how long in-flight attempts may continue after
	// shutdown begins before they are canceled.
	DrainDeadline time.Duration
	// Retry computes the delay before a transient failure is retried.
	Retry jobs.RetryPolicy
	// Rand returns values in [0, 1) for retry jitter. Default math/rand/v2.
	Rand   func() float64
	Logger *slog.Logger
}

// Validate checks the options.
func (o Options) Validate() error {
	if err := jobs.ValidateOwner(o.Owner); err != nil {
		return fmt.Errorf("worker: owner: %w", err)
	}
	if o.Concurrency < 1 {
		return errors.New("worker: concurrency must be positive")
	}
	if err := jobs.ValidateLeaseDuration(o.LeaseDuration); err != nil {
		return fmt.Errorf("worker: %w", err)
	}
	if o.RenewInterval <= 0 || 2*o.RenewInterval > o.LeaseDuration {
		return errors.New("worker: renew interval must be positive and at most half the lease duration")
	}
	if o.StoreTimeout <= 0 || o.StoreTimeout > o.LeaseDuration-o.RenewInterval {
		return errors.New("worker: store timeout must be positive and at most lease duration - renew interval")
	}
	if o.HandlerTimeout <= 0 || o.FetchMaxWait <= 0 || o.NakDelay <= 0 || o.DrainDeadline <= 0 {
		return errors.New("worker: handler timeout, fetch max wait, nak delay and drain deadline are required")
	}
	if o.Retry.Base <= 0 || o.Retry.Max < o.Retry.Base || o.Retry.Max > jobs.MaxRetryDelay {
		return fmt.Errorf("worker: retry backoff must satisfy 0 < base <= max <= %s", jobs.MaxRetryDelay)
	}
	return nil
}

// Stats are cumulative counters (safe for concurrent reads).
type Stats struct {
	Fetched    int64
	Acked      int64
	Naked      int64
	Terminated int64
	// Claimed attempts and their recorded results.
	Claimed    int64
	Succeeded  int64
	Failed     int64 // Fail recorded (retry_wait, failed or canceled)
	Superseded int64
	// LeaseLost counts attempts abandoned because ownership was lost.
	LeaseLost int64
	// CommitErrors counts commits/failure records that could not be made
	// durable (delivery not acknowledged).
	CommitErrors int64
	InFlight     int64
}

// Runtime runs attempts for one handler.
type Runtime struct {
	src     Source
	steps   StepStore
	jobs    JobReader
	handler Handler
	opts    Options
	log     *slog.Logger

	// now is the monotonic clock of the renewal loop (replaced in tests).
	now func() time.Time

	fetched, acked, naked, termed, claimed, succeeded, failed, superseded, leaseLost, commitErrs, inFlight atomic.Int64
	// slotProgress holds, per slot loop, the time (Unix nanoseconds) the
	// loop last passed the top of its cycle (liveness).
	slotProgress []atomic.Int64
}

// OldestSlotProgress returns the oldest time any slot loop last started a
// fetch cycle (initially the construction time). A slot cycle takes at most
// fetch_max_wait, plus one attempt (handler_timeout and the bounded store
// calls) or one fetch error backoff (at most 30s); a value older than that
// means a slot is wedged. Dependency outages do not stop the cycles.
func (r *Runtime) OldestSlotProgress() time.Time {
	oldest := int64(0)
	for i := range r.slotProgress {
		if v := r.slotProgress[i].Load(); oldest == 0 || v < oldest {
			oldest = v
		}
	}
	return time.Unix(0, oldest)
}

// New returns a Runtime.
func New(src Source, steps StepStore, jobReader JobReader, h Handler, opts Options) (*Runtime, error) {
	if src == nil || steps == nil || jobReader == nil || h == nil {
		return nil, errors.New("worker: source, step store, job reader and handler are required")
	}
	if !jobs.ValidStepName(h.Step()) {
		return nil, fmt.Errorf("worker: handler step %q is not a valid step name", h.Step())
	}
	if opts.Concurrency == 0 {
		opts.Concurrency = 1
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
	r := &Runtime{src: src, steps: steps, jobs: jobReader, handler: h, opts: opts, now: time.Now,
		log: log.With("worker_owner", opts.Owner, "step", h.Step()), slotProgress: make([]atomic.Int64, opts.Concurrency)}
	for i := range r.slotProgress {
		r.slotProgress[i].Store(time.Now().UnixNano())
	}
	return r, nil
}

// Stats returns the current counters.
func (r *Runtime) Stats() Stats {
	return Stats{
		Fetched: r.fetched.Load(), Acked: r.acked.Load(), Naked: r.naked.Load(), Terminated: r.termed.Load(),
		Claimed: r.claimed.Load(), Succeeded: r.succeeded.Load(), Failed: r.failed.Load(),
		Superseded: r.superseded.Load(), LeaseLost: r.leaseLost.Load(), CommitErrors: r.commitErrs.Load(),
		InFlight: r.inFlight.Load(),
	}
}

// errShutdown is the cancellation cause of in-flight attempts when the
// drain deadline expires.
var errShutdown = errors.New("worker shutting down: drain deadline exceeded")

// Cancellation causes set by the renewal loop.
var (
	errLeaseLost       = errors.New("attempt lost its lease or ownership")
	errCancelRequested = errors.New("job cancellation requested")
)

// Fetch error backoff bounds.
const (
	minFetchBackoff = 500 * time.Millisecond
	maxFetchBackoff = 30 * time.Second
)

// Run fetches and processes deliveries until ctx is canceled, then drains:
// no new fetches; in-flight attempts get DrainDeadline to finish, after
// which they are canceled (and recorded as worker_shutdown failures). Run
// returns nil after the drain; fetch errors are logged and retried with
// capped backoff.
func (r *Runtime) Run(ctx context.Context) error {
	r.log.Info("worker runtime started", "concurrency", r.opts.Concurrency, "lease_duration", r.opts.LeaseDuration,
		"renew_interval", r.opts.RenewInterval, "handler_timeout", r.opts.HandlerTimeout)
	// Attempts run under hardCtx, which survives shutdown until the drain
	// deadline.
	hardCtx, hardStop := context.WithCancelCause(context.WithoutCancel(ctx))
	defer hardStop(nil)

	// One fetch loop per slot: each asks for exactly one message, so a
	// message is processed the moment it arrives (never held back while a
	// batch fills), outstanding pull requests never exceed free capacity,
	// and a slot is refilled as soon as its attempt ends, independently of
	// fetches pending in other slots.
	var wg sync.WaitGroup
	for i := range r.opts.Concurrency {
		wg.Go(func() { r.slotLoop(ctx, hardCtx, &r.slotProgress[i]) })
	}

	// Drain begins only when shutdown is requested: the drain deadline
	// is measured from the stop signal, never from startup.
	<-ctx.Done()
	r.log.Info("worker draining", "in_flight", r.inFlight.Load(), "drain_deadline", r.opts.DrainDeadline)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	// Slot loops stop fetching at once and return when their in-flight
	// attempt (if any) has finished.
	t := time.NewTimer(r.opts.DrainDeadline)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		r.log.Warn("drain deadline exceeded; canceling in-flight attempts", "in_flight", r.inFlight.Load())
		hardStop(errShutdown)
		<-done
	}
	r.log.Info("worker runtime stopped", "stats", fmt.Sprintf("%+v", r.Stats()))
	return nil
}

// slotLoop fetches one message at a time and processes it, until ctx is
// canceled. Attempts run under hardCtx (canceled at the drain deadline).
func (r *Runtime) slotLoop(ctx, hardCtx context.Context, progress *atomic.Int64) {
	backoff := time.Duration(0)
	for ctx.Err() == nil {
		progress.Store(time.Now().UnixNano())
		fctx, cancel := context.WithTimeout(ctx, r.opts.FetchMaxWait)
		ds, err := r.src.Fetch(fctx, 1)
		cancel()
		r.fetched.Add(int64(len(ds)))
		for i, d := range ds {
			if i > 0 || ctx.Err() != nil {
				// Over-delivery (never expected) or shutdown began:
				// do not start new work; make it redeliverable now.
				r.settle(ctx, d, Outcome{Action: ActionNak, Reason: "not started: worker stopping"}, r.log)
				continue
			}
			r.inFlight.Add(1)
			r.ProcessDelivery(hardCtx, d)
			r.inFlight.Add(-1)
		}
		if err != nil && ctx.Err() == nil {
			backoff = min(max(2*backoff, minFetchBackoff), maxFetchBackoff)
			r.log.Error("fetch failed", "error", err, "retry_in", backoff)
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
			case <-t.C:
			}
			t.Stop()
		} else if err == nil {
			backoff = 0
		}
	}
}

// ProcessDelivery runs the full protocol for one delivery and settles it
// (ack, nak or term). Canceling ctx cancels a running attempt, which is
// then recorded as a worker_shutdown failure. It is safe for concurrent use
// and is what Run calls for every delivery (tests call it directly).
func (r *Runtime) ProcessDelivery(ctx context.Context, d messaging.Delivery) Outcome {
	out, log := r.process(ctx, d)
	return r.settle(ctx, d, out, log)
}

func (r *Runtime) process(ctx context.Context, d messaging.Delivery) (Outcome, *slog.Logger) {
	log := r.log.With("subject", d.Subject(), "delivery", d.NumDelivered())
	// Restart the broker's ack timer on receipt, before any database work,
	// so the time spent fetching and claiming never eats into AckWait.
	ictx, icancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.StoreTimeout)
	if err := d.InProgress(ictx); err != nil {
		log.Warn("broker progress acknowledgement failed", "error", err)
	}
	icancel()
	env, err := messaging.DecodeDispatch(d.Subject(), d.Data())
	if err != nil {
		return term("malformed dispatch: " + err.Error()), log
	}
	log = log.With("message_id", env.MessageID, "job_id", env.JobID, "step_id", env.StepID,
		"dispatch_generation", env.DispatchGeneration, "trace_id", env.TraceID)
	if env.Step != r.handler.Step() {
		return term(fmt.Sprintf("dispatch for step %q is not handled by this worker", env.Step)), log
	}

	sctx, cancel := context.WithTimeout(ctx, r.opts.StoreTimeout)
	defer cancel()
	step, err := r.steps.Get(sctx, env.StepID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			return term("dispatch references an unknown step"), log
		}
		return r.nak(r.opts.NakDelay, "load step: "+err.Error()), log
	}
	job, err := r.jobs.Get(sctx, step.JobID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			return term("dispatch references an unknown job"), log
		}
		return r.nak(r.opts.NakDelay, "load job: "+err.Error()), log
	}
	if reason := mismatch(env, step, job); reason != "" {
		return term("dispatch does not match durable state: " + reason), log
	}

	lease, err := r.steps.Claim(sctx, jobs.ClaimRequest{StepID: env.StepID, DispatchGeneration: env.DispatchGeneration,
		Owner: r.opts.Owner, Lease: r.opts.LeaseDuration})
	switch {
	case err == nil:
	case errors.Is(err, jobs.ErrStaleDispatch):
		return ack("obsolete dispatch: " + err.Error()), log
	case errors.Is(err, jobs.ErrInputInvalidated):
		r.superseded.Add(1)
		return Outcome{Action: ActionAck, Reason: "input invalidated; step superseded at claim", State: jobs.StateSuperseded}, log
	case errors.Is(err, jobs.ErrCanceled):
		return ack("step canceled: " + err.Error()), log
	case errors.Is(err, jobs.ErrInvalidTransition):
		return ack("step not claimable for this dispatch: " + err.Error()), log
	case errors.Is(err, jobs.ErrConflict):
		return r.nak(r.opts.LeaseDuration, "step owned by another live attempt"), log
	case errors.Is(err, jobs.ErrNotFound):
		return term("claim: " + err.Error()), log
	default:
		return r.nak(r.opts.NakDelay, "claim: "+err.Error()), log
	}
	cancel()
	r.claimed.Add(1)
	log = log.With("attempt", lease.Attempt, "fencing_token", lease.FencingToken)
	log.Info("attempt started")
	return r.runAttempt(ctx, d, Task{Dispatch: env, Job: job, Step: step, Lease: lease, Logger: log}), log
}

// mismatch checks the envelope against the durable step and job; the
// message is a notification only, durable state is authoritative.
func mismatch(env messaging.Dispatch, st jobs.Step, job jobs.Job) string {
	switch {
	case st.JobID != env.JobID:
		return "job_id"
	case st.Name != env.Step:
		return "step"
	case st.ProfileID != env.ProfileID:
		return "profile_id"
	case job.AssetID != env.AssetID:
		return "asset_id"
	case job.AssetRevision != env.AssetRevision:
		return "asset_revision"
	}
	return ""
}

// leaseBox holds the latest renewed lease of an attempt.
type leaseBox struct {
	mu sync.Mutex
	l  jobs.Lease
}

func (b *leaseBox) get() jobs.Lease {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.l
}

func (b *leaseBox) set(l jobs.Lease) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.l = l
}

func (r *Runtime) runAttempt(ctx context.Context, d messaging.Delivery, t Task) Outcome {
	log := t.Logger
	attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
	defer cancelAttempt(nil)
	box := &leaseBox{l: t.Lease}
	stopRenew := make(chan struct{})
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		r.renewLoop(attemptCtx, stopRenew, d, box, cancelAttempt, log)
	}()

	hctx, cancelHandler := context.WithTimeout(attemptCtx, r.opts.HandlerTimeout)
	hctx = r.phaseContext(hctx, t)
	jobs.ReportPhase(hctx, jobs.PhaseHandlerRunning)
	commit, herr := r.callHandler(hctx, t)
	timedOut := errors.Is(hctx.Err(), context.DeadlineExceeded) && attemptCtx.Err() == nil
	cancelHandler()
	close(stopRenew)
	<-renewDone
	cause := context.Cause(attemptCtx)
	lease := box.get()

	if errors.Is(cause, errLeaseLost) {
		r.leaseLost.Add(1)
		log.Warn("attempt abandoned: lease or ownership lost; nothing committed")
		return r.nak(r.opts.NakDelay, "attempt lost its lease; result not committed")
	}

	// Commits run detached from shutdown, bounded by the store timeout.
	if herr == nil && commit != nil {
		jobs.ReportPhase(r.phaseContext(context.WithoutCancel(ctx), t), jobs.PhaseResultCommit)
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.StoreTimeout)
	defer cancel()
	if herr == nil {
		if commit == nil {
			return r.recordFailure(cctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeHandlerError,
				Message: "handler returned no result"}, log)
		}
		return r.settleCommit(cctx, lease, callCommit(cctx, commit, lease), log)
	}

	var hf *Failure
	var capacity *jobs.CapacityWait
	switch {
	case errors.Is(cause, errCancelRequested):
		log.Info("attempt stopped: job cancellation requested")
		return r.recordFailure(cctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeCancelRequested,
			Message: "job cancellation requested"}, log)
	case cause != nil:
		log.Warn("attempt canceled by shutdown", "error", herr)
		return r.recordFailure(cctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeWorkerShutdown,
			Message: "worker shut down before the attempt finished"}, log)
	case timedOut:
		log.Warn("handler timed out", "timeout", r.opts.HandlerTimeout)
		return r.recordFailure(cctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeHandlerTimeout,
			Message: "handler exceeded its time limit"}, log)
	case errors.Is(herr, jobs.ErrInputInvalidated):
		return r.supersede(cctx, lease, log)
	case errors.As(herr, &capacity):
		return r.deferCapacity(cctx, lease, capacity, log)
	case errors.As(herr, &hf):
		log.Warn("handler failed", "error_code", hf.Code, "error_category", hf.Category, "error", herr)
		return r.recordFailureAfter(cctx, lease, hf.Failure, hf.RetryAfter, log)
	default:
		log.Warn("handler failed", "error", herr)
		return r.recordFailure(cctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeHandlerError,
			Message: "handler failed"}, log)
	}
}

// callHandler converts a handler panic into a transient failure.
func (r *Runtime) callHandler(ctx context.Context, t Task) (c Commit, err error) {
	defer func() {
		if p := recover(); p != nil {
			c, err = nil, Transient(CodeHandlerPanic, "handler panicked", fmt.Errorf("panic: %v", p))
		}
	}()
	return r.handler.Handle(ctx, t)
}

// errCommitPanic marks a commit that panicked: treated as a failed commit
// (nothing acknowledged; durable state decides on redelivery or reclaim).
var errCommitPanic = errors.New("commit panicked")

// callCommit converts a commit panic into an error.
func callCommit(ctx context.Context, c Commit, lease jobs.Lease) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: %v", errCommitPanic, p)
		}
	}()
	return c(ctx, lease)
}

// renewLoop renews the lease and extends the broker ack timer every
// RenewInterval until stop is closed or ctx is done. It cancels the attempt
// with errLeaseLost when ownership is lost (or cannot be confirmed for
// LeaseDuration - RenewInterval) and with errCancelRequested when the job was
// canceled.
func (r *Runtime) renewLoop(ctx context.Context, stop <-chan struct{}, d messaging.Delivery, box *leaseBox, cancel context.CancelCauseFunc, log *slog.Logger) {
	ticker := time.NewTicker(r.opts.RenewInterval)
	defer ticker.Stop()
	lastOK := r.now() // monotonic: no dependence on clock agreement
	// Give up one renew interval before the database lease would expire:
	// a renewal that only succeeds later could not be relied on anyway.
	giveUp := r.opts.LeaseDuration - r.opts.RenewInterval
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		rctx, c := context.WithTimeout(ctx, r.opts.RenewInterval)
		if err := d.InProgress(rctx); err != nil && ctx.Err() == nil {
			log.Warn("broker progress acknowledgement failed", "error", err)
		}
		l, state, err := r.steps.Renew(rctx, box.get(), r.opts.LeaseDuration)
		c()
		switch {
		case err == nil:
			box.set(l)
			lastOK = r.now()
			if state == jobs.StateCancelRequested {
				cancel(errCancelRequested)
				return
			}
		case errors.Is(err, jobs.ErrFenced), errors.Is(err, jobs.ErrLeaseLost),
			errors.Is(err, jobs.ErrStaleDispatch), errors.Is(err, jobs.ErrNotFound):
			log.Warn("lease renewal refused", "error", err)
			cancel(errLeaseLost)
			return
		default:
			if ctx.Err() != nil {
				return
			}
			since := r.now().Sub(lastOK)
			log.Warn("lease renewal failed", "error", err, "since_last_renewal", since)
			if since >= giveUp {
				cancel(errLeaseLost)
				return
			}
		}
	}
}

// settleCommit maps the result of a handler commit.
func (r *Runtime) settleCommit(ctx context.Context, lease jobs.Lease, err error, log *slog.Logger) Outcome {
	switch {
	case err == nil:
		r.succeeded.Add(1)
		log.Info("attempt succeeded")
		return Outcome{Action: ActionAck, Reason: "result committed", State: jobs.StateSucceeded}
	case errors.Is(err, jobs.ErrCanceled):
		r.failed.Add(1)
		log.Info("result rejected: job canceled (cancellation committed)")
		return Outcome{Action: ActionAck, Reason: "canceled at commit", State: jobs.StateCanceled}
	case errors.Is(err, jobs.ErrInputInvalidated):
		return r.supersede(ctx, lease, log)
	case errors.Is(err, jobs.ErrInvalidVector):
		log.Error("result rejected as invalid", "error", err)
		return r.recordFailure(ctx, lease, jobs.Failure{Category: jobs.CategoryPermanent, Code: CodeInvalidResult,
			Message: "result failed validation at commit", Class: jobs.ClassInvalidInput}, log)
	case errors.Is(err, jobs.ErrInvalidArgument):
		log.Error("commit rejected", "error", err)
		return r.recordFailure(ctx, lease, jobs.Failure{Category: jobs.CategoryPermanent, Code: CodeCommitRejected,
			Message: "result commit rejected by the store", Class: jobs.ClassInvalidInput}, log)
	}
	return r.notDurable("commit", err, log)
}

// recordFailure records a failed attempt (Fail) and maps the outcome.
func (r *Runtime) recordFailure(ctx context.Context, lease jobs.Lease, f jobs.Failure, log *slog.Logger) Outcome {
	return r.recordFailureAfter(ctx, lease, f, 0, log)
}

// recordFailureAfter is recordFailure with a handler-requested minimum
// retry delay (Failure.RetryAfter).
func (r *Runtime) recordFailureAfter(ctx context.Context, lease jobs.Lease, f jobs.Failure, after time.Duration, log *slog.Logger) Outcome {
	var delay time.Duration
	if f.Category == jobs.CategoryTransient {
		used := lease.RetryUsed
		if used == 0 { // compatibility with non-native/mock StepStore implementations
			used = lease.Attempt
		}
		delay = retryDelay(r.opts.Retry.Delay(used, r.opts.Rand), after)
	}
	state, err := r.steps.Fail(ctx, lease, f, delay)
	if err != nil {
		return r.notDurable("record failure", err, log)
	}
	r.failed.Add(1)
	log.Info("attempt failure recorded", "error_code", f.Code, "error_category", f.Category, "state", state, "retry_delay", delay)
	return Outcome{Action: ActionAck, Reason: "failure recorded: " + f.Code, State: state}
}

// retryDelay combines the backoff with a handler's minimum delay: the
// larger of the two, the minimum capped at jobs.MaxRetryDelay (the bound
// the step store accepts). The retry is a database due time (retry_wait;
// the delivery is acknowledged), so no broker AckWait or NakDelay limits
// it: the coordinator queues and dispatches the step once it is due.
func retryDelay(backoff, after time.Duration) time.Duration {
	return max(backoff, min(max(after, 0), jobs.MaxRetryDelay))
}

// supersede records invalidated input (Supersede) and maps the outcome.
func (r *Runtime) supersede(ctx context.Context, lease jobs.Lease, log *slog.Logger) Outcome {
	state, err := r.steps.Supersede(ctx, lease, "")
	if errors.Is(err, jobs.ErrInvalidTransition) {
		// The input is in fact still active: record a truthful failure.
		log.Warn("supersede refused: input still active", "error", err)
		return r.recordFailure(ctx, lease, jobs.Failure{Category: jobs.CategoryTransient, Code: CodeSupersedeDenied,
			Message: "input reported invalidated but is still active"}, log)
	}
	if err != nil {
		return r.notDurable("supersede", err, log)
	}
	if state == jobs.StateSuperseded {
		r.superseded.Add(1)
	} else {
		r.failed.Add(1)
	}
	log.Info("attempt superseded", "state", state)
	return Outcome{Action: ActionAck, Reason: "input invalidated", State: state}
}

// notDurable handles a failed commit: nothing is acknowledged, so the
// delivery is redelivered (or the lease reclaimed) and durable state decides.
func (r *Runtime) notDurable(op string, err error, log *slog.Logger) Outcome {
	r.commitErrs.Add(1)
	if errors.Is(err, jobs.ErrFenced) || errors.Is(err, jobs.ErrLeaseLost) || errors.Is(err, jobs.ErrStaleDispatch) {
		r.leaseLost.Add(1)
		log.Warn(op+" fenced: attempt no longer owns the step; nothing committed", "error", err)
		return r.nak(r.opts.NakDelay, op+" fenced")
	}
	log.Error(op+" failed; delivery not acknowledged", "error", err)
	return r.nak(r.opts.NakDelay, op+" failed: "+err.Error())
}

func ack(reason string) Outcome  { return Outcome{Action: ActionAck, Reason: reason} }
func term(reason string) Outcome { return Outcome{Action: ActionTerm, Reason: reason} }

func (r *Runtime) nak(delay time.Duration, reason string) Outcome {
	return Outcome{Action: ActionNak, Reason: reason, Delay: delay}
}

// settle performs the broker acknowledgement of out (bounded by the store
// timeout, detached from shutdown) and logs it.
func (r *Runtime) settle(ctx context.Context, d messaging.Delivery, out Outcome, log *slog.Logger) Outcome {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.StoreTimeout)
	defer cancel()
	switch out.Action {
	case ActionAck:
		r.acked.Add(1)
		out.SettleErr = d.Ack(sctx)
		log.Debug("delivery acknowledged", "reason", out.Reason, "state", out.State)
	case ActionNak:
		r.naked.Add(1)
		out.SettleErr = d.Nak(sctx, out.Delay)
		log.Info("delivery negatively acknowledged", "reason", out.Reason, "delay", out.Delay)
	case ActionTerm:
		r.termed.Add(1)
		out.SettleErr = d.Term(sctx, out.Reason)
		log.Warn("delivery terminated (not redelivered)", "reason", out.Reason)
	}
	if out.SettleErr != nil {
		// Durable state is authoritative: a redelivery observes the
		// committed outcome and is settled again.
		log.Warn("broker acknowledgement failed", "action", out.Action, "error", out.SettleErr)
	}
	return out
}
