// Package outbox is the outbox publisher feature module: it moves committed
// outbox rows from PostgreSQL to the broker.
//
// Semantics (at least once, never exactly once):
//   - Rows are claimed in bounded batches with a database-time claim; expired
//     claims are claimable again, so a crashed publisher's rows are retried.
//   - Each row is validated (strict envelope decode) before publishing; a
//     malformed (poison) row is marked dead at once and never published.
//   - A row is published with its stable outbox message ID as the broker
//     message ID and marked published only after the broker's PubAck.
//   - Publish errors are classified (see Publisher): a transient error
//     counts an attempt and reschedules the row with capped exponential
//     backoff with jitter, and after the attempt limit the row is marked
//     dead and reported; the rest of the batch is released (not counted) so
//     a broker outage costs one attempt per iteration, not one per row. A
//     row-specific permanent rejection (messaging.ErrMessageRejected, e.g.
//     message too large) marks only that row dead. A broker configuration
//     or topology error (messaging.ErrBrokerUnusable) burns no attempt:
//     the row and the rest of the batch are released and Run returns the
//     error so the process exits non-zero and is restarted.
//   - After any store error the loop waits a poll interval before the next
//     batch, so a failing database never causes a hot loop.
//   - A crash (or a failed database mark) after PubAck republishes the same
//     message ID later; the broker drops it inside its duplicate window, and
//     consumers must tolerate duplicates beyond it.
//   - On shutdown the row in flight is finished (bounded by the publish and
//     store timeouts), unattempted rows are released, and Run returns. The
//     claim itself runs detached from shutdown (bounded by the store
//     timeout), so a claim committed while shutdown begins is released
//     rather than left to expire.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Store is the durable outbox the relay needs (implemented by
// postgres.OutboxStore).
type Store interface {
	Claim(ctx context.Context, owner string, limit int, ttl time.Duration) ([]messaging.OutboxRecord, error)
	MarkPublished(ctx context.Context, owner string, id int64) error
	RecordFailure(ctx context.Context, owner string, id int64, delay time.Duration, maxAttempts int, reason string) (messaging.FailureOutcome, error)
	MarkDead(ctx context.Context, owner string, id int64, reason string) error
	Release(ctx context.Context, owner string, ids []int64) (int, error)
}

// Publisher publishes one message and returns after the broker's PubAck
// (implemented by natsjs.Publisher). Errors wrap messaging.ErrBrokerUnusable
// or messaging.ErrMessageRejected when they are permanent; any other error
// is treated as transient.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, payload []byte) (messaging.PublishAck, error)
}

// Backoff is a capped exponential backoff with equal jitter: the delay after
// failed attempt n is uniformly distributed in [d/2, d] with
// d = min(Max, Base * 2^(n-1)). The lower bound keeps a failing row from
// being retried immediately.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// Delay returns the delay after failed attempt (1-based). rnd must return a
// value in [0, 1); values outside are treated as 0.
func (b Backoff) Delay(attempt int, rnd func() float64) time.Duration {
	if b.Base <= 0 || b.Max <= 0 {
		return 0
	}
	if attempt < 1 {
		attempt = 1
	}
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	d = min(d, b.Max)
	r := 0.0
	if rnd != nil {
		r = rnd()
	}
	if r < 0 || r >= 1 {
		r = 0
	}
	half := d / 2
	return half + time.Duration(float64(d-half)*r)
}

// DefaultStoreTimeout is the default Options.StoreTimeout.
const DefaultStoreTimeout = 10 * time.Second

// Options configures a Relay. All durations and sizes are required.
type Options struct {
	// Owner identifies this publisher instance in claims (unique per
	// process).
	Owner          string
	BatchSize      int
	PollInterval   time.Duration
	ClaimTTL       time.Duration
	PublishTimeout time.Duration
	MaxAttempts    int
	Backoff        Backoff
	// StoreTimeout bounds each store call (claim and per-row calls),
	// including during shutdown. Default DefaultStoreTimeout.
	StoreTimeout time.Duration
	// Rand returns values in [0, 1) for jitter. Default math/rand/v2.
	Rand   func() float64
	Logger *slog.Logger
}

// Stats are cumulative counters of a Relay (safe for concurrent reads).
type Stats struct {
	Published  int64 // PubAck received and row marked published
	Duplicates int64 // of which the broker reported a duplicate
	Failed     int64 // failed publish attempts rescheduled
	Dead       int64 // rows marked dead (attempts exhausted or poison)
	MarkFailed int64 // PubAck received but the database mark failed
	Released   int64 // claimed rows released without an attempt
}

// Relay publishes committed outbox rows.
type Relay struct {
	store Store
	pub   Publisher
	opts  Options
	log   *slog.Logger

	published, duplicates, failed, dead, markFailed, released atomic.Int64
	// progress is the time (Unix nanoseconds) the run loop last completed
	// an iteration, successful or not (liveness).
	progress atomic.Int64
}

// LastProgress returns when the run loop last completed an iteration,
// failed ones included (initially the construction time). A stale value
// means the loop is wedged, not that a dependency is unavailable.
func (r *Relay) LastProgress() time.Time { return time.Unix(0, r.progress.Load()) }

// New returns a Relay.
func New(store Store, pub Publisher, opts Options) (*Relay, error) {
	if store == nil || pub == nil {
		return nil, errors.New("outbox: store and publisher are required")
	}
	if opts.Owner == "" || opts.BatchSize < 1 || opts.PollInterval <= 0 || opts.ClaimTTL <= 0 ||
		opts.PublishTimeout <= 0 || opts.MaxAttempts < 1 || opts.Backoff.Base <= 0 || opts.Backoff.Max < opts.Backoff.Base {
		return nil, errors.New("outbox: owner, batch size, poll interval, claim ttl, publish timeout, max attempts and backoff are required")
	}
	if opts.StoreTimeout <= 0 {
		opts.StoreTimeout = DefaultStoreTimeout
	}
	if opts.Rand == nil {
		opts.Rand = rand.Float64
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	r := &Relay{store: store, pub: pub, opts: opts, log: log.With("outbox_owner", opts.Owner)}
	r.progress.Store(time.Now().UnixNano())
	return r, nil
}

// Stats returns the current counters.
func (r *Relay) Stats() Stats {
	return Stats{
		Published: r.published.Load(), Duplicates: r.duplicates.Load(), Failed: r.failed.Load(),
		Dead: r.dead.Load(), MarkFailed: r.markFailed.Load(), Released: r.released.Load(),
	}
}

// Run publishes until ctx is canceled, then drains and returns nil. Store
// and transient broker errors are logged and retried after the poll
// interval. It returns an error wrapping messaging.ErrBrokerUnusable when
// the broker cannot accept messages at all, so the role exits non-zero.
func (r *Relay) Run(ctx context.Context) error {
	r.log.Info("outbox relay started", "batch_size", r.opts.BatchSize, "poll_interval", r.opts.PollInterval,
		"claim_ttl", r.opts.ClaimTTL, "max_attempts", r.opts.MaxAttempts)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			r.logStopped()
			return nil
		case <-timer.C:
		}
		res, err := r.RunOnce(ctx)
		r.progress.Store(time.Now().UnixNano())
		if errors.Is(err, messaging.ErrBrokerUnusable) {
			r.logStopped()
			return err
		}
		if err != nil && ctx.Err() == nil {
			r.log.Error("outbox iteration failed", "error", err)
		}
		timer.Reset(r.nextWait(res, err))
	}
}

// nextWait returns the wait before the next iteration: none only when a
// full batch was processed without any failure (a backlog), otherwise the
// poll interval.
func (r *Relay) nextWait(res Result, err error) time.Duration {
	if err == nil && res.Claimed == r.opts.BatchSize && !res.Interrupted && !res.StoreFailed {
		return 0
	}
	return r.opts.PollInterval
}

func (r *Relay) logStopped() {
	s := r.Stats()
	r.log.Info("outbox relay stopped", "published", s.Published, "duplicates", s.Duplicates,
		"failed", s.Failed, "dead", s.Dead, "mark_failed", s.MarkFailed, "released", s.Released)
}

// Result summarizes one RunOnce iteration.
type Result struct {
	Claimed int
	// Interrupted reports that the batch stopped early (publish failure
	// or shutdown) and the remaining rows were released.
	Interrupted bool
	// StoreFailed reports that a store call for a claimed row failed.
	StoreFailed bool
}

// outcome of processing one row.
type outcome int

const (
	done           outcome = iota // published, or marked dead
	retryLater                    // transient publish failure recorded
	storeFailed                   // a store call failed; the claim expires
	brokerUnusable                // configuration/topology error; stop
)

// RunOnce claims one batch and processes it. Rows are processed in order;
// after a failed publish, a store failure or once ctx is canceled, the
// remaining rows are released without counting an attempt. It returns an
// error wrapping messaging.ErrBrokerUnusable when the broker cannot accept
// messages.
func (r *Relay) RunOnce(ctx context.Context) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	// Detached from shutdown so a claim that commits while shutdown begins
	// is seen and released below instead of being left to expire.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.StoreTimeout)
	recs, err := r.store.Claim(cctx, r.opts.Owner, r.opts.BatchSize, r.opts.ClaimTTL)
	cancel()
	if err != nil {
		return Result{StoreFailed: true}, fmt.Errorf("outbox: claim: %w", err)
	}
	res := Result{Claimed: len(recs)}
	for i, rec := range recs {
		if ctx.Err() != nil || res.Interrupted {
			res.Interrupted = true
			r.release(ctx, recs[i:])
			return res, nil
		}
		switch r.process(ctx, rec) {
		case retryLater:
			res.Interrupted = true
		case storeFailed:
			res.Interrupted, res.StoreFailed = true, true
		case brokerUnusable:
			res.Interrupted = true
			r.release(ctx, recs[i:])
			return res, fmt.Errorf("outbox: stopping, broker cannot accept messages: %w", messaging.ErrBrokerUnusable)
		}
	}
	return res, nil
}

// process handles one claimed row. It deliberately uses contexts detached
// from ctx so a row in flight at shutdown is finished, bounded by the
// publish and store timeouts.
func (r *Relay) process(ctx context.Context, rec messaging.OutboxRecord) outcome {
	log := r.log.With("outbox_id", rec.ID, "message_id", rec.MessageID, "subject", rec.Subject,
		"job_id", rec.JobID, "step_id", rec.StepID)
	work := context.WithoutCancel(ctx)

	if err := messaging.ValidateOutboxRecord(rec); err != nil {
		return r.markDead(work, log, rec, "malformed outbox message: "+err.Error(), "outbox row dead: malformed message is never published", err)
	}

	pctx, cancel := context.WithTimeout(work, r.opts.PublishTimeout)
	ack, perr := r.pub.Publish(pctx, rec.Subject, rec.MessageID, rec.Payload)
	cancel()

	switch {
	case errors.Is(perr, messaging.ErrBrokerUnusable):
		// Not the row's fault: no attempt is counted. The caller releases
		// the row and stops the relay.
		log.Error("outbox broker unusable; stopping without counting an attempt", "error", perr)
		return brokerUnusable
	case errors.Is(perr, messaging.ErrMessageRejected):
		return r.markDead(work, log, rec, "rejected by broker: "+perr.Error(), "outbox row dead: message permanently rejected by the broker", perr)
	}

	sctx, cancel := context.WithTimeout(work, r.opts.StoreTimeout)
	defer cancel()
	if perr != nil {
		attempt := rec.Attempts + 1
		delay := r.opts.Backoff.Delay(attempt, r.opts.Rand)
		out, err := r.store.RecordFailure(sctx, r.opts.Owner, rec.ID, delay, r.opts.MaxAttempts, perr.Error())
		switch {
		case err != nil:
			log.Error("outbox publish failed and could not be recorded; the claim expires and the row is retried",
				"publish_error", perr, "error", err)
			return storeFailed
		case out.Dead:
			r.dead.Add(1)
			log.Error("outbox row dead: publish attempts exhausted", "attempts", out.Attempts, "error", perr)
		default:
			r.failed.Add(1)
			log.Warn("outbox publish failed; retry scheduled", "attempts", out.Attempts,
				"next_attempt_at", out.NextAttemptAt, "error", perr)
		}
		return retryLater
	}

	if err := r.store.MarkPublished(sctx, r.opts.Owner, rec.ID); err != nil {
		r.markFailed.Add(1)
		log.Error("outbox message acknowledged by the broker but not marked published; it will be republished with the same message id",
			"stream", ack.Stream, "seq", ack.Sequence, "error", err)
		return storeFailed
	}
	r.published.Add(1)
	if ack.Duplicate {
		r.duplicates.Add(1)
	}
	log.Debug("outbox message published", "stream", ack.Stream, "seq", ack.Sequence, "duplicate", ack.Duplicate)
	return done
}

func (r *Relay) markDead(work context.Context, log *slog.Logger, rec messaging.OutboxRecord, reason, msg string, cause error) outcome {
	sctx, cancel := context.WithTimeout(work, r.opts.StoreTimeout)
	defer cancel()
	if err := r.store.MarkDead(sctx, r.opts.Owner, rec.ID, reason); err != nil {
		log.Error("outbox row could not be marked dead; the claim expires and it is retried", "error", err, "reason", cause)
		return storeFailed
	}
	r.dead.Add(1)
	log.Error(msg, "reason", cause)
	return done
}

func (r *Relay) release(ctx context.Context, recs []messaging.OutboxRecord) {
	ids := make([]int64, len(recs))
	for i, rec := range recs {
		ids[i] = rec.ID
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.StoreTimeout)
	defer cancel()
	n, err := r.store.Release(sctx, r.opts.Owner, ids)
	if err != nil {
		r.log.Warn("outbox claims not released; they expire after the claim ttl", "rows", len(ids), "error", err)
		return
	}
	r.released.Add(int64(n))
}
