// Package heartbeat runs the heartbeat writer shared by every long-running
// role (api, coordinator, outbox, worker-embedding): a lifecycle task that
// records the role's readiness in PostgreSQL (service_heartbeats) once at
// startup and then every health.heartbeat_interval, so GET
// /v1/system/health can show every instance with its checks and
// staleness.
//
// The writer never probes a dependency itself: it takes the role's own
// readiness report, reusing the aggregator's cached result when it is
// younger than the interval (health.Aggregator.Cached), and adds one write
// per interval. Write failures (database down, schema not migrated yet)
// are logged once per transition, never on every beat, and never end or
// block the role: each write is bounded by a timeout and the next beat
// simply tries again.
//
// Graceful shutdown: when the task's context ends, the writer marks the
// row stopped (bounded by StopTimeout) and returns. The row is kept, so
// the overview shows the stopped instance until retention removes it; a
// process that dies without that write turns stale instead.
//
// Retention: exactly one role owns the cleanup of old rows. The
// composition root of the coordinator passes a Cleaner; its writer then
// deletes rows not refreshed within health.retention, in bounded batches,
// at most once per CleanupEvery.
package heartbeat

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
)

// Store records heartbeats (postgres.HeartbeatStore).
type Store interface {
	Upsert(ctx context.Context, b heartbeat.Beat) error
	MarkStopped(ctx context.Context, instanceID, role string) error
}

// Cleaner deletes rows older than retention, at most limit per call
// (postgres.HeartbeatStore).
type Cleaner interface {
	Cleanup(ctx context.Context, retention time.Duration, limit int) (int64, error)
}

// ReportSource returns the role's readiness report, reusing a cached one
// younger than maxAge (corehealth.Aggregator).
type ReportSource interface {
	Cached(ctx context.Context, maxAge time.Duration) corehealth.Report
}

// Defaults of Options.
const (
	DefaultStopTimeout   = 2 * time.Second
	DefaultCleanupEvery  = time.Minute
	DefaultCleanupBatch  = 1000
	maxWriteTimeout      = 5 * time.Second
	defaultReportTimeout = 5 * time.Second
)

// Options configures a Writer.
type Options struct {
	InstanceID string
	Role       string
	Label      string
	Version    string
	// Interval between beats (health.heartbeat_interval).
	Interval time.Duration
	// StaleAfter is recorded with every beat (health.stale_after).
	StaleAfter time.Duration
	// Ready is the role's readiness aggregator.
	Ready ReportSource
	Store Store
	// WriteTimeout bounds one write (default min(Interval, 5s)).
	WriteTimeout time.Duration
	// ReportTimeout bounds waiting for the readiness report in one beat
	// (default min(Interval, 5s)); a late report skips the beat.
	ReportTimeout time.Duration
	// StopTimeout bounds the stopped write at shutdown (default 2s).
	StopTimeout time.Duration

	// Cleaner, when set, makes this writer the retention owner.
	Cleaner Cleaner
	// Retention (health.retention) is required with Cleaner.
	Retention time.Duration
	// CleanupEvery (default 1m) and CleanupBatch (default 1000) bound
	// the cleanup.
	CleanupEvery time.Duration
	CleanupBatch int

	Logger *slog.Logger
	// NewTicker defaults to time.NewTicker (tests inject a fake); Now to
	// time.Now (cleanup pacing only).
	NewTicker func(time.Duration) Ticker
	Now       func() time.Time
}

// Ticker abstracts time.Ticker.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type realTicker struct{ t *time.Ticker }

func (r realTicker) C() <-chan time.Time { return r.t.C }
func (r realTicker) Stop()               { r.t.Stop() }

// Writer is the heartbeat lifecycle task of one process.
type Writer struct {
	opts Options
	log  *slog.Logger

	// Run's goroutine only.
	failing     bool
	pending     chan corehealth.Report
	cleanFail   bool
	lastCleanup time.Time
}

// New validates the options.
func New(opts Options) (*Writer, error) {
	var errs []error
	if !heartbeat.ValidInstanceID(opts.InstanceID) {
		errs = append(errs, errors.New("heartbeat: instance id must be a lowercase UUID"))
	}
	if !heartbeat.ValidRole(opts.Role) {
		errs = append(errs, errors.New("heartbeat: unknown role"))
	}
	if opts.Label != "" && !heartbeat.LabelPattern.MatchString(opts.Label) {
		errs = append(errs, errors.New("heartbeat: invalid label"))
	}
	if opts.Version != "" && !heartbeat.VersionPattern.MatchString(opts.Version) {
		opts.Version = "" // an unusual build version is dropped, not fatal
	}
	if opts.Interval <= 0 {
		errs = append(errs, errors.New("heartbeat: interval must be positive"))
	}
	if opts.StaleAfter < heartbeat.MinStaleAfter || opts.StaleAfter > heartbeat.MaxStaleAfter || opts.StaleAfter < 2*opts.Interval {
		errs = append(errs, errors.New("heartbeat: stale_after must be within bounds and at least twice the interval"))
	}
	if opts.Ready == nil || opts.Store == nil {
		errs = append(errs, errors.New("heartbeat: readiness source and store are required"))
	}
	if opts.Cleaner != nil && opts.Retention < 2*opts.StaleAfter {
		errs = append(errs, errors.New("heartbeat: retention must be at least twice stale_after"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = min(opts.Interval, maxWriteTimeout)
	}
	if opts.ReportTimeout <= 0 {
		opts.ReportTimeout = min(opts.Interval, defaultReportTimeout)
	}
	if opts.StopTimeout <= 0 {
		opts.StopTimeout = DefaultStopTimeout
	}
	if opts.CleanupEvery <= 0 {
		opts.CleanupEvery = DefaultCleanupEvery
	}
	if opts.CleanupBatch <= 0 {
		opts.CleanupBatch = DefaultCleanupBatch
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.NewTicker == nil {
		opts.NewTicker = func(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Writer{opts: opts, log: opts.Logger}, nil
}

// InstanceID returns the writer's instance ID.
func (w *Writer) InstanceID() string { return w.opts.InstanceID }

// Run writes a beat now and then every interval until ctx ends, then marks
// the instance stopped and returns nil. It never returns an error: a
// heartbeat failure must not stop the role.
func (w *Writer) Run(ctx context.Context) error {
	t := w.opts.NewTicker(w.opts.Interval)
	defer t.Stop()
	w.log.Info("heartbeat writer started", "instance_id", w.opts.InstanceID, "interval", w.opts.Interval,
		"stale_after", w.opts.StaleAfter, "retention_owner", w.opts.Cleaner != nil)
	for {
		w.beat(ctx)
		select {
		case <-ctx.Done():
			w.stop(ctx)
			return nil
		case <-t.C():
		}
	}
}

// beat records the current readiness report.
func (w *Writer) beat(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	rep, err := w.report(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.transition(err) // nothing written: the row ages towards stale
		}
		return
	}
	status, checks := heartbeat.FromReport(rep)
	b := heartbeat.Beat{InstanceID: w.opts.InstanceID, Role: w.opts.Role, Label: w.opts.Label, Version: w.opts.Version,
		Status: status, Checks: checks, StaleAfter: w.opts.StaleAfter}
	wctx, cancel := context.WithTimeout(ctx, w.opts.WriteTimeout)
	err = w.opts.Store.Upsert(wctx, b)
	cancel()
	if ctx.Err() != nil {
		return // shutting down: the stopped write follows
	}
	w.transition(err)
	if err == nil {
		w.cleanup(ctx)
	}
}

// errReportTimeout: the role's readiness report did not arrive within the
// beat's budget.
var errReportTimeout = errors.New("heartbeat: readiness report did not finish within the beat's report timeout")

// report returns the role's readiness report within ReportTimeout. The
// aggregator evaluates on a context detached from cancellation (bounded
// only by its per-check timeouts), so the report runs in one goroutine the
// beat waits for with its own budget. A report that is late is not
// abandoned: the next beat waits for the same pending result instead of
// starting another, so at most one evaluation is ever outstanding (and
// the aggregator's in-flight guard bounds its check goroutines).
func (w *Writer) report(ctx context.Context) (corehealth.Report, error) {
	if w.pending == nil {
		ch := make(chan corehealth.Report, 1)
		w.pending = ch
		rctx := context.WithoutCancel(ctx)
		go func() { ch <- w.opts.Ready.Cached(rctx, w.opts.Interval) }()
	}
	t := time.NewTimer(w.opts.ReportTimeout)
	defer t.Stop()
	select {
	case rep := <-w.pending:
		w.pending = nil
		return rep, nil
	case <-t.C:
		return corehealth.Report{}, errReportTimeout
	case <-ctx.Done():
		return corehealth.Report{}, ctx.Err()
	}
}

// transition logs a change between writing and failing, never a steady
// state.
func (w *Writer) transition(err error) {
	switch {
	case err != nil && !w.failing:
		w.failing = true
		w.log.Warn("heartbeat write failing", "instance_id", w.opts.InstanceID, "error", err)
	case err == nil && w.failing:
		w.failing = false
		w.log.Info("heartbeat write recovered", "instance_id", w.opts.InstanceID)
	}
}

// cleanup deletes old rows when this writer owns retention and the last
// cleanup is at least CleanupEvery ago.
func (w *Writer) cleanup(ctx context.Context) {
	if w.opts.Cleaner == nil {
		return
	}
	now := w.opts.Now()
	if !w.lastCleanup.IsZero() && now.Sub(w.lastCleanup) < w.opts.CleanupEvery {
		return
	}
	w.lastCleanup = now
	cctx, cancel := context.WithTimeout(ctx, w.opts.WriteTimeout)
	n, err := w.opts.Cleaner.Cleanup(cctx, w.opts.Retention, w.opts.CleanupBatch)
	cancel()
	switch {
	case err != nil && ctx.Err() == nil:
		if !w.cleanFail {
			w.cleanFail = true
			w.log.Warn("heartbeat retention cleanup failing", "error", err)
		}
	case err == nil:
		if w.cleanFail {
			w.cleanFail = false
			w.log.Info("heartbeat retention cleanup recovered")
		}
		if n > 0 {
			w.log.Info("heartbeat retention cleanup", "deleted", n, "retention", w.opts.Retention)
		}
	}
}

// stop marks the instance stopped, bounded by StopTimeout.
func (w *Writer) stop(ctx context.Context) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.opts.StopTimeout)
	defer cancel()
	if err := w.opts.Store.MarkStopped(sctx, w.opts.InstanceID, w.opts.Role); err != nil {
		w.log.Warn("heartbeat stopped mark failed; the instance will turn stale", "instance_id", w.opts.InstanceID, "error", err)
		return
	}
	w.log.Info("heartbeat writer stopped", "instance_id", w.opts.InstanceID)
}

// BuildVersion returns the main module version stamped into the binary
// (e.g. a VCS pseudo-version), or "" when unknown or not a plain version
// string ("(devel)").
func BuildVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok || !heartbeat.VersionPattern.MatchString(bi.Main.Version) {
		return ""
	}
	return bi.Main.Version
}

// RoleOptions maps a role's validated health section to writer options
// (without retention ownership, which only the coordinator adds). The
// stopped write gets at most half the shutdown budget, never more than
// DefaultStopTimeout.
func RoleOptions(h config.HealthConfig, role config.Role, instanceID string, shutdown time.Duration,
	ready ReportSource, store Store, log *slog.Logger) Options {
	return Options{
		InstanceID: instanceID, Role: string(role), Label: h.InstanceLabel, Version: BuildVersion(),
		Interval: h.HeartbeatInterval, StaleAfter: h.StaleAfter, Ready: ready, Store: store,
		StopTimeout: min(DefaultStopTimeout, shutdown/2), Logger: log,
	}
}
