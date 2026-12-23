// Package cleanup is the staging reconciliation loop of the api role: it
// removes staged files nothing needs any more and never a file an
// accepted job may still read, nor the retained original of a permanent
// upload that is not verifiably stored.
//
// The api role owns it because the api is the only writer of the staging
// volume (mounted read-write there and read-only in the worker); the
// coordinator never touches files. One tick runs three phases, together
// bounded by BatchSize removals and releases:
//
//  1. Stale temporary files (".tmp/*.part") older than OrphanGrace: uploads
//     interrupted by a crash or a lost client. An upload in progress keeps
//     writing its file, and the grace period exceeds the longest possible
//     upload (enforced by configuration), so a live upload is never hit.
//  2. Release: active staged revisions that no non-terminal job references
//     and that were idle (no job bound to them changed, and they were not
//     created) for at least Retention, measured in database time. Each is
//     released in a locked transaction that re-checks the conditions, then
//     its file is removed. Terminal jobs keep their input for Retention so
//     they can still be retried explicitly within that window.
//     - staged_mock (P0): the revision is invalidated and the asset
//     deleted (a failed job bound to it can no longer be retried: 422
//     input_invalidated).
//     - staged_upload (plan p1-storage-v1): released only when its
//     storage record is stored with a recorded verification, and, when the
//     stored bytes differ from the submitted ones (transformed), only if
//     ReleaseTransformed is set. The record is marked staging_released;
//     the asset stays active as a Booru-backed asset. An uncertain,
//     unresolved or not yet stored upload that may have sent anything is
//     never released.
//     - staged_upload never sent: when every job bound to it ended
//     canceled or failed and no upload operation ever sent anything
//     (send_count 0; never sending, uncertain, uploaded, verified or
//     unresolved), it is discarded like a staged_mock input (revision
//     invalidated, asset deleted, staging.discarded event; a retry is
//     then 422 input_invalidated), so abandoned uploads cannot pin the
//     quota forever. It is idle for Retention when every bound job was
//     canceled, but for FailedUnsentRetention (longer) when any bound job
//     failed: the operator may still fix the Booru and retry, and the
//     input may be the user's only copy.
//     Store.ListReleasable and Store.ReleaseStaged apply these rules (the
//     loop passes FailedUnsentRetention and ReleaseTransformed through).
//  3. Orphans: finalized files older than OrphanGrace with no staged
//     revision in the database (the upload failed between finalizing the
//     file and committing, or the process crashed there), and files of
//     inactive revisions (released, or invalidated by an operator) that no
//     non-terminal job references. Store.LookupStaged covers revisions of
//     both staged source types, so a staged_upload file is never taken for
//     an orphan, and it reports a staged_upload revision as Active until
//     its staging was released (whatever the asset and job state), so its
//     file is removed here only after a verified release or a discard
//     of a never-sent input.
//
// A file is never removed while a non-terminal job references its
// revision, or while it is younger than OrphanGrace and unregistered (its
// upload may still be committing). Only generated names are touched; the
// staging adapter refuses symbolic links and anything else.
package cleanup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

// File is a staged file.
type File = staged.File

// Files is the staging storage (staging.Store).
type Files interface {
	Scan() (staged.Listing, error)
	Remove(key string) (bool, error)
	RemoveTemp(name string) (bool, error)
	Usage() staged.Usage
}

// Store is the durable staged-input state (postgres.StagingStore).
type Store interface {
	// LookupStaged returns the staged revision (staged_mock or
	// staged_upload) registered under each reference. A staged_upload
	// revision is reported Active until its staging was released.
	LookupStaged(ctx context.Context, refs []string) (map[string]jobs.StagedRevision, error)
	// ListReleasable lists revisions releasable under the retentions and
	// the release rules (staged_upload: stored and verified, and not
	// transformed unless releaseTransformed; never sent: idle for
	// retention, or failedUnsentRetention when a bound job failed).
	ListReleasable(ctx context.Context, retention, failedUnsentRetention time.Duration, releaseTransformed bool, after *jobs.StagedCursor, limit int) ([]jobs.StagedRevision, error)
	// ReleaseStaged re-checks the rules under locks and releases one
	// revision; false means it was kept.
	ReleaseStaged(ctx context.Context, assetID string, revision int, retention, failedUnsentRetention time.Duration, releaseTransformed bool) (bool, error)
}

// MaxBatchSize bounds BatchSize (one database lookup per chunk).
const MaxBatchSize = 1000

// Options configures the loop.
type Options struct {
	// Interval is the wait between ticks.
	Interval time.Duration
	// OrphanGrace is the minimum age of an unregistered or temporary file
	// before it is removed.
	OrphanGrace time.Duration
	// Retention is how long an unreferenced staged input is kept after its
	// last job activity.
	Retention time.Duration
	// FailedUnsentRetention is how long a never-sent storage-plan input
	// with a failed job is kept after its last job activity before it is
	// discarded (at least Retention).
	FailedUnsentRetention time.Duration
	// BatchSize bounds removals plus releases per tick (and database
	// lookups per query).
	BatchSize int
	// ReleaseTransformed allows releasing the staged original of a
	// staged_upload whose stored bytes differ from the submitted bytes
	// (api.uploads.cleanup.release_transformed, default false: retained).
	ReleaseTransformed bool
	// Now defaults to time.Now (file ages are measured against it).
	Now    func() time.Time
	Logger *slog.Logger
}

// Validate checks the options.
func (o Options) Validate() error {
	if o.Interval <= 0 || o.OrphanGrace <= 0 || o.Retention <= 0 {
		return errors.New("cleanup: interval, orphan grace and retention must be positive")
	}
	if o.FailedUnsentRetention < o.Retention {
		return errors.New("cleanup: failed-unsent retention must be at least the retention")
	}
	if o.BatchSize < 1 || o.BatchSize > MaxBatchSize {
		return fmt.Errorf("cleanup: batch size must be 1..%d", MaxBatchSize)
	}
	return nil
}

// Action is the decision for one finalized file.
type Action int

// Actions.
const (
	Keep Action = iota
	// RemoveOrphan: no staged revision is registered for the file.
	RemoveOrphan
	// RemoveReleased: the revision is inactive and unreferenced.
	RemoveReleased
)

// Decide classifies a finalized file given its staged revision (nil when
// none is registered). Active revisions are only released by the release
// phase (which re-checks under locks), never here.
func Decide(f File, rev *jobs.StagedRevision, now time.Time, grace time.Duration) Action {
	if now.Sub(f.ModTime) < grace {
		return Keep
	}
	switch {
	case rev == nil:
		return RemoveOrphan
	case rev.Referenced, rev.Active:
		return Keep
	default:
		return RemoveReleased
	}
}

// StaleTemp reports whether a temporary file is old enough to remove.
func StaleTemp(f File, now time.Time, grace time.Duration) bool {
	return now.Sub(f.ModTime) >= grace
}

// Result summarizes one tick.
type Result struct {
	TempsRemoved    int
	Released        int
	ReleasedRemoved int
	OrphansRemoved  int
	InactiveRemoved int
	// Backlog is true when the batch budget ran out.
	Backlog bool
	// Files, Temps and Unexpected describe the scan.
	Files, Temps, Unexpected int
}

// Reconciler runs cleanup ticks. It is safe for concurrent use, but ticks
// are serialized.
type Reconciler struct {
	files Files
	store Store
	opts  Options
	log   *slog.Logger

	tickMu sync.Mutex
	// releaseCursor continues the release phase where the previous tick
	// stopped (guarded by tickMu), so candidates that keep failing (or
	// are not released on re-check) cannot starve the ones behind them;
	// it wraps around when a listing comes back short.
	releaseCursor *jobs.StagedCursor

	runs, failedRuns, tempsRemoved, released, releasedRemoved, orphansRemoved, inactiveRemoved atomic.Int64
	lastFiles, lastTemps, lastUnexpected                                                       atomic.Int64
}

// New returns a Reconciler.
func New(files Files, store Store, opts Options) (*Reconciler, error) {
	if files == nil || store == nil {
		return nil, errors.New("cleanup: files and store are required")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Reconciler{files: files, store: store, opts: opts, log: log}, nil
}

// Tick runs one reconciliation pass. Phase errors are joined; later phases
// still run when the scan succeeded.
func (c *Reconciler) Tick(ctx context.Context) (Result, error) {
	c.tickMu.Lock()
	defer c.tickMu.Unlock()
	c.runs.Add(1)
	res, err := c.tick(ctx)
	if err != nil {
		c.failedRuns.Add(1)
	}
	c.tempsRemoved.Add(int64(res.TempsRemoved))
	c.released.Add(int64(res.Released))
	c.releasedRemoved.Add(int64(res.ReleasedRemoved))
	c.orphansRemoved.Add(int64(res.OrphansRemoved))
	c.inactiveRemoved.Add(int64(res.InactiveRemoved))
	return res, err
}

func (c *Reconciler) tick(ctx context.Context) (Result, error) {
	var res Result
	list, err := c.files.Scan()
	if err != nil {
		return res, fmt.Errorf("scan staging: %w", err)
	}
	res.Files, res.Temps, res.Unexpected = len(list.Files), len(list.Temps), list.Unexpected
	c.lastFiles.Store(int64(res.Files))
	c.lastTemps.Store(int64(res.Temps))
	c.lastUnexpected.Store(int64(res.Unexpected))
	if list.Unexpected > 0 {
		c.log.Warn("staging root contains entries outside the generated layout; they are left alone", "entries", list.Unexpected)
	}
	now := c.opts.Now()
	budget := c.opts.BatchSize
	var errs []error

	// 1. Stale temporary files, oldest first.
	sortOldest(list.Temps)
	for _, t := range list.Temps {
		if budget == 0 {
			res.Backlog = true
			break
		}
		if !StaleTemp(t, now, c.opts.OrphanGrace) {
			break
		}
		ok, err := c.files.RemoveTemp(t.Name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if ok {
			budget--
			res.TempsRemoved++
			c.log.Info("stale temporary staging file removed", "file", t.Name, "size_bytes", t.Size)
		}
	}

	// 2. Release unreferenced, idle inputs.
	if budget > 0 && ctx.Err() == nil {
		limit := budget
		cands, err := c.store.ListReleasable(ctx, c.opts.Retention, c.opts.FailedUnsentRetention, c.opts.ReleaseTransformed, c.releaseCursor, limit)
		if err != nil {
			errs = append(errs, fmt.Errorf("list releasable staged inputs: %w", err))
		}
		if err == nil {
			if len(cands) < limit {
				c.releaseCursor = nil // end reached: start over next tick
			} else {
				last := cands[len(cands)-1]
				c.releaseCursor = &jobs.StagedCursor{CreatedAt: last.CreatedAt, AssetID: last.AssetID}
			}
		}
		for _, sr := range cands {
			if budget == 0 || ctx.Err() != nil {
				res.Backlog = true
				break
			}
			ok, err := c.store.ReleaseStaged(ctx, sr.AssetID, sr.Revision, c.opts.Retention, c.opts.FailedUnsentRetention, c.opts.ReleaseTransformed)
			if err != nil {
				errs = append(errs, fmt.Errorf("release staged input %s: %w", sr.AssetID, err))
				continue
			}
			if !ok {
				continue // referenced or active again: kept
			}
			budget--
			res.Released++
			c.log.Info("staged input released after retention", "asset_id", sr.AssetID, "revision", sr.Revision,
				"release_transformed", c.opts.ReleaseTransformed)
			// A failure here leaves the file of an inactive revision;
			// phase 3 removes it on a later tick.
			removed, err := c.files.Remove(sr.StorageRef)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if removed {
				res.ReleasedRemoved++
			}
		}
		if len(cands) == limit {
			res.Backlog = true
		}
	}

	// 3. Orphans and leftovers of inactive revisions, oldest first.
	var old []File
	for _, f := range list.Files {
		if now.Sub(f.ModTime) >= c.opts.OrphanGrace {
			old = append(old, f)
		}
	}
	sortOldest(old)
	for start := 0; start < len(old) && budget > 0 && ctx.Err() == nil; start += c.opts.BatchSize {
		chunk := old[start:min(start+c.opts.BatchSize, len(old))]
		refs := make([]string, len(chunk))
		for i, f := range chunk {
			refs[i] = f.Name
		}
		revs, err := c.store.LookupStaged(ctx, refs)
		if err != nil {
			errs = append(errs, fmt.Errorf("look up staged inputs: %w", err))
			break
		}
		for _, f := range chunk {
			var rev *jobs.StagedRevision
			if r, ok := revs[f.Name]; ok {
				rev = &r
			}
			act := Decide(f, rev, now, c.opts.OrphanGrace)
			if act == Keep {
				continue
			}
			if budget == 0 {
				res.Backlog = true
				break
			}
			removed, err := c.files.Remove(f.Name)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if !removed {
				continue
			}
			budget--
			if act == RemoveOrphan {
				res.OrphansRemoved++
				c.log.Warn("orphan staging file removed (no registered revision)", "file", f.Name, "size_bytes", f.Size)
			} else {
				res.InactiveRemoved++
				c.log.Info("staging file of an inactive revision removed", "file", f.Name, "asset_id", rev.AssetID)
			}
		}
	}
	if budget == 0 {
		res.Backlog = true
	}
	return res, errors.Join(errs...)
}

func sortOldest(fs []File) {
	sort.Slice(fs, func(i, j int) bool {
		if !fs[i].ModTime.Equal(fs[j].ModTime) {
			return fs[i].ModTime.Before(fs[j].ModTime)
		}
		return fs[i].Name < fs[j].Name
	})
}

// Run ticks every Interval until ctx is canceled, then returns nil. Failed
// ticks are logged; the loop never spins faster than Interval.
func (c *Reconciler) Run(ctx context.Context) error {
	c.log.Info("staging cleanup started", "interval", c.opts.Interval, "orphan_grace", c.opts.OrphanGrace,
		"retention", c.opts.Retention, "failed_unsent_retention", c.opts.FailedUnsentRetention, "batch_size", c.opts.BatchSize, "release_transformed", c.opts.ReleaseTransformed)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			c.log.Info("staging cleanup stopped", "runs", c.runs.Load(), "failed_runs", c.failedRuns.Load())
			return nil
		case <-timer.C:
		}
		res, err := c.Tick(ctx)
		if err != nil && ctx.Err() == nil {
			c.log.Error("staging cleanup tick failed", "error", err)
		}
		if res.Backlog {
			c.log.Info("staging cleanup has more work than one batch; continuing next tick")
		}
		timer.Reset(c.opts.Interval)
	}
}

// Stats are cumulative counters.
type Stats struct {
	Runs, FailedRuns, TempsRemoved, Released, ReleasedRemoved, OrphansRemoved, InactiveRemoved int64
}

// Stats returns the counters.
func (c *Reconciler) Stats() Stats {
	return Stats{Runs: c.runs.Load(), FailedRuns: c.failedRuns.Load(), TempsRemoved: c.tempsRemoved.Load(),
		Released: c.released.Load(), ReleasedRemoved: c.releasedRemoved.Load(), OrphansRemoved: c.orphansRemoved.Load(),
		InactiveRemoved: c.inactiveRemoved.Load()}
}

// WriteMetrics writes the cleanup counters and staging usage in the
// Prometheus text format (no labels).
func (c *Reconciler) WriteMetrics(w io.Writer) error {
	s := c.Stats()
	u := c.files.Usage()
	var err error
	emit := func(name, typ, help string, v int64) {
		if err == nil {
			_, err = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", name, help, name, typ, name, v)
		}
	}
	emit("booeluo_staging_cleanup_runs_total", "counter", "Staging cleanup ticks.", s.Runs)
	emit("booeluo_staging_cleanup_failed_runs_total", "counter", "Staging cleanup ticks with at least one error.", s.FailedRuns)
	emit("booeluo_staging_cleanup_temps_removed_total", "counter", "Stale temporary upload files removed.", s.TempsRemoved)
	emit("booeluo_staging_cleanup_released_total", "counter", "Staged inputs released after retention (staged_mock: revision invalidated, asset deleted; staged_upload: only after verified Booru storage, asset kept).", s.Released)
	emit("booeluo_staging_cleanup_released_files_removed_total", "counter", "Files of released staged inputs removed.", s.ReleasedRemoved)
	emit("booeluo_staging_cleanup_orphans_removed_total", "counter", "Orphan staging files (no registered revision) removed.", s.OrphansRemoved)
	emit("booeluo_staging_cleanup_inactive_removed_total", "counter", "Staging files of inactive revisions removed.", s.InactiveRemoved)
	releaseTransformed := int64(0)
	if c.opts.ReleaseTransformed {
		releaseTransformed = 1
	}
	emit("booeluo_staging_cleanup_release_transformed", "gauge", "1 if staged originals of transformed permanent uploads may be released (api.uploads.cleanup.release_transformed).", releaseTransformed)
	emit("booeluo_staging_files", "gauge", "Finalized staging files at the last scan.", c.lastFiles.Load())
	emit("booeluo_staging_temp_files", "gauge", "Temporary upload files at the last scan.", c.lastTemps.Load())
	emit("booeluo_staging_unexpected_entries", "gauge", "Entries outside the generated staging layout at the last scan (never touched).", c.lastUnexpected.Load())
	emit("booeluo_staging_used_bytes", "gauge", "Bytes of finalized staging files.", u.Used)
	emit("booeluo_staging_reserved_bytes", "gauge", "Bytes reserved by uploads in progress.", u.Reserved)
	emit("booeluo_staging_quota_bytes", "gauge", "Staging quota (used + reserved bound).", u.Quota)
	return err
}
