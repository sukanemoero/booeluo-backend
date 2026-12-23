package lifecycle

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// Options configures the watchdog.
type Options struct {
	// BatchSize bounds one batch (default 50, max booru.MaxPostsPerRequest).
	BatchSize int
	// MaxBatches bounds one Scan call (default 1).
	MaxBatches int
	// VerifyContent reads originals and compares SHA-256 (I/O heavy;
	// default false: post presence, status and MD5 only).
	VerifyContent bool
	// MaxOriginalBytes bounds one content check (default 64 MiB).
	MaxOriginalBytes int64
	Thresholds       Thresholds
	// MaxChangeFraction: a batch where more than this fraction of the
	// targets would leave their status is evidence only (default 0.5),
	// applied when the batch has at least MinMassSample targets (default 4).
	MaxChangeFraction float64
	MinMassSample     int
	// HealthChecks run before every batch (e.g. a canary original read);
	// any failure aborts the batch's transitions.
	HealthChecks []func(context.Context) error
	Logger       *slog.Logger
}

func (o *Options) defaults() {
	if o.BatchSize <= 0 {
		o.BatchSize = 50
	}
	if o.BatchSize > booru.MaxPostsPerRequest {
		o.BatchSize = booru.MaxPostsPerRequest
	}
	if o.MaxBatches <= 0 {
		o.MaxBatches = 1
	}
	if o.MaxOriginalBytes <= 0 {
		o.MaxOriginalBytes = 64 << 20
	}
	if o.Thresholds == (Thresholds{}) {
		o.Thresholds = DefaultThresholds()
	}
	if o.MaxChangeFraction <= 0 {
		o.MaxChangeFraction = 0.5
	}
	if o.MinMassSample <= 0 {
		o.MinMassSample = 4
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
}

// CursorName is the watchdog's persisted cursor.
const CursorName = "watchdog"

// Service is the watchdog and lifecycle controller.
type Service struct {
	opts  Options
	store Store
	booru Booru // nil: scans refused, the rest works
}

// New builds the service.
func New(store Store, b Booru, opts Options) (*Service, error) {
	if store == nil {
		return nil, errors.New("lifecycle: store is required")
	}
	opts.defaults()
	t := opts.Thresholds
	if t.Missing < 1 || t.Changed < 1 || t.DeletionPending < 1 || t.Unknown < 1 || t.Recover < 1 {
		return nil, errors.New("lifecycle: thresholds must be >= 1")
	}
	if opts.MaxChangeFraction > 1 {
		return nil, errors.New("lifecycle: max change fraction must be <= 1")
	}
	return &Service{opts: opts, store: store, booru: b}, nil
}

// ScanReport summarises one Scan call.
type ScanReport struct {
	ScanID      string `json:"scan_id"`
	State       string `json:"state"`
	Batches     int    `json:"batches"`
	Checked     int    `json:"checked"`
	Transitions int    `json:"transitions"`
	Deletions   int    `json:"deletions"`
	Wrapped     bool   `json:"wrapped"`
}

// Scan states.
const (
	ScanCompleted         = "completed"
	ScanAbortedHealthGate = "aborted_health_gate"
	ScanAbortedMassChange = "aborted_mass_change"
	ScanFailed            = "failed"
)

// Scan runs up to MaxBatches bounded batches from the persisted cursor.
func (s *Service) Scan(ctx context.Context) (ScanReport, error) {
	if s.booru == nil {
		return ScanReport{}, ErrDisabled
	}
	id, err := s.store.StartScan(ctx)
	if err != nil {
		return ScanReport{}, err
	}
	rep := ScanReport{ScanID: id, State: ScanCompleted}
	health := map[string]string{}
	finish := func(state, code string, cause error) (ScanReport, error) {
		rep.State = state
		// Record the outcome even when the caller's context is done.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if ferr := s.store.FinishScan(fctx, id, state, rep.Checked, rep.Transitions, health, code); ferr != nil && cause == nil {
			cause = ferr
		}
		return rep, cause
	}
	for b := 0; b < s.opts.MaxBatches; b++ {
		if err := ctx.Err(); err != nil {
			return finish(ScanFailed, "canceled", err)
		}
		if err := s.booru.Probe(ctx); err != nil {
			health["booru_probe"] = classOf(err)
			return finish(ScanAbortedHealthGate, "booru_probe", nil)
		}
		for i, hc := range s.opts.HealthChecks {
			if err := hc(ctx); err != nil {
				health[fmt.Sprintf("check_%d", i)] = classOf(err)
				return finish(ScanAbortedHealthGate, "health_check", nil)
			}
		}
		cur, err := s.store.Cursor(ctx, CursorName)
		if err != nil {
			return finish(ScanFailed, "cursor", err)
		}
		targets, err := s.store.Targets(ctx, cur, s.opts.BatchSize)
		if err != nil {
			return finish(ScanFailed, "targets", err)
		}
		rep.Batches++
		if len(targets) == 0 {
			rep.Wrapped = true
			if _, err := s.store.ApplyBatch(ctx, id, nil, true, CursorName, &Cursor{}); err != nil {
				return finish(ScanFailed, "cursor", err)
			}
			break
		}
		items, healthy := s.observe(ctx, targets, health)
		rep.Checked += len(items)
		moving := 0
		for i := range items {
			items[i].Decision = Decide(items[i].Target, items[i].Kind, s.opts.Thresholds)
			cur := items[i].Target.Status
			if cur == "" {
				cur = StatusActive
			}
			if items[i].Kind.Conclusive() && cur != StatusDeleted && StatusFor(items[i].Kind) != cur {
				moving++
			}
		}
		last := targets[len(targets)-1]
		next := &Cursor{AssetID: last.AssetID, Revision: last.Revision}
		if len(targets) < s.opts.BatchSize {
			next, rep.Wrapped = &Cursor{}, true
		}
		switch {
		case !healthy:
			if _, err := s.store.ApplyBatch(ctx, id, items, false, CursorName, nil); err != nil {
				return finish(ScanFailed, "record", err)
			}
			return finish(ScanAbortedHealthGate, "inconclusive_observations", nil)
		case len(items) >= s.opts.MinMassSample && float64(moving) > s.opts.MaxChangeFraction*float64(len(items)):
			if _, err := s.store.ApplyBatch(ctx, id, items, false, CursorName, nil); err != nil {
				return finish(ScanFailed, "record", err)
			}
			health["mass_change"] = fmt.Sprintf("%d/%d", moving, len(items))
			return finish(ScanAbortedMassChange, "mass_change", nil)
		}
		n, err := s.store.ApplyBatch(ctx, id, items, true, CursorName, next)
		if err != nil {
			return finish(ScanFailed, "apply", err)
		}
		rep.Transitions += n
		for _, it := range items {
			if !it.Decision.ConfirmDeletion {
				continue
			}
			if _, err := s.store.ConfirmDeletion(ctx, it.Target.AssetID, "watchdog", "intent_and_booru_deleted",
				[]Status{StatusDeletionPending}); err != nil && !errors.Is(err, ErrConflict) {
				return finish(ScanFailed, "confirm_deletion", err)
			} else if err == nil {
				rep.Deletions++
			}
		}
		if rep.Wrapped {
			break
		}
	}
	return finish(ScanCompleted, "", nil)
}

// observe checks one batch; healthy is false when any observation is
// inconclusive (outage, permission, throttling, unexpected error).
func (s *Service) observe(ctx context.Context, targets []Target, health map[string]string) ([]Item, bool) {
	items := make([]Item, len(targets))
	ids := make([]int64, 0, len(targets))
	for i, t := range targets {
		items[i].Target = t
		if t.Instance == string(s.booru.Instance()) {
			ids = append(ids, t.PostID)
		}
	}
	posts, err := s.booru.GetPosts(ctx, ids)
	if err != nil {
		k := kindOfErr(err)
		health["get_posts"] = string(k)
		for i := range items {
			items[i].Kind = k
		}
		return items, false
	}
	byID := make(map[int64]booru.Post, len(posts))
	for _, p := range posts {
		byID[p.ID] = p
	}
	healthy := true
	for i := range items {
		t := items[i].Target
		if t.Instance != string(s.booru.Instance()) {
			items[i].Kind, items[i].Detail = KindError, map[string]any{"reason": "foreign_instance"}
			healthy = false
			continue
		}
		p, ok := byID[t.PostID]
		switch {
		case !ok:
			items[i].Kind = KindPostAbsent
		case p.Status == booru.PostDeleted:
			items[i].Kind = KindPostDeleted
		case t.BooruMD5 != "" && p.MD5 != t.BooruMD5:
			items[i].Kind = KindMD5Mismatch
			items[i].Detail = map[string]any{"booru_md5": p.MD5}
		case s.opts.VerifyContent:
			items[i].Kind, items[i].Detail = s.verifyContent(ctx, t, p)
		default:
			items[i].Kind = KindOK
		}
		if !items[i].Kind.Conclusive() {
			healthy = false
			health["original"] = string(items[i].Kind)
		}
	}
	return items, healthy
}

func (s *Service) verifyContent(ctx context.Context, t Target, p booru.Post) (Kind, map[string]any) {
	rc, err := s.booru.OpenOriginal(ctx, p)
	if err != nil {
		if errors.Is(err, booru.ErrNotFound) {
			return KindOriginalMissing, nil
		}
		return kindOfErr(err), nil
	}
	defer rc.Close()
	hs, hm := sha256.New(), md5.New()
	n, err := io.Copy(io.MultiWriter(hs, hm), io.LimitReader(rc, s.opts.MaxOriginalBytes+1))
	if err != nil {
		return kindOfErr(err), nil
	}
	if n > s.opts.MaxOriginalBytes {
		return KindError, map[string]any{"reason": "original_too_large"}
	}
	var sum [32]byte
	copy(sum[:], hs.Sum(nil))
	if sum != t.StoredSHA256 {
		return KindDigestMismatch, map[string]any{"sha256": hex.EncodeToString(sum[:]), "md5": hex.EncodeToString(hm.Sum(nil))}
	}
	return KindOK, nil
}

func kindOfErr(err error) Kind {
	switch {
	case errors.Is(err, booru.ErrUnauthorized):
		return KindUnauthorized
	case errors.Is(err, booru.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return KindUnavailable
	case errors.Is(err, booru.ErrThrottled):
		return KindThrottled
	}
	return KindError
}

func classOf(err error) string { return string(kindOfErr(err)) }

// Run scans every interval until ctx is done (bounded work per tick).
func (s *Service) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("lifecycle: interval must be positive")
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		rep, err := s.Scan(ctx)
		if err != nil && ctx.Err() == nil {
			s.opts.Logger.Warn("watchdog scan failed", "state", rep.State, "error", err)
		} else if rep.State != ScanCompleted {
			s.opts.Logger.Warn("watchdog scan aborted", "state", rep.State, "checked", rep.Checked)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// ---- Operator actions ---------------------------------------------------------

// RecordIntent records the owner's intention to delete an asset. If the
// Booru already reported the post deleted (deletion_pending), the deletion
// is confirmed at once.
func (s *Service) RecordIntent(ctx context.Context, assetID, by, reason string) (Intent, *DeletionResult, error) {
	if by == "" || len(by) > 64 || len(reason) > 512 {
		return Intent{}, nil, fmt.Errorf("%w: requester and reason", ErrInvalidArgument)
	}
	in, st, err := s.store.RecordIntent(ctx, assetID, by, reason)
	if err != nil {
		return Intent{}, nil, err
	}
	if st != StatusDeletionPending {
		return in, nil, nil
	}
	res, err := s.store.ConfirmDeletion(ctx, assetID, by, "intent_and_booru_deleted", []Status{StatusDeletionPending})
	if err != nil {
		return in, nil, err
	}
	return in, &res, nil
}

// CancelIntent cancels an open intent.
func (s *Service) CancelIntent(ctx context.Context, assetID, by string) error {
	return s.store.CancelIntent(ctx, assetID, by)
}

// ConfirmDeletion is an operator's explicit confirmation after reviewing
// the evidence. Allowed only from deletion_pending (the Booru reports the
// post deleted) or unknown (post absent): never from active, missing or
// changed, which are not deletions.
func (s *Service) ConfirmDeletion(ctx context.Context, assetID, by string) (DeletionResult, error) {
	if by == "" || len(by) > 64 {
		return DeletionResult{}, fmt.Errorf("%w: confirmer", ErrInvalidArgument)
	}
	return s.store.ConfirmDeletion(ctx, assetID, by, "operator_confirmed", []Status{StatusDeletionPending, StatusUnknown})
}

// Overview returns the lifecycle status view.
func (s *Service) Overview(ctx context.Context) (Overview, error) { return s.store.Overview(ctx, 5) }

// Asset returns one asset's lifecycle view.
func (s *Service) Asset(ctx context.Context, assetID string) (AssetView, error) {
	return s.store.Asset(ctx, assetID, 20)
}
