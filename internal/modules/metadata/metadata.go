// Package metadata is the metadata step feature module (P1 B4, plans
// p1-storage-v2 and p1-metadata-refresh-v1, jobs.AcquiresMetadata): the
// worker runtime Handler that reads the source metadata of a stored asset
// revision's Booru post through the authorized Booru API and records it as
// a versioned snapshot (internal/core/metadata).
//
// Per attempt it:
//
//  1. checks that the job's plan acquires metadata and the step is
//     metadata (permanent plan_unsupported otherwise);
//  2. reads the revision's stored binding (metadata.Store Target: instance,
//     post ID, verified stored MD5). A revision without a verified stored
//     binding is the permanent failure metadata_not_stored; nothing is
//     written and the storage is never touched. A binding of another Booru
//     instance than the configured client is metadata_instance_mismatch;
//  3. reads the post with GetPostMetadata (one request: post fields and
//     the tag types the Booru reports). Nothing else is called: no upload,
//     no original read, no URL fetch;
//  4. a post absent from the answer is recorded (Failed,
//     metadata_post_missing) and fails permanently: absence is never taken
//     as proof that the stored original was deleted, and the storage stays
//     as it is. A deleted, flagged or pending post is still a snapshot (its
//     status is recorded as data);
//  5. a reported MD5 that differs from the verified stored MD5 is a content
//     change, not a metadata update: Conflict records it (the revision
//     becomes content_conflict, earlier snapshots and the storage stay) and
//     the step fails permanently with metadata_content_conflict. Content
//     replacement is not handled in P1 (deferred);
//  6. builds the snapshot: the post's tags in Booru order, types only for
//     those tags and only as reported (a tag the Booru did not type has no
//     type; nothing is inferred), source, rating, status, dimensions, file
//     size and extension, MD5, upstream timestamps and change sequence.
//     A value outside the snapshot bounds is never truncated: the attempt
//     records Failed (metadata_bounds_exceeded, or metadata_value_invalid
//     for a value the store cannot hold, e.g. an unknown rating or status, a
//     control character in a tag, tag type or file extension, or a NUL byte
//     in the source) and fails permanently. The checks are the store's
//     (coremeta.Snapshot.Validate), so a built snapshot is always storable;
//  7. the snapshot carries FetchedAt = Target.ReadAt (database time taken
//     in Target's transaction, before the Booru read; the worker clock is
//     never used), so the store can tell a stale observation from a
//     genuine change (coremeta.Superseded);
//  8. the Commit is the fenced metadata.Store Apply (idempotent per digest:
//     a repeated identical observation creates no new version).
//
// Booru failures: unauthorized, unsupported and too-large answers are
// recorded (Failed with a metadata_booru_* code) and fail permanently
// (they need reconfiguration). Unavailable, throttled and any unclassified
// read error are transient and write nothing — the previous metadata state
// (for example an available snapshot) stays as it is while the step
// retries — except on the step's last attempt, where Failed records the
// code first so the revision reports the failed refresh once the runtime
// fails the exhausted step. An attempt lost to lease expiry writes nothing
// (the Coordinator fails or retries the step). Store errors that prove the
// attempt stale (fenced, stale dispatch, lost lease), invalidated input and
// committed cancellation are returned unchanged so the runtime records
// nothing for the stale attempt; other store errors are transient.
//
// Metadata strings (tags, types, source) are untrusted data: they are only
// bounded and stored, never interpreted, logged or fetched. Persisted
// failure messages are fixed texts.
package metadata

import (
	"context"

	"errors"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	coremeta "github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Step error codes (also recorded as asset_metadata.error_code).
const (
	CodePlanUnsupported  = "plan_unsupported"
	CodeNotStored        = "metadata_not_stored"
	CodeInstanceMismatch = "metadata_instance_mismatch"
	CodePostMissing      = "metadata_post_missing"
	CodeContentConflict  = "metadata_content_conflict"
	CodeBoundsExceeded   = "metadata_bounds_exceeded"
	CodeValueInvalid     = "metadata_value_invalid"
	CodeStoreUnavailable = "store_unavailable"

	// Booru read outcomes.
	CodeBooruUnavailable  = "metadata_booru_unavailable"
	CodeBooruThrottled    = "metadata_booru_throttled"
	CodeBooruError        = "metadata_booru_error"
	CodeBooruUnauthorized = "metadata_booru_unauthorized"
	CodeBooruUnsupported  = "metadata_booru_unsupported"
	CodeBooruTooLarge     = "metadata_booru_too_large"
)

// Options configures a Handler.
type Options struct {
	Logger *slog.Logger
}

// Handler is the metadata step handler.
type Handler struct {
	store  coremeta.Store
	client booru.Client
	log    *slog.Logger
}

// New returns a Handler.
func New(store coremeta.Store, client booru.Client, opts Options) (*Handler, error) {
	if store == nil || client == nil {
		return nil, errors.New("metadata: store and booru client are required")
	}
	if client.Instance() == "" {
		return nil, errors.New("metadata: booru client has no instance id")
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Handler{store: store, client: client, log: log}, nil
}

// Step implements worker.Handler.
func (h *Handler) Step() string { return jobs.P1MetadataStep }

// Handle implements worker.Handler.
func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	c, err := h.handle(ctx, t)
	if err != nil && errors.Is(err, jobs.ErrCanceled) {
		// A fenced checkpoint committed a requested cancellation: report it
		// through a Commit so the runtime acknowledges the delivery as
		// canceled instead of recording a failure on a finished step.
		return func(context.Context, jobs.Lease) error { return err }, nil
	}
	return c, err
}

func (h *Handler) handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if !jobs.AcquiresMetadata(t.Job.PlanVersion) || t.Step.Name != jobs.P1MetadataStep {
		return nil, worker.Permanent(CodePlanUnsupported, "step is not the metadata step of a metadata plan", nil)
	}
	log := t.Logger
	if log == nil {
		log = h.log
	}
	a := &attempt{h: h, lease: t.Lease, last: t.Step.MaxAttempts > 0 && t.Lease.Attempt >= t.Step.MaxAttempts,
		log: log.With("booru_instance", string(h.client.Instance()))}

	tgt, err := h.store.Target(ctx, t.Lease)
	switch {
	case err != nil && stale(err):
		return nil, storeErr("read stored binding", err)
	case errors.Is(err, coremeta.ErrNotStored), errors.Is(err, jobs.ErrNotFound), errors.Is(err, jobs.ErrInvalidArgument):
		// Nothing is written: the revision has no metadata state to update
		// and its storage (if any) is not this step's business.
		return nil, worker.Permanent(CodeNotStored, "the asset revision has no verified stored Booru post", err)
	case err != nil:
		return nil, storeErr("read stored binding", err)
	case tgt.PostID <= 0:
		return nil, worker.Permanent(CodeNotStored, "the asset revision has no verified stored Booru post", nil)
	case tgt.Instance != h.client.Instance():
		return nil, a.fail(ctx, CodeInstanceMismatch, "the stored post belongs to another Booru instance than the configured one", nil)
	}
	a.target = tgt
	a.log = a.log.With("post_id", tgt.PostID)

	posts, types, err := h.client.GetPostMetadata(ctx, []int64{tgt.PostID})
	if err != nil {
		return nil, a.booruErr(ctx, err)
	}
	var p booru.Post
	for _, q := range posts {
		if q.ID == tgt.PostID {
			p = q
			break
		}
	}
	if p.ID == 0 {
		return nil, a.fail(ctx, CodePostMissing, "the Booru did not return the stored post; its storage is left unchanged", nil)
	}
	if p.MD5 != tgt.StoredMD5 {
		if _, err := h.store.Conflict(ctx, t.Lease, p.MD5); err != nil {
			return nil, storeErr("record content conflict", err)
		}
		a.log.Warn("post content differs from the verified stored content; metadata not applied", "post_status", p.Status)
		return nil, worker.Permanent(CodeContentConflict,
			"the Booru reports different content for the stored post; metadata not applied, storage unchanged", nil)
	}
	snap, code, msg := buildSnapshot(tgt.Instance, p, types)
	if code != "" {
		return nil, a.fail(ctx, code, msg, nil)
	}
	if err := snap.Validate(); err != nil {
		// Defensive: buildSnapshot applies the same checks.
		return nil, a.fail(ctx, CodeValueInvalid, "the post's metadata cannot be stored", err)
	}
	// The database time Target read the binding, before the Booru read:
	// orders this observation against snapshots other attempts commit
	// while it is in flight (coremeta.Superseded). Never the worker clock.
	snap.FetchedAt = tgt.ReadAt
	return a.commit(snap), nil
}

// attempt is the state of one Handle call.
type attempt struct {
	h      *Handler
	lease  jobs.Lease
	target coremeta.Target
	// last is true on the step's last attempt: a transient Booru failure
	// is recorded (Failed) before the runtime fails the exhausted step.
	last bool
	log  *slog.Logger
}

func (a *attempt) commit(snap coremeta.Snapshot) worker.Commit {
	return func(ctx context.Context, l jobs.Lease) error {
		res, err := a.h.store.Apply(ctx, l, snap)
		if err != nil {
			return err
		}
		a.log.Info("metadata recorded", "metadata_version", res.Record.Version, "new_version", res.NewVersion,
			"tags", len(snap.Tags), "post_status", snap.Status)
		return nil
	}
}

// fail records a failed refresh with code and returns the permanent step
// failure. msg is fixed, safe text; err is only logged.
func (a *attempt) fail(ctx context.Context, code, msg string, err error) error {
	if serr := a.h.store.Failed(ctx, a.lease, code); serr != nil {
		return storeErr("record failed refresh", serr)
	}
	a.log.Warn("metadata acquisition failed", "code", code, "error", err)
	return worker.Permanent(code, msg, err)
}

// retry returns a transient failure; on the step's last attempt it first
// records the failed refresh.
func (a *attempt) retry(ctx context.Context, code, msg string, err error) error {
	if a.last {
		if serr := a.h.store.Failed(ctx, a.lease, code); serr != nil {
			return storeErr("record failed refresh", serr)
		}
		a.log.Warn("metadata acquisition failed on the last attempt", "code", code, "error", err)
	}
	return worker.Transient(code, msg, err)
}

// booruErr classifies a GetPostMetadata error.
func (a *attempt) booruErr(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		// Canceled (lease lost, job canceled, shutdown) or timed out: the
		// runtime decides; nothing is recorded by this attempt.
		return ctx.Err()
	case errors.Is(err, booru.ErrUnavailable):
		return a.retry(ctx, CodeBooruUnavailable, "the Booru could not be reached", err)
	case errors.Is(err, booru.ErrThrottled):
		return a.retry(ctx, CodeBooruThrottled, "the Booru throttled the metadata read", err)
	case errors.Is(err, booru.ErrUnauthorized):
		return a.fail(ctx, CodeBooruUnauthorized, "the Booru rejected the service credentials", err)
	case errors.Is(err, booru.ErrUnsupported), errors.Is(err, booru.ErrInvalidInput):
		return a.fail(ctx, CodeBooruUnsupported, "the Booru answered the metadata read with an unsupported response", err)
	case errors.Is(err, booru.ErrTooLarge):
		return a.fail(ctx, CodeBooruTooLarge, "the Booru metadata response exceeds the configured limit", err)
	case errors.Is(err, booru.ErrNotFound):
		return a.fail(ctx, CodePostMissing, "the Booru did not return the stored post; its storage is left unchanged", err)
	}
	return a.retry(ctx, CodeBooruError, "the Booru metadata read failed", err)
}

// buildSnapshot builds the snapshot of p with the reported types of its
// tags, or returns the failure code and safe message of the first value
// that cannot be stored. Nothing is truncated or rewritten.
func buildSnapshot(inst booru.InstanceID, p booru.Post, reported booru.TagTypes) (coremeta.Snapshot, string, string) {
	bounds := func(what string) (coremeta.Snapshot, string, string) {
		return coremeta.Snapshot{}, CodeBoundsExceeded, "the post's " + what + " exceeds the metadata bounds; nothing was truncated"
	}
	invalid := func(what string) (coremeta.Snapshot, string, string) {
		return coremeta.Snapshot{}, CodeValueInvalid, "the post's " + what + " cannot be stored as metadata"
	}
	if len(p.Tags) > coremeta.MaxTags {
		return bounds("tag count")
	}
	tags := make([]string, len(p.Tags))
	types := booru.TagTypes{}
	for i, t := range p.Tags {
		switch {
		case len(t) > coremeta.MaxTagBytes:
			return bounds("tag length")
		case !coremeta.ValidTag(t):
			return invalid("tag")
		}
		tags[i] = t
		ty, ok := reported[t]
		if !ok {
			continue
		}
		switch {
		case len(ty) > coremeta.MaxTypeBytes:
			return bounds("tag type length")
		case !coremeta.ValidTagType(ty):
			return invalid("tag type")
		}
		types[t] = ty
	}
	if _, err := coremeta.EncodeTagTypes(types); err != nil {
		// The store's bound (compact JSON, coremeta.MaxTagTypesBytes).
		return bounds("tag type list")
	}
	switch {
	case len(p.Source) > coremeta.MaxSourceBytes:
		return bounds("source")
	case !storable(p.Source):
		return invalid("source")
	case len(p.FileExt) > coremeta.MaxFileExtBytes:
		return bounds("file extension")
	case !coremeta.ValidFileExt(p.FileExt):
		return invalid("file extension")
	case p.Width < 0 || p.Height < 0 || p.FileSize < 0 || p.Change < 0:
		return invalid("dimensions, size or change sequence")
	}
	switch p.Rating {
	case booru.RatingSafe, booru.RatingQuestionable, booru.RatingExplicit, "":
	default:
		return invalid("rating")
	}
	switch p.Status {
	case booru.PostActive, booru.PostPending, booru.PostFlagged, booru.PostDeleted, "":
	default:
		return invalid("status")
	}
	return coremeta.Snapshot{
		Instance: inst, PostID: p.ID, Tags: tags, TagTypes: types, Source: p.Source, Rating: p.Rating, Status: p.Status,
		Width: p.Width, Height: p.Height, FileSize: p.FileSize, FileExt: p.FileExt, MD5: p.MD5,
		UpstreamCreatedAt: p.CreatedAt, UpstreamUpdatedAt: p.UpdatedAt, Change: p.Change,
	}, "", ""
}

// storable reports whether s can be stored as PostgreSQL text: valid UTF-8
// without NUL.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// storeErr classifies a store error. Fenced, stale and lost-lease errors,
// invalidated input and committed cancellation are returned unchanged: the
// attempt no longer owns the step and the runtime records nothing for it.
// Others are transient.
func storeErr(op string, err error) error {
	if stale(err) {
		return fmt.Errorf("metadata: %s: %w", op, err)
	}
	return worker.Transient(CodeStoreUnavailable, op+" failed", err)
}

// stale reports whether a store error must reach the runtime unchanged.
func stale(err error) bool {
	for _, e := range []error{jobs.ErrFenced, jobs.ErrStaleDispatch, jobs.ErrLeaseLost, jobs.ErrInputInvalidated,
		jobs.ErrCanceled, context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}
