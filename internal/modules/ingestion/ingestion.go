// Package ingestion is the ingestion step feature module (P1 storage plans
// p1-storage-v1 and p1-storage-v2, jobs.StoresPermanently): the worker
// runtime Handler that uploads the staged input of a claimed ingestion step
// to the Booru, verifies the stored original and binds the asset revision to
// the post.
//
// An external upload cannot be part of a database transaction and the Booru
// has no idempotency key. The handler therefore records every send in the
// durable upload operation before the HTTP request (storage.Store
// MarkSending, a committed write fenced by the attempt's lease) and records
// what it observed afterwards (Observe). Those fenced checkpoints are the
// only durable writes it makes before its Commit (storage.Store
// CompleteStored). Per attempt it:
//
//  1. checks that the job runs a storage plan (p1-storage-v1 or
//     p1-storage-v2) and the step is ingestion,
//     loads the bound asset revision (inactive: invalidated input, the
//     runtime records superseded), requires a staged_upload input, reads it
//     through the read-only Input port (size and SHA-256 verified before
//     any byte is used) and accepts only PNG and JPEG headers;
//  2. opens the operation (idempotent). Unless the revision is already
//     stored or its post is already known, the upload security gate
//     (Options.Gate, internal/modules/security) must clear the exact bytes
//     read in step 1 before anything else happens: the gate scans and
//     validates them (or reuses a passed verdict bound to the same digest,
//     policy and validator) and records the verdict as a fenced
//     checkpoint. Rejected content fails the step permanently (class
//     security_rejected or invalid_input, code = the security state);
//     blocked content (scanner unavailable, inconclusive or stale
//     signatures, validator unavailable) is retried later and never sent.
//     The bytes sent to the Booru are the same in-memory bytes the gate
//     cleared. A revision that is already stored
//     is completed again with the recorded content (a duplicate delivery or
//     a commit that was refused after the binding was written);
//  3. an operation whose post is known (uploaded) is only verified;
//  4. an operation that may have sent before (sending, uncertain; an
//     operator reconcile turns an unresolved operation back into one of
//     them) is reconciled first: a lookup by the MD5 of the submitted bytes binds a visible post; with no hit
//     the attempt waits (transient booru_reconcile_wait) until the upload
//     timeout plus the visibility window after the last send have passed
//     (the earlier send may still be in flight for up to the upload
//     timeout): the failure carries the remaining wait plus
//     reconcileWaitSlack as worker.Failure.RetryAfter, so the next attempt
//     is not due before the window has passed and waiting spends one
//     attempt per send, not the backoff's many. Then it re-sends
//     the identical bytes without tags. Moebooru's unique index on the
//     stored MD5 makes that re-send identify the post: 200 (created now) or
//     423 (it already exists); a tagless duplicate leaves the existing
//     post's tags unchanged, except that Moebooru assigns its default
//     tagme to a post that has no tags at all. Sends are bounded by ingestion.max_sends
//     (storage.ErrSendLimit: unresolved);
//  5. a first send records MarkSending, then uploads with no tags, rating
//     or source (B3 has no per-job metadata; Moebooru defaults apply);
//  6. verification reads the post (GetPosts) and its original
//     (OpenOriginal): a deleted, flagged or missing post, an MD5 of the
//     served bytes that differs from the reported MD5, or a size that
//     differs from the reported size is contradictory evidence:
//     unresolved. The post must also hold the submitted image
//     (booru_content_mismatch otherwise): a PNG must read back
//     byte-identical (SHA-256 equal to the upload's), and the post's
//     width/height must equal the staged image's (for JPEG also swapped,
//     EXIF orientations 5-8);
//  7. the Commit is the fenced CompleteStored transaction.
//
// Outcomes that may hide a created post are never reported as "not
// stored": they end uncertain (transient retry) and, on the step's last
// attempt, unresolved (permanent failure upload_unresolved, staging kept,
// operator reconcile required). The HTTP upload runs on a context detached
// from the handler's cancellation (job cancellation, lease loss, shutdown)
// and bounded by the upload timeout, so a body is never cut off mid-send;
// what follows a send (recording the outcome, verification) is likewise
// detached but bounded by the handler deadline, so a confirmed post is
// recorded even if the job is canceled meanwhile (CompleteStored then
// records the binding and the step ends canceled). No send starts after the
// handler context ended, and none after a refused (fenced) MarkSending:
// fenced store errors are returned unchanged so the runtime treats the
// attempt as stale.
//
// It never sends tags, never deletes or edits posts, and persists only
// fixed codes and messages (no secrets, URLs or staging paths).
package ingestion

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// AssetReader reads an asset revision (implemented by
// postgres.AssetStore.GetRevision).
type AssetReader interface {
	GetRevision(ctx context.Context, assetID string, revision int) (jobs.Asset, error)
}

// Input returns the verified bytes of an asset revision's content from the
// staging root, read-only. Errors wrap jobs.ErrInputMismatch,
// jobs.ErrInputTooLarge, jobs.ErrInputUnavailable, jobs.ErrNotFound or
// jobs.ErrInvalidArgument.
type Input interface {
	Read(ctx context.Context, c jobs.AssetContent) ([]byte, error)
}

// Gate is the upload security gate (security.Gate): it decides about the
// complete bytes of the subject for the attempt l and records the verdict
// as a fenced checkpoint. Only uploadsec.StatePassed clears the bytes.
type Gate interface {
	Clear(ctx context.Context, l jobs.Lease, sub uploadsec.Subject, data []byte) (uploadsec.Verdict, error)
}

// Error codes recorded by this handler (step error codes, operation codes
// and unresolved reasons).
const (
	CodePlanUnsupported   = "plan_unsupported"
	CodeSourceUnsupported = "input_source_unsupported"
	CodeFormatUnsupported = "input_format_unsupported"
	CodeInputNotFound     = "input_not_found"
	CodeInputUnavailable  = "input_unavailable"
	CodeInputMismatch     = "input_content_mismatch"
	CodeInputTooLarge     = "input_too_large"
	CodeInputInvalid      = "input_invalid"
	CodeStoreUnavailable  = "store_unavailable"

	// Booru outcomes.
	CodeUploaded       = "booru_uploaded"
	CodeDuplicate      = "booru_duplicate"
	CodeReconciled     = "booru_reconciled"
	CodeUncertain      = "booru_uncertain"
	CodeUnavailable    = "booru_unavailable"
	CodeThrottled      = "booru_throttled"
	CodeInvalid        = "booru_invalid"
	CodeUnauthorized   = "booru_unauthorized"
	CodeTooLarge       = "booru_too_large"
	CodeReconcileWait  = "booru_reconcile_wait"
	CodeSendSkipped    = "booru_send_skipped"
	CodeSendLimit      = "booru_send_limit"
	CodeLookupConflict = "booru_lookup_conflict"
	CodePostMissing    = "booru_post_missing"
	CodePostDeleted    = "booru_post_deleted"
	CodePostFlagged    = "booru_post_flagged"
	CodeMD5Mismatch    = "booru_md5_mismatch"
	CodeSizeMismatch   = "booru_size_mismatch"
	// CodeContentMismatch: the identified post's content does not match the
	// submitted image (a PNG whose stored bytes differ — Moebooru stores
	// PNG byte-identical — or dimensions that differ from the staged
	// image's).
	CodeContentMismatch = "booru_content_mismatch"
	// A duplicate or ambiguous response with changed bytes does not establish
	// that the original input was stored independently. Keep it for reconciliation.
	CodeNormalizationConflict = "booru_normalization_conflict"
	CodeOriginalInvalid = "booru_original_unverifiable"
	CodeAttemptsSpent   = "attempts_exhausted"
	// CodeSecurityMismatch: the bytes read do not match the subject the
	// gate was asked about (never expected; the input port verifies them).
	CodeSecurityMismatch = "security_content_mismatch"

	// reconcileWaitSlack is added to the remaining reconcile wait so the
	// next attempt is due just after the window rather than just before it
	// (clock granularity and the store's own clock_timestamp()).
	reconcileWaitSlack = time.Second

	// CodeUnresolved is the step error code of an unresolved storage.
	CodeUnresolved = "upload_unresolved"
)

// Options configures a Handler.
type Options struct {
	// VisibilityWindow is ingestion.visibility_window: after an uncertain
	// send the handler only reconciles by lookup until UploadTimeout +
	// VisibilityWindow after the last send (the send may still be in
	// flight for up to UploadTimeout).
	VisibilityWindow time.Duration
	// MaxSends is ingestion.max_sends (sends of one operation across all
	// attempts).
	MaxSends int
	// UploadTimeout bounds the detached upload (booru.http.upload_timeout;
	// the adapter applies the same bound itself). It is also part of the
	// re-send wait (see VisibilityWindow).
	UploadTimeout time.Duration
	// Gate is the upload security gate (required): no byte reaches the
	// Booru unless it cleared them.
	Gate Gate
	// Now is the clock compared with Operation.LastSendAt (default
	// time.Now).
	Now    func() time.Time
	Logger *slog.Logger
}

// Handler is the ingestion step handler.
type Handler struct {
	assets AssetReader
	input  Input
	store  storage.Store
	client booru.Client
	opts   Options
	log    *slog.Logger
}

// New returns a Handler.
func New(assets AssetReader, input Input, store storage.Store, client booru.Client, opts Options) (*Handler, error) {
	if assets == nil || input == nil || store == nil || client == nil {
		return nil, errors.New("ingestion: asset reader, input, store and booru client are required")
	}
	if client.Instance() == "" {
		return nil, errors.New("ingestion: booru client has no instance id")
	}
	if opts.Gate == nil {
		return nil, errors.New("ingestion: the upload security gate is required")
	}
	if opts.VisibilityWindow <= 0 || opts.MaxSends < 1 || opts.UploadTimeout <= 0 {
		return nil, errors.New("ingestion: visibility window, max sends and upload timeout must be positive")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Handler{assets: assets, input: input, store: store, client: client, opts: opts, log: log}, nil
}

// Step implements worker.Handler.
func (h *Handler) Step() string { return jobs.P1IngestionStep }

// Handle implements worker.Handler.
func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if !jobs.StoresPermanently(t.Job.PlanVersion) || t.Step.Name != jobs.P1IngestionStep {
		return nil, worker.Permanent(CodePlanUnsupported, "step is not the ingestion step of a storage plan", nil)
	}
	a, err := h.assets.GetRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	if errors.Is(err, jobs.ErrNotFound) {
		return nil, worker.Permanent(CodeInputNotFound, "bound asset revision does not exist", err)
	}
	if err != nil {
		return nil, storeErr("load asset revision", err)
	}
	if a.Lifecycle != jobs.AssetActive || a.RevisionLifecycle != jobs.RevisionActive || a.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset revision is %s/%s (generation %d, job bound to %d)",
			jobs.ErrInputInvalidated, a.Lifecycle, a.RevisionLifecycle, a.Generation, t.Job.AssetGeneration)
	}
	if a.Content.SourceType != jobs.SourceStagedUpload {
		return nil, worker.Permanent(CodeSourceUnsupported, "ingestion accepts only staged_upload inputs", nil)
	}
	data, err := h.input.Read(ctx, a.Content)
	if err != nil {
		return nil, inputErr(ctx, err)
	}
	log := t.Logger
	if log == nil {
		log = h.log
	}
	sub := uploadsec.Subject{AssetID: a.ID, Revision: a.Revision, Generation: a.Generation, SHA256: a.Content.SHA256, Size: a.Content.Size}
	info, err := media.DecodeHeader(data)
	if err != nil || (info.Format != media.PNG && info.Format != media.JPEG) {
		// Not even a supported header: the gate still records its verdict
		// (and a malware detection as such) before the step fails.
		if gerr := h.clear(ctx, t.Lease, sub, data, log); gerr != nil {
			return canceledAtCheckpoint(nil, gerr)
		}
		return nil, worker.Permanent(CodeFormatUnsupported, "input is not a valid PNG or JPEG image", err)
	}
	sum := md5.Sum(data)
	at := &attempt{
		h: h, lease: t.Lease, data: data, format: info.Format, width: info.Width, height: info.Height,
		md5:  hex.EncodeToString(sum[:]),
		last: t.Step.MaxAttempts > 0 && t.Lease.Attempt >= t.Step.MaxAttempts,
		log:  log.With("booru_instance", string(h.client.Instance())),
		in: storage.Input{AssetID: a.ID, AssetRevision: a.Revision, Instance: h.client.Instance(),
			UploadSHA256: a.Content.SHA256, UploadSize: a.Content.Size, MediaType: info.Format.MediaType()},
	}
	op, rec, err := h.store.Open(ctx, t.Lease, at.in)
	if err != nil {
		return canceledAtCheckpoint(nil, storeErr("open upload operation", err))
	}
	at.op = op
	if needsClearance(op, rec) {
		if err := h.clear(ctx, t.Lease, sub, data, at.log); err != nil {
			return canceledAtCheckpoint(nil, err)
		}
	}
	return canceledAtCheckpoint(at.run(ctx, rec))
}

// needsClearance reports whether the attempt may still send: everything
// except an already stored revision, an operation whose post is known
// (only verified, never sent again) and an unresolved operation (fails).
func needsClearance(op storage.Operation, rec storage.Record) bool {
	if rec.State == storage.StateStored {
		return false
	}
	switch op.State {
	case storage.OpUploaded, storage.OpVerified, storage.OpUnresolved:
		return false
	}
	return true
}

// Retry delays of blocked security states (the scanner or validator must
// recover or signatures must update first).
const (
	blockedScanRetry      = time.Minute
	blockedSignatureRetry = 10 * time.Minute
)

// clear runs the security gate on data and maps its verdict.
func (h *Handler) clear(ctx context.Context, l jobs.Lease, sub uploadsec.Subject, data []byte, log *slog.Logger) error {
	v, err := h.opts.Gate.Clear(ctx, l, sub, data)
	switch {
	case err != nil && ctx.Err() != nil:
		return ctx.Err()
	case err != nil && errors.Is(err, jobs.ErrInvalidArgument):
		return worker.Permanent(CodeSecurityMismatch, "security verdict could not be bound to the input", err)
	case err != nil && errors.Is(err, uploadsec.ErrContentMismatch):
		return &worker.Failure{Failure: jobs.Failure{Category: jobs.CategoryPermanent, Code: CodeSecurityMismatch,
			Message: "the input bytes do not match the security subject", Class: jobs.ClassDataIntegrity}, Err: err}
	case err != nil:
		return storeErr("record security verdict", err)
	}
	log.Info("security gate", "verdict_id", v.ID, "state", v.State, "code", v.Code)
	switch {
	case v.State == uploadsec.StatePassed:
		if v.SHA256 != sha256.Sum256(data) {
			return worker.Permanent(CodeSecurityMismatch, "the cleared digest does not match the input", nil)
		}
		return nil
	case v.State.Rejected():
		return &worker.Failure{Failure: jobs.Failure{Category: jobs.CategoryPermanent, Code: string(v.State),
			Message: v.State.Message(), Class: v.State.Class()}}
	}
	after := blockedScanRetry
	if v.State == uploadsec.StateBlockedSignaturesStale {
		after = blockedSignatureRetry
	}
	return &worker.Failure{Failure: jobs.Failure{Category: jobs.CategoryTransient, Code: string(v.State),
		Message: v.State.Message(), Class: jobs.ClassTransient}, RetryAfter: after}
}

// canceledAtCheckpoint turns a cancellation committed by a fenced
// checkpoint (the store finished the step canceled, e.g. MarkSending before
// a send) into a Commit that reports it, so the runtime acknowledges the
// delivery as canceled instead of recording a failure on a finished step.
func canceledAtCheckpoint(c worker.Commit, err error) (worker.Commit, error) {
	if err != nil && errors.Is(err, jobs.ErrCanceled) {
		return func(context.Context, jobs.Lease) error { return err }, nil
	}
	return c, err
}

// attempt is the state of one Handle call.
type attempt struct {
	h      *Handler
	lease  jobs.Lease
	in     storage.Input
	data   []byte
	format media.Format
	// width and height are parsed from the staged bytes (media header).
	width, height int
	md5           string
	// last is true on the step's last attempt: an outcome that may hide a
	// created post becomes unresolved instead of a retry.
	last bool
	op   storage.Operation
	exact *storage.ExactCandidate
	log  *slog.Logger
}

func (a *attempt) run(ctx context.Context, rec storage.Record) (worker.Commit, error) {
	switch {
	case rec.State == storage.StateStored && rec.PostID > 0 && rec.StoredSHA256 != nil && rec.StoredSize != nil:
		return a.replay(rec), nil
	case a.op.State == storage.OpVerified || a.op.State == storage.OpUploaded:
		if a.op.PostID <= 0 {
			return nil, a.unresolved(ctx, CodePostMissing, "upload operation has no post id", nil)
		}
		// The post is known from an earlier attempt (whose commit did not
		// happen): verify and bind it, never send again. How it was first
		// identified is the operation's provenance (kept by the store).
		return a.verify(ctx, a.op.PostID, storage.ProvenanceReconciled)
	case a.op.State == storage.OpUnresolved:
		// Only an operator reconcile (which resets the operation) may
		// continue an unresolved upload.
		return nil, worker.Permanent(CodeUnresolved, "storage is unresolved; operator reconcile required", storage.ErrReconcileRequired)
	case a.op.State == storage.OpSending || a.op.State == storage.OpUncertain:
		return a.reconcile(ctx)
	default: // pending; failed (only reached again through an explicit retry: nothing was created)
		if resolver,ok:=a.h.store.(storage.ExactResolver);ok {
			candidate,err:=resolver.ClaimExact(ctx,a.lease,a.op.ID)
			if err!=nil{return nil,storeErr("claim upload identity",err)}
			if candidate!=nil && a.op.SendCount==0 {
				a.exact=candidate
				return a.verify(ctx,candidate.PostID,storage.ProvenanceDuplicate)
			}
		}
		return a.send(ctx, false)
	}
}

// replay completes an already stored revision with the recorded content.
func (a *attempt) replay(rec storage.Record) worker.Commit {
	c := storage.StoredContent{PostID: rec.PostID, Provenance: rec.Provenance, StoredSHA256: *rec.StoredSHA256,
		StoredSize: *rec.StoredSize, BooruMD5: rec.BooruMD5}
	a.log.Info("storage already recorded; completing the step again", "post_id", rec.PostID)
	return a.commit(c)
}

func (a *attempt) commit(c storage.StoredContent) worker.Commit {
	opID := a.op.ID
	return func(ctx context.Context, l jobs.Lease) error {
		var r storage.Record
		var err error
		if a.exact!=nil {
			r,err=a.h.store.(storage.ExactResolver).CompleteExactReuse(ctx,l,opID,c,*a.exact)
		}else{r,err=a.h.store.CompleteStored(ctx,l,opID,c)}
		if err != nil {
			return err
		}
		a.log.Info("storage committed", "post_id", c.PostID, "provenance", c.Provenance,
			"transformed", r.Transformed != nil && *r.Transformed)
		return nil
	}
}

// reconcile handles an operation that may have sent before.
func (a *attempt) reconcile(ctx context.Context) (worker.Commit, error) {
	posts, err := a.h.client.FindByMD5(ctx, a.md5)
	if err != nil {
		return nil, a.booruReadErr(ctx, "lookup", err)
	}
	switch len(posts) {
	case 0:
	case 1:
		p := posts[0]
		if p.ID <= 0 || p.MD5 != a.md5 {
			return nil, a.unresolved(ctx, CodeLookupConflict, "lookup by digest returned a different post", nil)
		}
		if err := a.observe(ctx, storage.Observation{State: storage.OpUploaded, PostID: p.ID,
			Provenance: storage.ProvenanceReconciled, Code: CodeReconciled}); err != nil {
			return nil, err
		}
		a.log.Info("upload reconciled by lookup", "post_id", p.ID)
		return a.verify(ctx, p.ID, storage.ProvenanceReconciled)
	default:
		return nil, a.unresolved(ctx, CodeLookupConflict, "lookup by digest returned several posts", nil)
	}
	if ls := a.op.LastSendAt; ls != nil {
		// The earlier send may still be in flight for up to the upload
		// timeout, and a post it creates becomes visible only after that:
		// no re-send before last_send_at + upload_timeout + visibility_window.
		if wait := a.h.opts.UploadTimeout + a.h.opts.VisibilityWindow - a.h.opts.Now().Sub(*ls); wait > 0 {
			wait += reconcileWaitSlack
			a.log.Info("earlier send not visible yet; waiting before any re-send", "retry_after", wait)
			return nil, a.retryAfter(ctx, CodeReconcileWait, "waiting for an earlier send to become visible", wait, nil)
		}
	}
	return a.send(ctx, true)
}

// send records a send, uploads the identical bytes without tags and
// handles the outcome. resend marks a re-send after an earlier send whose
// outcome is unknown.
func (a *attempt) send(ctx context.Context, resend bool) (worker.Commit, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	op, err := a.h.store.MarkSending(ctx, a.lease, a.op.ID, a.h.opts.MaxSends)
	if errors.Is(err, storage.ErrSendLimit) {
		return nil, a.unresolved(ctx, CodeSendLimit, "the upload reached its send limit without an identified post", nil)
	}
	if err != nil {
		return nil, storeErr("record send", err)
	}
	a.op = op
	pctx, cancel := detach(ctx)
	defer cancel()
	if ctx.Err() != nil {
		// Stopped between the checkpoint and the request: nothing was sent
		// by this attempt.
		st := storage.OpPending
		if resend {
			st = storage.OpUncertain
		}
		if err := a.observe(pctx, storage.Observation{State: st, Code: CodeSendSkipped}); err != nil {
			return nil, err
		}
		return nil, ctx.Err()
	}

	// The request runs detached from cancellation: a body is never cut off
	// mid-send (that would only turn a clean outcome into an uncertain
	// one). It is bounded by the upload timeout; lease renewal continues
	// while the handler runs.
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), a.h.opts.UploadTimeout)
	res, uerr := a.h.client.Upload(sctx, booru.UploadRequest{Body: bytes.NewReader(a.data), Size: int64(len(a.data)),
		Filename: "upload." + a.format.Extension()})
	scancel()

	switch {
	case uerr == nil:
		prov, code := storage.ProvenanceCreated, CodeUploaded
		if res.Duplicate {
			prov, code = storage.ProvenanceDuplicate, CodeDuplicate
		}
		if resend {
			prov = storage.ProvenanceReconciled
		}
		if err := a.observe(pctx, storage.Observation{State: storage.OpUploaded, PostID: res.PostID, Provenance: prov,
			Code: code, Evidence: evidence("ok", resend, res.Duplicate)}); err != nil {
			return nil, err
		}
		a.log.Info("upload answered", "post_id", res.PostID, "duplicate", res.Duplicate, "resend", resend,
			"send_count", a.op.SendCount)
		return a.verify(pctx, res.PostID, prov)
	case errors.Is(uerr, booru.ErrUnavailable), errors.Is(uerr, booru.ErrThrottled):
		// Nothing was created by this request. A re-send leaves the earlier
		// send uncertain.
		code := CodeUnavailable
		if errors.Is(uerr, booru.ErrThrottled) {
			code = CodeThrottled
		}
		st := storage.OpPending
		if resend {
			st = storage.OpUncertain
		}
		if err := a.observe(pctx, storage.Observation{State: st, Code: code, Evidence: evidence(code, resend, false)}); err != nil {
			return nil, err
		}
		return nil, a.retry(pctx, code, "the Booru did not accept the upload; nothing was created", uerr)
	case errors.Is(uerr, booru.ErrInvalidInput), errors.Is(uerr, booru.ErrUnauthorized), errors.Is(uerr, booru.ErrTooLarge):
		code, msg := CodeInvalid, "the Booru rejected the image"
		switch {
		case errors.Is(uerr, booru.ErrUnauthorized):
			code, msg = CodeUnauthorized, "the Booru rejected the service credentials"
		case errors.Is(uerr, booru.ErrTooLarge):
			code, msg = CodeTooLarge, "the image exceeds the Booru upload limit"
		}
		if resend {
			// This request created nothing, but the earlier send's outcome
			// is still unknown.
			return nil, a.unresolved(pctx, code, msg+" on a re-send after an uncertain send", uerr)
		}
		if err := a.observe(pctx, storage.Observation{State: storage.OpFailed, Code: code, Evidence: evidence(code, false, false)}); err != nil {
			return nil, err
		}
		return nil, worker.Permanent(code, msg+"; nothing was stored", uerr)
	default:
		// ErrUncertain, and any unexpected class: the post may exist now or
		// appear later.
		if err := a.observe(pctx, storage.Observation{State: storage.OpUncertain, Code: CodeUncertain,
			Evidence: evidence("uncertain", resend, false)}); err != nil {
			return nil, err
		}
		a.log.Warn("upload outcome uncertain", "send_count", a.op.SendCount, "error", uerr)
		return nil, a.retry(pctx, CodeUncertain, "the upload outcome is unknown; it is reconciled before any re-send", uerr)
	}
}

// verify reads the post and its original back and returns the Commit.
func (a *attempt) verify(ctx context.Context, postID int64, prov storage.Provenance) (worker.Commit, error) {
	posts, err := a.h.client.GetPosts(ctx, []int64{postID})
	if err != nil {
		return nil, a.booruReadErr(ctx, "read post", err)
	}
	var p booru.Post
	for _, q := range posts {
		if q.ID == postID {
			p = q
		}
	}
	switch {
	case p.ID == 0:
		return nil, a.unresolved(ctx, CodePostMissing, "the identified post does not exist", nil)
	case p.Status == booru.PostDeleted:
		return nil, a.unresolved(ctx, CodePostDeleted, "the identified post is deleted", nil)
	case p.Status == booru.PostFlagged:
		return nil, a.unresolved(ctx, CodePostFlagged, "the identified post is flagged for deletion", nil)
	case p.Status != booru.PostActive && p.Status != booru.PostPending:
		return nil, a.unresolved(ctx, CodeOriginalInvalid, "the identified post has an unknown status", nil)
	}
	rc, err := a.h.client.OpenOriginal(ctx, p)
	if err != nil {
		return nil, a.booruReadErr(ctx, "read original", err)
	}
	sh, mh := sha256.New(), md5.New()
	n, err := io.Copy(io.MultiWriter(sh, mh), rc)
	_ = rc.Close()
	if err != nil {
		return nil, a.booruReadErr(ctx, "read original", err)
	}
	got := hex.EncodeToString(mh.Sum(nil))
	switch {
	case got != p.MD5:
		return nil, a.unresolved(ctx, CodeMD5Mismatch, "the served original does not match the digest the Booru reports", nil)
	case p.FileSize > 0 && n != p.FileSize:
		return nil, a.unresolved(ctx, CodeSizeMismatch, "the served original does not match the size the Booru reports", nil)
	case n <= 0:
		return nil, a.unresolved(ctx, CodeOriginalInvalid, "the served original is empty", nil)
	}
	c := storage.StoredContent{PostID: p.ID, Provenance: prov, StoredSize: n, BooruMD5: got, PostStatus: p.Status}
	copy(c.StoredSHA256[:], sh.Sum(nil))
	if a.exact!=nil && (c.StoredSHA256!=a.in.UploadSHA256 || c.StoredSize!=a.in.UploadSize) {
		return nil,a.unresolved(ctx,CodeContentMismatch,"the reusable original no longer matches the submitted bytes",nil)
	}
	// The post must hold the submitted image, not merely some image:
	// Moebooru stores PNG byte-identical (verified live at the pinned
	// revision), so a PNG must read back with the upload's SHA-256; a JPEG
	// may be rewritten (metadata stripped) but keeps its pixel dimensions —
	// Moebooru reports them swapped for EXIF orientations 5-8.
	if a.format == media.PNG && c.StoredSHA256 != a.in.UploadSHA256 {
		return nil, a.unresolved(ctx, CodeContentMismatch, "the stored PNG differs from the submitted bytes", nil)
	}
	// Only an observed new-post response permits the existing transformed
	// JPEG path. A duplicate or ambiguous lookup/resend cannot prove that
	// the original input was preserved merely by matching dimensions/MD5.
	// The observation code survives a crash before the storage commit.
	if c.StoredSHA256 != a.in.UploadSHA256 && prov != storage.ProvenanceCreated && a.op.ErrorCode != CodeUploaded {
		return nil, a.unresolved(ctx, CodeNormalizationConflict, "the existing post differs from the submitted bytes; independent preservation is unverified", nil)
	}
	if !a.dimensionsMatch(p.Width, p.Height) {
		return nil, a.unresolved(ctx, CodeContentMismatch, "the identified post's dimensions differ from the submitted image", nil)
	}
	a.log.Info("stored original verified", "post_id", p.ID, "post_status", p.Status,
		"transformed", c.StoredSHA256 != a.in.UploadSHA256)
	return a.commit(c), nil
}

// dimensionsMatch reports whether a post's reported dimensions fit the
// staged image: equal, or for JPEG also swapped (EXIF orientation).
func (a *attempt) dimensionsMatch(w, h int) bool {
	if w == a.width && h == a.height {
		return true
	}
	return a.format == media.JPEG && w == a.height && h == a.width
}

// booruReadErr classifies a lookup or verification read error. Unavailable
// and throttled reads retry; anything that contradicts or prevents
// verification of an identified post is unresolved.
func (a *attempt) booruReadErr(ctx context.Context, op string, err error) error {
	switch {
	case errors.Is(err, booru.ErrUnavailable) || errors.Is(err, booru.ErrThrottled):
		if ctx.Err() != nil {
			return ctx.Err()
		}
		code := CodeUnavailable
		if errors.Is(err, booru.ErrThrottled) {
			code = CodeThrottled
		}
		return a.retry(ctx, code, "the Booru "+op+" failed", err)
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, booru.ErrUnauthorized):
		return a.unresolved(ctx, CodeUnauthorized, "the Booru rejected the service credentials during "+op, err)
	case errors.Is(err, booru.ErrNotFound):
		return a.unresolved(ctx, CodePostMissing, "the Booru reported the post or original missing during "+op, err)
	case errors.Is(err, booru.ErrTooLarge):
		return a.unresolved(ctx, CodeOriginalInvalid, "the stored original exceeds the read limit", err)
	}
	return a.unresolved(ctx, CodeOriginalInvalid, "the Booru "+op+" returned an unusable response", err)
}

// retry returns a transient failure, or on the last attempt — when a send
// may have happened — marks the storage unresolved.
func (a *attempt) retry(ctx context.Context, code, msg string, err error) error {
	return a.retryAfter(ctx, code, msg, 0, err)
}

// retryAfter is retry with a minimum delay before the next attempt
// (worker.TransientAfter); after <= 0 means the runtime's backoff alone.
func (a *attempt) retryAfter(ctx context.Context, code, msg string, after time.Duration, err error) error {
	if a.last && a.mayHaveSent() {
		return a.unresolved(ctx, CodeAttemptsSpent, "attempts exhausted while "+code, err)
	}
	return worker.TransientAfter(code, msg, after, err)
}

// mayHaveSent reports whether the operation's state leaves a possibly
// created post.
func (a *attempt) mayHaveSent() bool {
	switch a.op.State {
	case storage.OpSending, storage.OpUncertain, storage.OpUploaded, storage.OpUnresolved:
		return true
	}
	return false
}

// unresolved records the unresolved storage and returns the permanent step
// failure. reason is safe text; err is only logged.
func (a *attempt) unresolved(ctx context.Context, code, reason string, err error) error {
	ev, _ := json.Marshal(map[string]any{"code": code, "send_count": a.op.SendCount, "op_state": a.op.State})
	if serr := a.h.store.Unresolved(ctx, a.lease, a.op.ID, code, reason, ev); serr != nil {
		return storeErr("record unresolved storage", serr)
	}
	a.log.Warn("storage unresolved", "reason_code", code, "send_count", a.op.SendCount, "error", err)
	return worker.Permanent(CodeUnresolved, "storage outcome could not be established ("+code+"); operator reconcile required", err)
}

// observe records evidence and keeps the returned operation. OpPending
// ("the recorded send never left") is a requested contract extension; a
// store that rejects it as invalid gets the conservative OpUncertain
// instead (the next attempt then reconciles before it sends again).
func (a *attempt) observe(ctx context.Context, o storage.Observation) error {
	op, err := a.h.store.Observe(ctx, a.lease, a.op.ID, o)
	if err != nil && o.State == storage.OpPending && errors.Is(err, jobs.ErrInvalidArgument) {
		o.State = storage.OpUncertain
		op, err = a.h.store.Observe(ctx, a.lease, a.op.ID, o)
	}
	if err != nil {
		return storeErr("record upload outcome", err)
	}
	a.op = op
	return nil
}

// evidence is the bounded, secret-free evidence of an observation.
func evidence(class string, resend, duplicate bool) json.RawMessage {
	b, _ := json.Marshal(map[string]any{"class": class, "resend": resend, "duplicate": duplicate})
	return b
}

// detach returns a context that ignores the parent's cancellation but keeps
// its deadline (the handler timeout).
func detach(ctx context.Context) (context.Context, context.CancelFunc) {
	d := context.WithoutCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		return context.WithDeadline(d, dl)
	}
	return context.WithCancel(d)
}

// storeErr classifies a store error. Fenced, stale and lost-lease errors
// are returned unchanged: the attempt no longer owns the step and the
// runtime records nothing for it (its own fenced calls are refused too).
// Invalidated input and committed cancellation are returned unchanged as
// well (see canceledAtCheckpoint); a refused unresolved operation is the
// permanent upload_unresolved failure. Others are transient.
func storeErr(op string, err error) error {
	switch {
	case errors.Is(err,storage.ErrExactBusy):
		return worker.TransientAfter("exact_upload_wait","another upload with this identity is still being resolved",30*time.Second,err)
	case errors.Is(err, jobs.ErrFenced), errors.Is(err, jobs.ErrStaleDispatch), errors.Is(err, jobs.ErrLeaseLost),
		errors.Is(err, jobs.ErrInputInvalidated), errors.Is(err, jobs.ErrCanceled), errors.Is(err, context.Canceled):
		return fmt.Errorf("ingestion: %s: %w", op, err)
	case errors.Is(err, storage.ErrReconcileRequired):
		return worker.Permanent(CodeUnresolved, "storage is unresolved; operator reconcile required", err)
	}
	return worker.Transient(CodeStoreUnavailable, op+" failed", err)
}

// inputErr classifies input adapter errors (see the embedding module).
func inputErr(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, jobs.ErrInputMismatch):
		return worker.Permanent(CodeInputMismatch, "input does not match the registered size and SHA-256", jobs.ErrInputMismatch)
	case errors.Is(err, jobs.ErrInputTooLarge):
		return worker.Permanent(CodeInputTooLarge, "input exceeds the worker's size bound", jobs.ErrInputTooLarge)
	case errors.Is(err, jobs.ErrInputUnavailable):
		return worker.Permanent(CodeInputUnavailable, "no staging root is configured for the input", jobs.ErrInputUnavailable)
	case errors.Is(err, jobs.ErrInvalidArgument):
		return worker.Permanent(CodeInputInvalid, "input reference is not a readable regular file", jobs.ErrInvalidArgument)
	case errors.Is(err, jobs.ErrNotFound):
		return worker.Transient(CodeInputUnavailable, "input file is not available", jobs.ErrNotFound)
	}
	return worker.Transient(CodeInputUnavailable, "input could not be read", errors.New("input read failed"))
}
