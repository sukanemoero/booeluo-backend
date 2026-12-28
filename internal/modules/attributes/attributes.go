// Package attributes is the attributes step feature module (plan
// p2-semantic-v1, worker-attributes): the worker runtime Handler that measures
// objective image attributes of the VERIFIED STORED revision, never of the
// submitted bytes.
//
// Per attempt it:
//
//  1. checks the plan and step, and reads the revision's verified storage
//     binding (Store.Target: stored state, stored SHA-256 and size, post);
//  2. reads the post and its original back through the Booru API (reads
//     only) and requires the served bytes to hash to the recorded stored
//     SHA-256 and size (a different original is a data-integrity failure,
//     never measured);
//  3. measures them in the isolated decoder child (imagebox: EXIF
//     orientation, exact reduced aspect ratio, linear-luminance brightness
//     statistics with visible-pixel alpha weighting, transparency) and
//     validates the measurement again in this process;
//  4. classifies it under the versioned provisional policy (bounded
//     categories + technical tag proposals; no Booru writeback);
//  5. optionally renders the configured preprocessing derivatives (e.g.
//     whole-jpeg-1536.v1) in the child and writes their bytes to the
//     content-addressed artifact store;
//  6. commits measurement, classification, profiles and artifacts and
//     succeeds the step in one fenced transaction (Store.Complete).
//
// Measurement and classification are idempotent on their identity; a
// replayed attempt converges on the first committed rows.
package attributes

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Port types (internal/core/attributes).
type (
	Target    = coreattr.Target
	Result    = coreattr.Result
	Committed = coreattr.Committed
	Store     = coreattr.StepStore
)

// ErrNotStored: the revision has no verified stored binding.
var ErrNotStored = coreattr.ErrNotStored

// Booru reads posts and originals.
type Booru interface {
	Instance() booru.InstanceID
	GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error)
	OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error)
}

// Decoder runs bounded decodes in the isolated child (imagebox.Runner).
type Decoder interface {
	Measure(ctx context.Context, data []byte) (imagebox.Response, error)
	Derive(ctx context.Context, data []byte, profiles []content.PreprocessProfile, regions map[string]content.Rect) (imagebox.Response, error)
}

// ArtifactWriter stores derivative bytes (artifactfs.Store).
type ArtifactWriter interface {
	Put(data []byte, mediaType string) (string, error)
}

// Error codes.
const (
	CodePlanUnsupported    = "plan_unsupported"
	CodeNotStored          = "revision_not_stored"
	CodeStoreUnavailable   = "store_unavailable"
	CodeBooruUnavailable   = "booru_unavailable"
	CodePostMissing        = "booru_post_missing"
	CodeStoredMismatch     = "stored_content_mismatch"
	CodeDecoderUnavailable = "decoder_unavailable"
	CodeDecodeLimit        = "decode_limit"
	CodeUndecodable        = "stored_content_undecodable"
	CodeInvalidMeasure     = "measurement_invalid"
	CodeArtifactWrite      = "artifact_write_failed"
)

// Options configures a Handler.
type Options struct {
	Policy Policy
	// Profiles are rendered when Artifacts is set (empty: none).
	Profiles []content.PreprocessProfile
	// SelectProfiles resolves the immutable job's image input recipe.
	SelectProfiles func(context.Context, jobs.Job) ([]content.PreprocessProfile, error)
	// Artifacts stores derivative bytes (nil: no derivatives).
	Artifacts ArtifactWriter
	// ReadNative reads the exact Core original for this admitted job.
	ReadNative func(context.Context,jobs.Job,Target)([]byte,error)
	// MaxInputBytes bounds the original read back.
	MaxInputBytes int64
	Logger        *slog.Logger
}

// Handler is the attributes step handler.
type Handler struct {
	store  Store
	client Booru
	dec    Decoder
	opts   Options
	log    *slog.Logger
}

// New returns a Handler.
func New(store Store, client Booru, dec Decoder, o Options) (*Handler, error) {
	if store == nil || (client == nil && o.ReadNative==nil) || dec == nil {
		return nil, errors.New("attributes: store, original reader and decoder are required")
	}
	if err := o.Policy.Validate(); err != nil {
		return nil, err
	}
	if o.MaxInputBytes < 1 {
		return nil, errors.New("attributes: max input bytes must be positive")
	}
	for _, p := range o.Profiles {
		if err := p.Validate(); err != nil {
			return nil, err
		}
	}
	if (len(o.Profiles) > 0 || o.SelectProfiles != nil) && o.Artifacts == nil {
		return nil, errors.New("attributes: profiles need an artifact store")
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Handler{store: store, client: client, dec: dec, opts: o, log: o.Logger}, nil
}

// Step implements worker.Handler.
func (h *Handler) Step() string { return jobs.P2AttributesStep }

func failure(cat jobs.ErrorCategory, class jobs.FailureClass, code, msg string, err error) error {
	return &worker.Failure{Failure: jobs.Failure{Category: cat, Code: code, Message: msg, Class: class}, Err: err}
}

// Handle implements worker.Handler.
func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if !jobs.MeasuresAttributes(t.Job.PlanVersion) || t.Step.Name != jobs.P2AttributesStep {
		return nil, worker.Permanent(CodePlanUnsupported, "step is not the attributes step of an attributes plan", nil)
	}
	log := t.Logger
	if log == nil {
		log = h.log
	}
	tgt, err := h.store.Target(ctx, t.Lease)
	switch {
	case errors.Is(err, ErrNotStored):
		return nil, failure(jobs.CategoryPermanent, jobs.ClassInvalidInput, CodeNotStored, "the revision has no verified stored original", err)
	case err != nil:
		return canceled(nil, storeErr("read stored binding", err))
	}
	var data []byte
	if tgt.Native {
		if h.opts.ReadNative==nil{return nil,worker.Permanent("native_reader_unavailable","native Core media reader is not configured",nil)}
		if tgt.StoredSize>h.opts.MaxInputBytes{return nil,worker.Permanent(CodeDecodeLimit,"native original exceeds configured limit",nil)}
		data,err=h.opts.ReadNative(ctx,t.Job,tgt)
		if err!=nil{
			if errors.Is(err,jobs.ErrInputInvalidated)||errors.Is(err,context.Canceled){return nil,err}
			if errors.Is(err,jobs.ErrInputMismatch)||errors.Is(err,jobs.ErrInputTooLarge){return nil,worker.Permanent(CodeStoredMismatch,"native original does not match its pin",err)}
			return nil,worker.Transient("native_original_unavailable","Core native original read failed",err)
		}
		if int64(len(data))!=tgt.StoredSize||sha256.Sum256(data)!=tgt.Ref.StoredSHA256{
			return nil,worker.Permanent(CodeStoredMismatch,"native original does not match its pin",nil)
		}
	} else {
		if h.client==nil{return nil,worker.Permanent("legacy_reader_unavailable","legacy Booru original reader is disabled",nil)}
		if tgt.Instance != h.client.Instance() {
			return nil, failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodePostMissing, "the stored binding names another Booru instance", nil)
		}
		data,err=h.readStored(ctx,tgt)
		if err!=nil{return nil,err}
	}
	resp, err := h.dec.Measure(ctx, data)
	if err != nil {
		return nil, decodeErr(ctx, err)
	}
	if resp.Problem != nil || resp.Measurement == nil {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassInvalidInput, CodeUndecodable,
			"the stored original could not be decoded under the decoder limits", problemErr(resp))
	}
	m := *resp.Measurement
	m.Source, m.ID = tgt.Ref, ""
	if err := m.Validate(); err != nil {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodeInvalidMeasure, "the measurement is inconsistent", err)
	}
	cls, err := Classify(m, "", h.opts.Policy)
	if err != nil {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassInvalidInput, CodeInvalidMeasure, "the measurement cannot be classified", err)
	}
	res := Result{Measurement: m, Classification: cls, Fingerprint:resp.Fingerprint}
	profiles := h.opts.Profiles
	if h.opts.SelectProfiles != nil {
		profiles, err = h.opts.SelectProfiles(ctx, t.Job)
		if err != nil {
			if errors.Is(err, jobs.ErrInvalidArgument) {
				return nil, worker.Permanent(CodePlanUnsupported, "invalid analysis preprocessing binding", err)
			}
			return nil, worker.Transient(CodeStoreUnavailable, "resolve analysis preprocessing binding", err)
		}
	}
	if h.opts.Artifacts != nil && len(profiles) > 0 {
		if res.Artifacts, err = h.derive(ctx, tgt.Ref, data, profiles); err != nil {
			return nil, err
		}
		res.Profiles = profiles
	}
	log.Info("attributes measured", "orientation", m.Orientation, "aspect", fmt.Sprintf("%d:%d", m.AspectNum, m.AspectDen),
		"brightness", cls.Brightness, "tags", cls.TechnicalTags, "artifacts", len(res.Artifacts))
	return func(ctx context.Context, l jobs.Lease) error {
		c, err := h.store.Complete(ctx, l, res)
		if err != nil {
			return err
		}
		log.Info("attributes committed", "measurement_id", c.MeasurementID, "created", c.Created)
		return nil
	}, nil
}

// readStored reads the post's original and verifies it is the recorded
// stored revision.
func (h *Handler) readStored(ctx context.Context, tgt Target) ([]byte, error) {
	posts, err := h.client.GetPosts(ctx, []int64{tgt.PostID})
	if err != nil {
		return nil, booruErr(ctx, err)
	}
	if len(posts) != 1 || posts[0].ID != tgt.PostID || posts[0].Status == booru.PostDeleted {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodePostMissing, "the stored post is missing or deleted", nil)
	}
	rc, err := h.client.OpenOriginal(ctx, posts[0])
	if err != nil {
		return nil, booruErr(ctx, err)
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, h.opts.MaxInputBytes+1))
	if err != nil {
		return nil, booruErr(ctx, err)
	}
	if int64(len(data)) != tgt.StoredSize || sha256.Sum256(data) != tgt.Ref.StoredSHA256 {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodeStoredMismatch,
			"the original served by the Booru is not the verified stored revision", nil)
	}
	return data, nil
}

func (h *Handler) derive(ctx context.Context, ref content.RevisionRef, data []byte, profiles []content.PreprocessProfile) ([]content.Artifact, error) {
	resp, err := h.dec.Derive(ctx, data, profiles, nil)
	if err != nil {
		return nil, decodeErr(ctx, err)
	}
	if resp.Problem != nil {
		return nil, failure(jobs.CategoryPermanent, jobs.ClassInvalidInput, CodeUndecodable, "derivatives could not be rendered", problemErr(resp))
	}
	out := make([]content.Artifact, 0, len(resp.Derivatives))
	for _, d := range resp.Derivatives {
		sref, err := h.opts.Artifacts.Put(d.Blob.Bytes, d.Blob.MediaType)
		if err != nil {
			return nil, failure(jobs.CategoryTransient, jobs.ClassResourcePressure, CodeArtifactWrite, "artifact storage write failed", err)
		}
		var sum [32]byte
		copy(sum[:], d.Blob.SHA256)
		a := content.Artifact{Source: ref, PreprocessProfile: d.ProfileID, RegionKey: d.RegionKey, Transform: d.Transform,
			MediaType: d.Blob.MediaType, SHA256: sum, Size: int64(len(d.Blob.Bytes)), StorageRef: sref}
		if err := a.Validate(); err != nil {
			return nil, failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodeInvalidMeasure, "derivative manifest is invalid", err)
		}
		out = append(out, a)
	}
	return out, nil
}

func canceled(c worker.Commit, err error) (worker.Commit, error) {
	if err != nil && errors.Is(err, jobs.ErrCanceled) {
		return func(context.Context, jobs.Lease) error { return err }, nil
	}
	return c, err
}

func storeErr(op string, err error) error {
	switch {
	case errors.Is(err, jobs.ErrFenced), errors.Is(err, jobs.ErrStaleDispatch), errors.Is(err, jobs.ErrLeaseLost),
		errors.Is(err, jobs.ErrInputInvalidated), errors.Is(err, jobs.ErrCanceled), errors.Is(err, context.Canceled):
		return fmt.Errorf("attributes: %s: %w", op, err)
	}
	return worker.Transient(CodeStoreUnavailable, op+" failed", err)
}

func booruErr(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, booru.ErrNotFound):
		return failure(jobs.CategoryPermanent, jobs.ClassDataIntegrity, CodePostMissing, "the stored post or original is missing", err)
	case errors.Is(err, booru.ErrUnauthorized):
		return failure(jobs.CategoryTransient, jobs.ClassTransient, CodeBooruUnavailable, "the Booru refused the read", err)
	}
	return failure(jobs.CategoryTransient, jobs.ClassTransient, CodeBooruUnavailable, "the Booru is unavailable", err)
}

func decodeErr(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, imagebox.ErrResourceLimit):
		return failure(jobs.CategoryPermanent, jobs.ClassInvalidInput, CodeDecodeLimit, "the stored original exceeds the decoder limits", err)
	}
	return failure(jobs.CategoryTransient, jobs.ClassTransient, CodeDecoderUnavailable, "the isolated decoder is unavailable", err)
}

// problemErr returns the child's problem as an error (nil when none).
func problemErr(r imagebox.Response) error {
	if r.Problem == nil {
		return errors.New("attributes: decoder returned no result")
	}
	return r.Problem
}
