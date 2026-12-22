// Package vision is the vision recognition step module (S2): one bounded,
// structured vision call per verified stored revision, persisted as
// source-aware observations (classification, caption, general tag
// candidates) with evidence links to the input derivative.
//
// Per attempt it:
//  1. checks the step is bound to the worker's pinned vision profile and
//     that the registered profile has the same fingerprint;
//  2. resolves the verified stored revision (content.RevisionReader) at
//     the job's generation;
//  3. reads the whole-image derivative (long side <= 1536) from the
//     preprocessing port and re-verifies its digest;
//  4. calls the recognizer through the campaign budget guard (reserve ->
//     record -> dispatch -> settle); a budget refusal never dispatches;
//  5. validates the structured output (done by the adapter) and builds
//     observations whose subject, artifact and source are bound by the
//     application, never by model output;
//  6. commits observations through one fenced transaction (Committer).
package vision

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// StepName is the plan step name this module executes (the plan constant
// itself is lead-owned).
const StepName = "vision"

// ObservationInput is one observation with its evidence links.
type ObservationInput struct {
	Observation evidence.Observation
	Links       []evidence.Link
}

// Committer commits all observations of an attempt and completes the
// step in one fenced transaction (implemented by the runtime/evidence
// adapters; a stale lease returns its fencing error unchanged).
type Committer interface {
	CompleteObservations(ctx context.Context, l jobs.Lease, obs []ObservationInput) error
}

// ProfileReader reads provider profiles (postgres.ProfileStore).
type ProfileReader interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// Recognizer is the provider adapter plus its request plan helpers
// (providers.Vision).
type Recognizer interface {
	provider.Recognizer
	Estimate(w, h int) string
}

// Options configures the handler.
type Options struct {
	Profile     jobs.Profile
	Revisions   content.RevisionReader
	Derivatives providerstep.DerivativeSource
	Profiles    ProfileReader
	Recognizer  Recognizer
	Guard       providerstep.Guard
	Commit      Committer
	// Transfer gates sending the derivative: the asset must carry an
	// active external transfer approval (S4). Required; a refusal fails
	// the step with transfer_not_approved before anything is reserved or
	// sent.
	Transfer transfer.Checker
	// Routing is recorded with each request (safe).
	Routing  any
	Upstream string
	Price    string
	Bounds   string
	Log      *slog.Logger
}

// Handler is the vision step handler (worker.Handler).
type Handler struct{ o Options }

// New validates opts.
func New(o Options) (*Handler, error) {
	if err := o.Profile.Validate(); err != nil {
		return nil, err
	}
	if o.Profile.Capability != jobs.CapabilityVision {
		return nil, errors.New("vision: profile capability must be vision")
	}
	if o.Revisions == nil || o.Derivatives == nil || o.Profiles == nil || o.Recognizer == nil || o.Commit == nil || o.Transfer == nil {
		return nil, errors.New("vision: revisions, derivatives, profiles, recognizer, committer and transfer checker are required")
	}
	if err := o.Guard.Validate(); err != nil {
		return nil, err
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Handler{o: o}, nil
}

// Step implements worker.Handler.
func (h *Handler) Step() string { return StepName }

// Handle implements worker.Handler.
func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	p := h.o.Profile
	if t.Step.ProfileID != p.ID {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "profile_unsupported",
			fmt.Sprintf("step is bound to profile %q; this worker serves %q", t.Step.ProfileID, p.ID), nil)
	}
	if err := providerstep.VerifyProfile(ctx, h.o.Profiles.Get, p); err != nil {
		return nil, err
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	ref, err := h.o.Revisions.StoredRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if ref.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, ref.Generation, t.Job.AssetGeneration)
	}
	// The owner's approval is checked before the derivative is read and
	// before any reservation: without it nothing leaves the host.
	if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
		return nil, err
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	d, err := h.o.Derivatives.WholeImage(ctx, ref)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if d.Artifact.Source.AssetID != ref.AssetID || d.Artifact.Source.Revision != ref.Revision || d.Artifact.Source.StoredSHA256 != ref.StoredSHA256 {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, "derivative_mismatch", "derivative is not derived from the bound revision", nil)
	}
	img, err := d.Image()
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}

	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	var res provider.VisionResult
	settle, err := h.o.Guard.Run(ctx, providerstep.CallSpec{
		Capability: jobs.CapabilityVision, RequestClass: "vision.image_json", Profile: p, Routing: h.o.Routing,
		Upstream: h.o.Upstream, EstimatedUSD: h.o.Recognizer.Estimate(img.Width, img.Height),
		InputDigest:  providerstep.InputDigest(d.Artifact.ID, hex.EncodeToString(d.Artifact.SHA256[:])),
		InputSummary: map[string]any{"images": 1, "width": img.Width, "height": img.Height, "bytes": len(img.Data)},
		Purpose:      "vision step", Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{ref.AssetID},
	}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := h.o.Recognizer.Recognize(ctx, provider.VisionRequest{Image: img})
		if err != nil {
			if pe, ok := provider.AsError(err); ok {
				logVisionResponse(log, p, pe.Info)
			}
			return provider.CallInfo{}, nil, err
		}
		logVisionResponse(log, p, r.Info)
		res = r
		normalized := []string{}
		if r.Normalization != nil {
			normalized = r.Normalization.Fields
		}
		sum, _ := json.Marshal(map[string]any{"tags": len(r.Tags), "domain": r.Classification.Domain,
			"reasoning_tokens": r.Info.Usage.ReasoningTokens, "finish_reason": r.Info.FinishReason,
			"normalized_fields": normalized})
		return r.Info, sum, nil
	})
	if err != nil {
		return nil, providerstep.Failure(ctx, err)
	}
	requestRef := settle.RecordID
	if requestRef == "" {
		requestRef = settle.ReservationID
	}
	obs, err := Observations(ref, d.Artifact.ID, p.ID, requestRef, res)
	if err != nil {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, "invalid_provider_output", "vision output could not be bound as observations", err)
	}
	return func(ctx context.Context, l jobs.Lease) error {
		if err := h.o.Commit.CompleteObservations(ctx, l, obs); err != nil {
			return err
		}
		log.Info("vision committed", "profile_id", p.ID, "observations", len(obs), "provider_request", requestRef,
			"reservation_id", settle.ReservationID, "settlement", settle.Status)
		return nil
	}, nil
}

// Observations binds a validated vision result to application identities.
// The subject (revision), artifact link and source are chosen here; the
// model output only contributes bounded vocabulary values and text.
func Observations(ref content.RevisionRef, artifactID, profileID, requestRef string, r provider.VisionResult) ([]ObservationInput, error) {
	var links []evidence.Link
	if artifactID != "" {
		links = []evidence.Link{{Relation: evidence.Supporting, RefKind: evidence.RefArtifact, RefID: artifactID, Note: "model input derivative"}}
	}
	mk := func(kind evidence.Kind, v any) (ObservationInput, error) {
		b, err := json.Marshal(v)
		if err != nil {
			return ObservationInput{}, err
		}
		o := evidence.Observation{Subject: ref, Kind: kind, SourceKind: evidence.SourceModel, SourceRef: profileID,
			RequestRef: requestRef, Value: b, ScoreKind: evidence.ScoreNone}
		if err := o.Validate(); err != nil {
			return ObservationInput{}, err
		}
		return ObservationInput{Observation: o, Links: links}, nil
	}
	var out []ObservationInput
	c := r.Classification
	cv := map[string]any{"taxonomy": provider.TaxonomyVersion, "domain": c.Domain,
		"medium": c.Medium, "subjects": c.Subjects, "composition": c.Composition}
	var ratingTags []contentrating.CategoryEvidence
	if len(r.ContentRating) != 0 {
		summary, tags := contentrating.ResolveResult(r.ContentRating, r.ContentRatingTags, r.Tags)
		cv["nsfw"] = summary
		// The request reference binds category evidence to the same analysis
		// as the classification. Do not emit unbound category tags.
		if requestRef != "" {
			ratingTags = tags
		} else if summary.HasDetails() {
			summary.DetailState = "failed"
			cv["nsfw"] = summary
		}
	}
	if c.Understanding != nil {
		u, err := provider.NormalizeUnderstanding(*c.Understanding)
		if err != nil {
			return nil, err
		}
		// Classification observations already flow through the snapshot and
		// API with source provenance. Do not promote interpretations to tags.
		cv["taxonomy"] = provider.UnderstandingTaxonomyVersion
		cv["understanding"] = u
		cv["understanding_untrusted_text"] = true
	}
	if c.SubjectAnalysis != nil {
		if c.Understanding == nil || !content.ValidUUID(artifactID) {
			return nil, fmt.Errorf("%w: subject analysis requires a verified input artifact", jobs.ErrInvalidArgument)
		}
		a, err := provider.NormalizeSubjectAnalysis(*c.SubjectAnalysis)
		if err != nil {
			return nil, err
		}
		cv["subject_taxonomy"] = provider.SubjectTaxonomyVersion
		cv["subject_analysis"] = a
		cv["subject_input_artifact_id"] = artifactID
		cv["subject_analysis_untrusted_text"] = true
	}
	if n := r.Normalization; n != nil && n.Changed() {
		// Provenance of the tolerant normalization: which fields were
		// mapped and the sanitized, bounded raw model values (untrusted
		// text, never used for routing).
		cv["normalization"] = map[string]any{"fields": n.Fields, "raw": n.Raw, "raw_untrusted_text": true,
			"raw_subjects_truncated": n.RawSubjectsTruncated}
	}
	o, err := mk(evidence.KindClassification, cv)
	if err != nil {
		return nil, err
	}
	out = append(out, o)
	if o, err = mk(evidence.KindCaption, map[string]any{"caption": r.Caption, "untrusted_text": true}); err != nil {
		return nil, err
	}
	out = append(out, o)
	// Prefer category provenance for exact duplicates in the same result.
	// Ordinary vision tags outside this validated category list are unchanged.
	detail := make(map[string]bool, len(ratingTags))
	for _, category := range ratingTags {
		detail[category.Tag] = true
	}
	for _, tag := range r.Tags {
		if detail[tag] {
			continue
		}
		if o, err = mk(evidence.KindTag, map[string]any{"tag": tag, "namespace": "general", "origin": "vision"}); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	// Reuse the existing unscored candidate and human correction policy.
	// No guessed confidence and no direct Booru mutation.
	for _, category := range ratingTags {
		value := map[string]any{"tag": category.Tag, "namespace": "general", "origin": "content_rating", "category_source": "model_category"}
		if category.FromTag != "" {
			value["category_source"] = "normalized_vision_tag"
			value["normalized_from"] = category.FromTag
		}
		if o, err = mk(evidence.KindTag, value); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}
