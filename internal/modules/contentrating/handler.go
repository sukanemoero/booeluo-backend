// Package contentrating runs the independent, non-blocking library rating
// step. It sends only the verified stored revision's whole-image derivative,
// through the same transfer approval, budget gate and fenced commit as vision.
package contentrating

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	core "github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const StepName = jobs.P2ContentRatingStep

type ObservationInput struct {
	Observation evidence.Observation
	Links       []evidence.Link
}

type Committer interface {
	CompleteObservations(context.Context, jobs.Lease, []ObservationInput) error
}

type ProfileReader interface {
	Get(context.Context, string) (jobs.Profile, error)
}

type Options struct {
	Profile     jobs.Profile
	Profiles    ProfileReader
	Revisions   content.RevisionReader
	Derivatives providerstep.DerivativeSource
	Recognizer  core.Recognizer
	Transfer    transfer.Checker
	Guard       providerstep.Guard
	Commit      Committer
	Routing     any
	Upstream    string
	Price       string
	Bounds      string
	Log         *slog.Logger
}

type Handler struct{ o Options }

func New(o Options) (*Handler, error) {
	if err := o.Profile.Validate(); err != nil {
		return nil, err
	}
	if o.Profile.Capability != jobs.CapabilityVision || (o.Profile.ContractVersion != core.ContractVersion && o.Profile.ContractVersion != core.ContractVersionV2) {
		return nil, errors.New("content rating: independent rating profile required")
	}
	if o.Profiles == nil || o.Revisions == nil || o.Derivatives == nil || o.Recognizer == nil || o.Transfer == nil || o.Commit == nil {
		return nil, errors.New("content rating: all storage, classifier, transfer and commit ports are required")
	}
	if v, ok := o.Recognizer.(interface{ ContractVersion() string }); ok && v.ContractVersion() != o.Profile.ContractVersion {
		return nil, errors.New("content rating: recognizer contract does not match pinned profile")
	}
	if err := o.Guard.Validate(); err != nil {
		return nil, err
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Handler{o: o}, nil
}

func (h *Handler) Step() string { return StepName }

func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	p := h.o.Profile
	if t.Step.ProfileID != p.ID {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "profile_unsupported", "step is bound to another content rating profile", nil)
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
		return nil, fmt.Errorf("%w: content rating generation changed", jobs.ErrInputInvalidated)
	}
	if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
		return nil, err
	}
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
	// Check again after derivative preparation; never use a rating result as
	// external-transfer approval, and never bypass the native budget gate.
	if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
		return nil, err
	}
	var res core.Result
	settle, err := h.o.Guard.Run(ctx, providerstep.CallSpec{
		Capability: jobs.CapabilityVision, RequestClass: "vision.content_rating", Profile: p,
		Routing: h.o.Routing, Upstream: h.o.Upstream, EstimatedUSD: h.o.Recognizer.Estimate(img.Width, img.Height),
		InputDigest:  providerstep.InputDigest(d.Artifact.ID, hex.EncodeToString(d.Artifact.SHA256[:])),
		InputSummary: map[string]any{"images": 1, "width": img.Width, "height": img.Height, "bytes": len(img.Data)},
		Purpose:      "content rating step", Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{ref.AssetID},
	}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := h.o.Recognizer.Classify(ctx, img)
		if err != nil {
			return r.Info, nil, err
		}
		res = r
		finishReason := r.Info.FinishReason
		switch finishReason {
		case "", "stop", "length", "content_filter", "tool_calls", "error":
		default:
			finishReason = "other"
		}
		sum, _ := json.Marshal(map[string]any{"rating": r.Summary.Rating, "analysis_state": r.Summary.AnalysisState, "detail_state": r.Summary.DetailState,
			"detail_reason": core.SafeDetailReason(r.Summary, r.DetailReason),
			"categories": len(r.Categories), "prompt_tokens": r.Info.Usage.PromptTokens,
			"completion_tokens": r.Info.Usage.CompletionTokens, "reasoning_tokens": r.Info.Usage.ReasoningTokens,
			"finish_reason": finishReason})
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
		return nil, providerstep.Classified(jobs.ClassInvalidInput, "invalid_provider_output", "content rating could not be bound to the revision", err)
	}
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		if err := h.o.Commit.CompleteObservations(ctx, l, obs); err != nil {
			return err
		}
		log.Info("content rating committed", "profile_id", p.ID, "provider_request", requestRef,
			"observations", len(obs), "settlement", settle.Status)
		return nil
	}, nil
}

// Observations binds rating and categories to the same input, profile and
// provider request. It never fabricates a caption or regular classification.
func Observations(ref content.RevisionRef, artifactID, profileID, requestRef string, r core.Result) ([]ObservationInput, error) {
	if !content.ValidUUID(artifactID) || !jobs.ValidProfileID(profileID) || requestRef == "" {
		return nil, fmt.Errorf("%w: missing content rating provenance", jobs.ErrInvalidArgument)
	}
	raw, err := json.Marshal(r.Summary)
	if err != nil {
		return nil, err
	}
	s, tags := core.NormalizeResult(raw, r.Categories)
	if s.AnalysisState != "succeeded" {
		return nil, fmt.Errorf("%w: invalid content rating grade", jobs.ErrInvalidArgument)
	}
	links := []evidence.Link{{Relation: evidence.Supporting, RefKind: evidence.RefArtifact, RefID: artifactID, Note: "model input derivative"}}
	mk := func(kind evidence.Kind, value any) (ObservationInput, error) {
		b, err := json.Marshal(value)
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
	rating, err := mk(evidence.KindContentRating, map[string]any{"nsfw": s})
	if err != nil {
		return nil, err
	}
	out := []ObservationInput{rating}
	for _, tag := range tags {
		o, err := mk(evidence.KindTag, map[string]any{"namespace": "general", "tag": tag, "origin": "content_rating", "category_source": "model_category"})
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}

var _ worker.Handler = (*Handler)(nil)
