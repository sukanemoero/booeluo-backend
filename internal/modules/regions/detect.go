// Package regions is the region workflow (S4): a conditional, bounded
// detection step that fans out one child per selected region, and the
// child step that crops the region from the verified stored original in
// the isolated decoder, stores the crop artifact, optionally embeds it
// (scope region) and records a region observation.
//
// Both steps are optional plan steps: the whole-image analysis (vision,
// embedding, snapshot) never depends on them, and a failed or skipped
// region branch is recorded as missing region evidence.
//
// External transfer: a remote detector or a region embedding sends image
// bytes out only when the asset carries an external transfer approval
// (internal/core/transfer). A remote detector without approval fails its
// optional step (blocked_auth_payment_config, nothing sent); a region
// embedding without approval is skipped and the crop and observation are
// still recorded (embedding status skipped_transfer_not_approved).
package regions

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Step names (the plan constants are lead-owned; see Steps).
const (
	DetectStep  = "region_detect"
	AnalyzeStep = "region_analyze"
)

// Error codes.
const (
	CodeTransferNotApproved = "transfer_not_approved"
	CodeProfileUnsupported  = "profile_unsupported"
	CodeStoreUnavailable    = "store_unavailable"
	CodeInvalidDetection    = "invalid_detection"
	CodeRegionMissing       = "region_missing"
)

// DetectCommitter commits a detection set with the fan-out manifest
// (postgres.RegionStore).
type DetectCommitter interface {
	CommitDetection(ctx context.Context, l jobs.Lease, set regions.Set) (regions.Set, error)
}

// ClassificationReader returns the latest vision classification of a
// revision (nil, nil when there is none). Optional.
type ClassificationReader interface {
	LatestClassification(ctx context.Context, ref content.RevisionRef) (*provider.Classification, error)
}

// ProfileReader reads provider profiles (postgres.ProfileStore).
type ProfileReader interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// Estimator estimates a remote detection's cost (providers.VLMDetector).
type Estimator interface {
	Estimate(w, h int) string
}

// DetectOptions configures the detection handler.
type DetectOptions struct {
	Mode     regions.SelectionMode
	Policy   regions.Policy
	Detector regions.Detector
	// Profile is required for a remote detector (capability detection);
	// the step must be bound to it. Local and synthetic detectors run on
	// steps without a profile.
	Profile         *jobs.Profile
	Profiles        ProfileReader
	Revisions       content.RevisionReader
	Derivatives     providerstep.DerivativeSource
	Classifications ClassificationReader
	Transfer        transfer.Checker
	Guard           providerstep.Guard
	Commit          DetectCommitter
	Routing         any
	Upstream        string
	Price           string
	Bounds          string
	Log             *slog.Logger
}

// DetectHandler is the region detection step handler.
type DetectHandler struct{ o DetectOptions }

// NewDetectHandler validates o.
func NewDetectHandler(o DetectOptions) (*DetectHandler, error) {
	if !o.Mode.Valid() {
		return nil, fmt.Errorf("regions: selection mode %q is unknown", o.Mode)
	}
	if err := o.Policy.Validate(); err != nil {
		return nil, err
	}
	if o.Detector == nil || o.Revisions == nil || o.Derivatives == nil || o.Commit == nil {
		return nil, errors.New("regions: detector, revisions, derivatives and committer are required")
	}
	info := o.Detector.Info()
	if err := info.Validate(); err != nil {
		return nil, err
	}
	if info.Remote {
		if o.Profile == nil || o.Profiles == nil || o.Transfer == nil {
			return nil, errors.New("regions: a remote detector needs a profile, a profile reader and a transfer checker")
		}
		if err := o.Profile.Validate(); err != nil {
			return nil, err
		}
		if o.Profile.Capability != jobs.CapabilityDetection {
			return nil, errors.New("regions: detector profile capability must be detection")
		}
		if err := o.Guard.Validate(); err != nil {
			return nil, err
		}
		if _, ok := o.Detector.(Estimator); !ok {
			return nil, errors.New("regions: a remote detector must estimate its cost")
		}
	} else if o.Profile != nil {
		return nil, errors.New("regions: a local detector takes no provider profile")
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &DetectHandler{o: o}, nil
}

// Step implements worker.Handler.
func (h *DetectHandler) Step() string { return DetectStep }

// Handle implements worker.Handler.
func (h *DetectHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	info := h.o.Detector.Info()
	want := ""
	if h.o.Profile != nil {
		want = h.o.Profile.ID
	}
	if t.Step.ProfileID != want {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeProfileUnsupported,
			fmt.Sprintf("step is bound to profile %q; this worker serves %q", t.Step.ProfileID, want), nil)
	}
	if h.o.Profile != nil {
		if err := providerstep.VerifyProfile(ctx, h.o.Profiles.Get, *h.o.Profile); err != nil {
			return nil, err
		}
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	ref, err := h.o.Revisions.StoredRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if ref.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, ref.Generation, t.Job.AssetGeneration)
	}
	set := regions.Set{Ref: ref, Detector: info, Policy: h.o.Policy, Synthetic: info.Kind == regions.KindSynthetic}

	var cls *provider.Classification
	if h.o.Classifications != nil {
		if cls, err = h.o.Classifications.LatestClassification(ctx, ref); err != nil {
			return nil, worker.Transient(CodeStoreUnavailable, "read classification failed", err)
		}
	}
	selected, reason := regions.Selected(h.o.Mode, cls)
	if !selected {
		set.Outcome, set.Reason = jobs.BranchNotSelected, reason
		return h.commit(t, set), nil
	}

	d, err := h.o.Derivatives.WholeImage(ctx, ref)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if d.Artifact.Source.AssetID != ref.AssetID || d.Artifact.Source.Revision != ref.Revision || d.Artifact.Source.StoredSHA256 != ref.StoredSHA256 {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, "derivative_mismatch", "derivative is not derived from the bound revision", nil)
	}
	set.InputArtifactID, set.InputTransform = d.Artifact.ID, d.Artifact.Transform
	req := regions.DetectRequest{Ref: ref, Input: d.Artifact.Transform, MaxDetections: regions.MaxRawDetections}
	if info.Kind != regions.KindSynthetic {
		img, err := d.Image()
		if err != nil {
			return nil, providerstep.DerivativeFailure(ctx, err)
		}
		req.Image = &img
	}

	var res regions.DetectResult
	if info.Remote {
		// Checked immediately before the send: nothing leaves the host
		// without the owner's approval.
		jobs.ReportPhase(ctx, jobs.PhaseTransferApproval)
		if err := transfer.Require(ctx, h.o.Transfer, ref.AssetID); err != nil {
			return nil, transferFailure(ctx, err)
		}
		img := req.Image
		settle, err := h.o.Guard.Run(ctx, providerstep.CallSpec{
			Capability: jobs.CapabilityDetection, RequestClass: "detection.image_json", Profile: *h.o.Profile, Routing: h.o.Routing,
			Upstream: h.o.Upstream, EstimatedUSD: h.o.Detector.(Estimator).Estimate(img.Width, img.Height),
			InputDigest:  providerstep.InputDigest(d.Artifact.ID, hex.EncodeToString(d.Artifact.SHA256[:])),
			InputSummary: map[string]any{"images": 1, "width": img.Width, "height": img.Height, "bytes": len(img.Data)},
			Purpose:      "region detection step", Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{ref.AssetID},
		}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			r, err := h.o.Detector.Detect(ctx, req)
			if err != nil {
				return r.Info, nil, err
			}
			res = r
			sum, _ := json.Marshal(map[string]any{"detections": len(r.Detections), "finish_reason": r.Info.FinishReason})
			return r.Info, sum, nil
		})
		if err != nil {
			return nil, providerstep.Failure(ctx, err)
		}
		set.RequestRef = settle.RecordID
		if set.RequestRef == "" {
			set.RequestRef = settle.ReservationID
		}
	} else {
		if res, err = h.o.Detector.Detect(ctx, req); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidDetection, "local detector failed", err)
		}
	}
	sel, err := regions.Select(res.Detections, d.Artifact.Transform, h.o.Policy)
	if err != nil {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidDetection, "detector output could not be selected", err)
	}
	set.Rejected, set.Filtered, set.Truncated = sel.Rejected, sel.Filtered, sel.Truncated
	for _, r := range sel.Regions {
		set.Regions = append(set.Regions, regions.Region{Detection: r, Synthetic: set.Synthetic})
	}
	set.Detected = info.Kind != regions.KindSynthetic
	switch {
	case len(set.Regions) > 0:
		set.Outcome, set.Reason = jobs.BranchExpanded, "detected"
		if set.Synthetic {
			set.Reason = "synthetic_fixed"
		}
	default:
		set.Outcome, set.Reason = jobs.BranchEmpty, "nothing_selected"
	}
	return h.commit(t, set), nil
}

func (h *DetectHandler) commit(t worker.Task, set regions.Set) worker.Commit {
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		out, err := h.o.Commit.CommitDetection(ctx, l, set)
		if err != nil {
			return err
		}
		log.Info("region detection committed", "region_set_id", out.ID, "outcome", out.Outcome, "reason", out.Reason,
			"regions", len(out.Regions), "synthetic", out.Synthetic, "detector", out.Detector.ID)
		return nil
	}
}

// transferFailure maps an approval refusal or checker error.
func transferFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, transfer.ErrNotApproved) {
		return providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeTransferNotApproved,
			"the asset is not approved for external transfer; nothing was sent", err)
	}
	return worker.Transient(CodeStoreUnavailable, "transfer approval check failed", err)
}
