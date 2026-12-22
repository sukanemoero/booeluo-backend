package regions

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Crop is one rendered region crop (bytes stored; Artifact without ID).
type Crop struct {
	Artifact content.Artifact
	Data     []byte
}

// Cropper renders one region crop of the verified stored original with a
// region_crop preprocessing profile (StoredCropper: Booru original ->
// isolated decoder -> artifact store).
type Cropper interface {
	CropRegion(ctx context.Context, ref content.RevisionRef, artifactKey string, box content.Rect,
		profile content.PreprocessProfile, synthetic bool) (Crop, error)
}

// RemoteEmbedder is the embedding adapter plus its estimate
// (providers.Embeddings).
type RemoteEmbedder interface {
	provider.Embedder
	Estimate(items []provider.EmbedItem) string
}

// RegionEmbedding configures the optional region embedding.
type RegionEmbedding struct {
	Profile  jobs.Profile
	Space    vectors.Space
	Embedder RemoteEmbedder
	Guard    providerstep.Guard
	Routing  any
	Upstream string
	Price    string
	Bounds   string
}

// AnalyzeOptions configures the region child handler.
type AnalyzeOptions struct {
	// CropProfile is the region_crop profile (imaging region-jpeg-1024.v1).
	CropProfile content.PreprocessProfile
	// SelectCropProfile resolves the immutable job's crop recipe.
	SelectCropProfile func(context.Context, jobs.Job) (content.PreprocessProfile, error)
	Revisions         content.RevisionReader
	Store             regions.Store
	Cropper           Cropper
	// Embedding is optional (nil: crops and observations only). The step
	// must then be bound to no profile.
	Embedding *RegionEmbedding
	Profiles  ProfileReader
	Transfer  transfer.Checker
	Log       *slog.Logger
}

// AnalyzeHandler is the region child step handler.
type AnalyzeHandler struct{ o AnalyzeOptions }

// NewAnalyzeHandler validates o.
func NewAnalyzeHandler(o AnalyzeOptions) (*AnalyzeHandler, error) {
	if err := o.CropProfile.Validate(); err != nil {
		return nil, err
	}
	if o.CropProfile.Kind != content.KindRegionCrop {
		return nil, errors.New("regions: crop profile must be a region_crop profile")
	}
	if o.Revisions == nil || o.Store == nil || o.Cropper == nil {
		return nil, errors.New("regions: revisions, store and cropper are required")
	}
	if e := o.Embedding; e != nil {
		if err := e.Profile.Validate(); err != nil {
			return nil, err
		}
		if e.Profile.Capability != jobs.CapabilityEmbedding {
			return nil, errors.New("regions: region embedding profile capability must be embedding")
		}
		if err := e.Space.Validate(); err != nil {
			return nil, err
		}
		if e.Space.Dimension != e.Profile.Dimension {
			return nil, errors.New("regions: profile dimension differs from the space dimension")
		}
		if e.Embedder == nil || o.Profiles == nil || o.Transfer == nil {
			return nil, errors.New("regions: region embedding needs an embedder, a profile reader and a transfer checker")
		}
		if err := e.Guard.Validate(); err != nil {
			return nil, err
		}
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &AnalyzeHandler{o: o}, nil
}

// Step implements worker.Handler.
func (h *AnalyzeHandler) Step() string { return AnalyzeStep }

// placeholderArtifact validates a vector before its crop artifact has an
// id (the store binds the real one at commit).
const placeholderArtifact = "00000000-0000-4000-8000-000000000000"

// Handle implements worker.Handler.
func (h *AnalyzeHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	want := ""
	if h.o.Embedding != nil {
		want = h.o.Embedding.Profile.ID
	}
	if t.Step.ProfileID != want {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeProfileUnsupported,
			fmt.Sprintf("step is bound to profile %q; this worker serves %q", t.Step.ProfileID, want), nil)
	}
	if !t.Step.IsChild() || !content.ValidUUID(t.Step.BranchInputRef) {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeRegionMissing, "step is not a region child step", nil)
	}
	set, err := h.o.Store.Region(ctx, t.Step.BranchInputRef)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			return nil, providerstep.Classified(jobs.ClassDataIntegrity, CodeRegionMissing, "the region of this step does not exist", err)
		}
		return nil, worker.Transient(CodeStoreUnavailable, "read region failed", err)
	}
	if len(set.Regions) != 1 {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, CodeRegionMissing, "region lookup returned no single region", nil)
	}
	region := set.Regions[0]
	ref, err := h.o.Revisions.StoredRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if ref.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, ref.Generation, t.Job.AssetGeneration)
	}
	if set.Ref.AssetID != ref.AssetID || set.Ref.Revision != ref.Revision || set.Ref.StoredSHA256 != ref.StoredSHA256 {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, "region_revision_mismatch", "the region belongs to other stored bytes", nil)
	}
	if h.o.Embedding != nil {
		if err := providerstep.VerifyProfile(ctx, h.o.Profiles.Get, h.o.Embedding.Profile); err != nil {
			return nil, err
		}
	}

	profile := h.o.CropProfile
	if h.o.SelectCropProfile != nil {
		profile, err = h.o.SelectCropProfile(ctx, t.Job)
		if err != nil {
			if errors.Is(err, jobs.ErrInvalidArgument) {
				return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeProfileUnsupported, "invalid crop preprocessing binding", err)
			}
			return nil, worker.Transient(CodeStoreUnavailable, "resolve crop preprocessing binding", err)
		}
		if err := profile.Validate(); err != nil || profile.Kind != content.KindRegionCrop {
			return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeProfileUnsupported, "invalid crop preprocessing profile", err)
		}
	}
	crop, err := h.o.Cropper.CropRegion(ctx, ref, regions.ArtifactRegionKey(set.ID, region.Detection.Key), region.Detection.Box,
		profile, region.Synthetic)
	if err != nil {
		return nil, err
	}
	a := crop.Artifact
	if a.Source != ref || a.PreprocessProfile != profile.ID || a.Transform.Crop == nil || *a.Transform.Crop != region.Detection.Box ||
		a.Synthetic != region.Synthetic {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, "crop_mismatch", "the crop is not the planned region of the bound revision", nil)
	}

	commit := regions.OutputCommit{RegionID: region.ID, Ref: ref, Profile: profile, Artifact: a,
		EmbeddingStatus: regions.EmbeddingDisabled}
	if e := h.o.Embedding; e != nil {
		vec, status, requestRef, err := h.embed(ctx, t, ref, crop)
		if err != nil {
			return nil, err
		}
		commit.EmbeddingStatus = status
		if vec != nil {
			commit.Vector = &vectors.Embedding{SpaceID: e.Space.ID, ProfileID: e.Profile.ID,
				Input: vectors.Input{Scope: vectors.ScopeRegion, Source: &ref}, Vector: vec}
		}
		_ = requestRef
	}
	value, _ := json.Marshal(map[string]any{
		"contract": regions.ContractVersion, "region_set_id": set.ID, "region_id": region.ID, "region_key": region.Detection.Key,
		"label": region.Detection.Label, "box": region.Detection.Box, "source_width": a.Transform.SourceWidth,
		"source_height": a.Transform.SourceHeight, "detector_id": set.Detector.ID, "detector_kind": set.Detector.Kind,
		"synthetic": region.Synthetic, "detected": set.Detected,
	})
	obs := evidence.Observation{Subject: ref, Kind: evidence.KindRegion, SourceKind: evidence.SourceModel, SourceRef: set.Detector.ID,
		RequestRef: set.RequestRef, Value: value, ScoreKind: region.Detection.ScoreKind, RawScore: region.Detection.RawScore}
	if set.Detector.Kind != regions.KindVLM {
		// Synthetic rectangles and local detectors are computed here, not
		// a remote model's claim.
		obs.SourceKind = evidence.SourceComputed
	}
	if err := obs.Validate(); err != nil {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidDetection, "region observation is invalid", err)
	}
	commit.Observation = obs
	commit.Links = []evidence.Link{{Relation: evidence.Supporting, RefKind: evidence.RefAssetRevision,
		RefID: fmt.Sprintf("%s:%d", ref.AssetID, ref.Revision), Note: "region of this revision"}}
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		out, err := h.o.Store.CompleteRegion(ctx, l, commit)
		if err != nil {
			return err
		}
		log.Info("region committed", "region_id", region.ID, "artifact_id", out.ArtifactID, "embedding", out.EmbeddingStatus,
			"synthetic", region.Synthetic)
		return nil
	}, nil
}

// embed returns the region vector, or a skipped status when the asset is
// not approved for external transfer.
func (h *AnalyzeHandler) embed(ctx context.Context, t worker.Task, ref content.RevisionRef, crop Crop) ([]float32, regions.EmbeddingStatus, string, error) {
	e := h.o.Embedding
	switch err := transfer.Require(ctx, h.o.Transfer, ref.AssetID); {
	case errors.Is(err, transfer.ErrNotApproved):
		return nil, regions.EmbeddingNotApproved, "", nil
	case err != nil:
		return nil, "", "", transferFailure(ctx, err)
	}
	img, err := providerstep.Derivative{Artifact: crop.Artifact, Data: crop.Data}.Image()
	if err != nil {
		return nil, "", "", providerstep.DerivativeFailure(ctx, err)
	}
	items := []provider.EmbedItem{{Image: &img}}
	var vec []float32
	settle, err := e.Guard.Run(ctx, providerstep.CallSpec{
		Capability: jobs.CapabilityEmbedding, RequestClass: "embedding.region_image", Profile: e.Profile, Routing: e.Routing,
		Upstream: e.Upstream, EstimatedUSD: e.Embedder.Estimate(items),
		InputDigest:  providerstep.InputDigest(crop.Artifact.RegionKey, hex.EncodeToString(crop.Artifact.SHA256[:])),
		InputSummary: map[string]any{"images": 1, "width": img.Width, "height": img.Height, "bytes": len(img.Data), "scope": "region"},
		Purpose:      "region embedding step", Price: e.Price, Bounds: e.Bounds, Task: t,
	}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := e.Embedder.Embed(ctx, provider.EmbedRequest{Items: items})
		if err != nil {
			return provider.CallInfo{}, nil, err
		}
		if len(r.Vectors) == 1 {
			vec = r.Vectors[0]
		}
		sum, _ := json.Marshal(map[string]any{"vectors": len(r.Vectors), "dimension": r.Dimension})
		return r.Info, sum, nil
	})
	if err != nil {
		return nil, "", "", providerstep.Failure(ctx, err)
	}
	check := vectors.Embedding{SpaceID: e.Space.ID, ProfileID: e.Profile.ID,
		Input: vectors.Input{Scope: vectors.ScopeRegion, Source: &ref, ArtifactID: placeholderArtifact}, Vector: vec}
	if err := check.Validate(e.Space); err != nil {
		if len(vec) != e.Space.Dimension {
			return nil, "", "", providerstep.Classified(jobs.ClassUnsupportedCapability, "dimension_unsupported",
				fmt.Sprintf("provider returned dimension %d, space requires %d", len(vec), e.Space.Dimension), err)
		}
		return nil, "", "", providerstep.Classified(jobs.ClassInvalidInput, "invalid_vector", "provider vector failed validation", err)
	}
	ref2 := settle.RecordID
	if ref2 == "" {
		ref2 = settle.ReservationID
	}
	return vec, regions.EmbeddingStored, ref2, nil
}
