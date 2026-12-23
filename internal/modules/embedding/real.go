package embedding

// Real (provider-backed) embedding mode (S2). The P0 Handler above keeps
// serving the deterministic mock plan unchanged; VectorHandler serves the
// new whole-image visual embedding step and stores vectors with their
// vector space identity (internal/core/vectors) instead of the P0
// embeddings table.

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
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// VisualEmbeddingStep is the default step name of the real whole-image
// embedding step (the plan constant itself is lead-owned).
const VisualEmbeddingStep = "visual_embedding"

// VectorCommitter commits one vector and completes the step in a single
// fenced transaction (implemented by the runtime/vector adapters,
// idempotent on (space, profile, input key)).
type VectorCommitter interface {
	CompleteVector(ctx context.Context, l jobs.Lease, e vectors.Embedding) error
}

// RemoteEmbedder is the provider adapter (providers.Embeddings).
type RemoteEmbedder interface {
	provider.Embedder
	Estimate(items []provider.EmbedItem) string
}

// VectorOptions configures a VectorHandler.
type VectorOptions struct {
	// StepName defaults to VisualEmbeddingStep.
	StepName string
	Profile  jobs.Profile
	// Space is the verified space the profile is a document member of.
	Space       vectors.Space
	Revisions   content.RevisionReader
	Derivatives providerstep.DerivativeSource
	// InputBuilder overrides the whole-image derivative source (snapshot text).
	InputBuilder VectorInputBuilder
	BatchBuilder BatchInputBuilder
	BatchCommit  BatchVectorCommitter
	Reuse        interface {
		FindReusableVector(context.Context, string, string, vectors.Input) ([]float32, bool, error)
	}
	Profiles ProfileReader
	Embedder RemoteEmbedder
	Guard    providerstep.Guard
	Commit   VectorCommitter
	// Transfer gates sending the image: the asset must carry an active
	// external transfer approval (S4). Required; a refusal fails the step
	// with transfer_not_approved before anything is reserved or sent.
	Transfer transfer.Checker
	Routing  any
	Upstream string
	Price    string
	Bounds   string
	Log      *slog.Logger
}

// VectorHandler embeds the whole-image derivative of a verified stored
// revision with a remote provider.
type VectorHandler struct{ o VectorOptions }

// NewVectorHandler validates opts.
func NewVectorHandler(o VectorOptions) (*VectorHandler, error) {
	if o.StepName == "" {
		o.StepName = VisualEmbeddingStep
	}
	if err := o.Profile.Validate(); err != nil {
		return nil, err
	}
	if o.Profile.Capability != jobs.CapabilityEmbedding {
		return nil, errors.New("embedding: profile capability must be embedding")
	}
	if err := o.Space.Validate(); err != nil {
		return nil, err
	}
	if o.Space.Dimension != o.Profile.Dimension {
		return nil, fmt.Errorf("embedding: profile dimension %d differs from space dimension %d", o.Profile.Dimension, o.Space.Dimension)
	}
	if o.BatchBuilder != nil && (o.BatchCommit == nil || o.InputBuilder != nil) {
		return nil, errors.New("embedding: batch builder needs an exclusive batch committer")
	}
	if o.Revisions == nil || (o.Derivatives == nil && o.InputBuilder == nil && o.BatchBuilder == nil) || o.Profiles == nil || o.Embedder == nil || o.Commit == nil || o.Transfer == nil {
		return nil, errors.New("embedding: revisions, input builder or derivatives, profiles, embedder, committer and transfer checker are required")
	}
	if err := o.Guard.Validate(); err != nil {
		return nil, err
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &VectorHandler{o: o}, nil
}

// Step implements worker.Handler.
func (h *VectorHandler) Step() string { return h.o.StepName }

// Handle implements worker.Handler.
func (h *VectorHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	p := h.o.Profile
	if t.Step.ProfileID != p.ID {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeProfileUnsupported,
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
	if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
		return nil, err
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	if h.o.BatchBuilder != nil {
		return h.handleBatch(ctx, t, ref)
	}
	var built BuiltInput
	if h.o.InputBuilder != nil {
		built, err = h.o.InputBuilder.Build(ctx, ref)
		if err != nil {
			return nil, err
		}
	} else {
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
		built = BuiltInput{Input: vectors.Input{Scope: vectors.ScopeFull, Source: &ref, ArtifactID: d.Artifact.ID},
			Items: []provider.EmbedItem{{Image: &img}}, RequestClass: "embedding.image",
			Digest:  providerstep.InputDigest(d.Artifact.ID, hex.EncodeToString(d.Artifact.SHA256[:])),
			Summary: map[string]any{"images": 1, "width": img.Width, "height": img.Height, "bytes": len(img.Data)}, Purpose: "visual embedding step"}
	}
	if err := built.Input.Validate(); err != nil || built.Input.Source == nil || *built.Input.Source != ref || len(built.Items) != 1 {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, "embedding_input_invalid", "embedding input is not bound to the verified revision", err)
	}
	if h.o.InputBuilder != nil {
		// Derived text can contain private source tags/captions. Recheck the
		// same per-asset transfer gate immediately before reserving/sending.
		if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
			return nil, err
		}
	}
	if h.o.InputBuilder != nil && h.o.Reuse != nil {
		vec, found, err := h.o.Reuse.FindReusableVector(ctx, h.o.Space.ID, p.ID, built.Input)
		if err != nil {
			return nil, worker.Transient("store_unavailable", "lookup existing representation vector", err)
		}
		if found {
			e := vectors.Embedding{SpaceID: h.o.Space.ID, ProfileID: p.ID, Input: built.Input, Vector: vec}
			if err := e.Validate(h.o.Space); err != nil {
				return nil, err
			}
			return func(ctx context.Context, l jobs.Lease) error { return h.o.Commit.CompleteVector(ctx, l, e) }, nil
		}
	}
	items := built.Items
	var vec []float32
	settle, err := h.o.Guard.Run(ctx, providerstep.CallSpec{
		Capability: jobs.CapabilityEmbedding, RequestClass: built.RequestClass, Profile: p, Routing: h.o.Routing,
		Upstream: h.o.Upstream, EstimatedUSD: h.o.Embedder.Estimate(items),
		InputDigest: built.Digest, InputSummary: built.Summary,
		Purpose: built.Purpose, Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{ref.AssetID},
	}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := h.o.Embedder.Embed(ctx, provider.EmbedRequest{Items: items})
		if err != nil {
			return provider.CallInfo{}, nil, err
		}
		sum, _ := json.Marshal(map[string]any{"vectors": len(r.Vectors), "dimension": r.Dimension})
		if len(r.Vectors) == 1 {
			vec = r.Vectors[0]
		}
		return r.Info, sum, nil
	})
	if err != nil {
		return nil, providerstep.Failure(ctx, err)
	}
	e := vectors.Embedding{SpaceID: h.o.Space.ID, ProfileID: p.ID,
		Input: built.Input, Vector: vec}
	if err := e.Validate(h.o.Space); err != nil {
		if len(vec) != h.o.Space.Dimension {
			return nil, providerstep.Classified(jobs.ClassUnsupportedCapability, "dimension_unsupported",
				fmt.Sprintf("provider returned dimension %d, space requires %d", len(vec), h.o.Space.Dimension), err)
		}
		return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidVector, "provider vector failed validation", err)
	}
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		if err := h.o.Commit.CompleteVector(ctx, l, e); err != nil {
			return err
		}
		log.Info("vector committed", "space_id", e.SpaceID, "profile_id", p.ID, "dimension", len(vec),
			"provider_request", settle.RecordID, "reservation_id", settle.ReservationID, "settlement", settle.Status)
		return nil
	}, nil
}
