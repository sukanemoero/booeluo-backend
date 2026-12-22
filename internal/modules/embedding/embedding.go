// Package embedding is the embedding step feature module: the worker
// runtime Handler that turns the verified input of a claimed embedding step
// into a vector and commits it.
//
// Per attempt it:
//  1. checks that the step is bound to the profile this worker serves and
//     that the durable profile matches the embedder's pinned identity
//     (fingerprint);
//  2. loads the exact asset revision the job is bound to; an asset or
//     revision that is no longer active (or whose generation moved) is
//     reported as invalidated input (the runtime records superseded);
//  3. reads the input through the read-only Input adapter, which verifies
//     size and SHA-256 against the revision before returning any byte
//     (mismatch: permanent failure input_content_mismatch, no embedding);
//  4. computes the vector and validates it (finite, non-zero, profile
//     dimension) before returning a Commit;
//  5. commits through the fenced CompleteEmbedding transaction.
//
// It never writes anything except through that commit and never publishes
// downstream work.
package embedding

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// AssetReader reads an asset revision (implemented by
// postgres.AssetStore.GetRevision).
type AssetReader interface {
	GetRevision(ctx context.Context, assetID string, revision int) (jobs.Asset, error)
}

// ProfileReader reads provider profiles (implemented by
// postgres.ProfileStore).
type ProfileReader interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// Committer commits an embedding result (implemented by
// postgres.StepStore.CompleteEmbedding).
type Committer interface {
	CompleteEmbedding(ctx context.Context, l jobs.Lease, vector []float32) (jobs.EmbeddingResult, error)
}

// Input returns the verified bytes of an asset revision's content
// (implemented by fixturefs.Inputs). Errors wrap jobs.ErrInputMismatch,
// jobs.ErrInputTooLarge, jobs.ErrInputUnavailable, jobs.ErrNotFound or
// jobs.ErrInvalidArgument.
type Input interface {
	Read(ctx context.Context, c jobs.AssetContent) ([]byte, error)
}

// Embedder computes a vector for verified input bytes under its pinned
// profile (implemented by mock.Embedder).
type Embedder interface {
	Profile() jobs.Profile
	Embed(ctx context.Context, data []byte) ([]float32, error)
}

// Error codes recorded by this handler.
const (
	CodeProfileUnsupported = "profile_unsupported"
	CodeProfileNotFound    = "profile_not_found"
	CodeProfileMismatch    = "profile_mismatch"
	CodeInputNotFound      = "input_not_found"
	CodeInputUnavailable   = "input_unavailable"
	CodeInputMismatch      = "input_content_mismatch"
	CodeInputTooLarge      = "input_too_large"
	CodeInputInvalid       = "input_invalid"
	CodeEmbeddingFailed    = "embedding_failed"
	CodeInvalidVector      = "invalid_vector"
	CodeStoreUnavailable   = "store_unavailable"
)

// Handler is the embedding step handler.
type Handler struct {
	assets   AssetReader
	profiles ProfileReader
	commit   Committer
	input    Input
	embedder Embedder
	log      *slog.Logger
}

// New returns a Handler.
func New(assets AssetReader, profiles ProfileReader, commit Committer, input Input, embedder Embedder, log *slog.Logger) (*Handler, error) {
	if assets == nil || profiles == nil || commit == nil || input == nil || embedder == nil {
		return nil, errors.New("embedding: asset reader, profile reader, committer, input and embedder are required")
	}
	if err := embedder.Profile().Validate(); err != nil {
		return nil, fmt.Errorf("embedding: embedder profile: %w", err)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Handler{assets: assets, profiles: profiles, commit: commit, input: input, embedder: embedder, log: log}, nil
}

// Step implements worker.Handler.
func (h *Handler) Step() string { return jobs.P0EmbeddingStep }

// Handle implements worker.Handler.
func (h *Handler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	want := h.embedder.Profile()
	if t.Step.ProfileID != want.ID {
		return nil, worker.Permanent(CodeProfileUnsupported,
			fmt.Sprintf("step is bound to profile %q; this worker serves %q", t.Step.ProfileID, want.ID), nil)
	}
	p, err := h.profiles.Get(ctx, t.Step.ProfileID)
	if errors.Is(err, jobs.ErrNotFound) {
		return nil, worker.Permanent(CodeProfileNotFound, "bound provider profile is not registered", err)
	}
	if err != nil {
		return nil, storeErr("load profile", err)
	}
	if p.Fingerprint() != want.Fingerprint() {
		return nil, worker.Permanent(CodeProfileMismatch, "registered profile differs from the embedder's pinned profile", nil)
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

	data, err := h.input.Read(ctx, a.Content)
	if err != nil {
		return nil, inputErr(ctx, err)
	}
	vec, err := h.embedder.Embed(ctx, data)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, worker.Permanent(CodeEmbeddingFailed, "embedder failed on verified input", err)
	}
	if err := jobs.ValidateVector(vec, p.Dimension); err != nil {
		return nil, worker.Permanent(CodeInvalidVector, "embedder output failed validation", err)
	}
	log := t.Logger
	if log == nil {
		log = h.log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		res, err := h.commit.CompleteEmbedding(ctx, l, vec)
		if err != nil {
			return err
		}
		log.Info("embedding committed", "embedding_id", res.EmbeddingID, "result_reused", res.Reused,
			"profile_id", p.ID, "dimension", p.Dimension)
		return nil
	}, nil
}

// storeErr classifies a store read error: transient (the database may
// recover; attempts are bounded by the step's max attempts).
func storeErr(op string, err error) error {
	return worker.Transient(CodeStoreUnavailable, op+" failed", err)
}

// inputErr classifies input adapter errors. Content that does not match the
// registered revision is permanent: retrying would read the same wrong bytes
// and must never produce an embedding.
func inputErr(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, jobs.ErrInputMismatch):
		return worker.Permanent(CodeInputMismatch, "input does not match the registered size and SHA-256", err)
	case errors.Is(err, jobs.ErrInputTooLarge):
		return worker.Permanent(CodeInputTooLarge, "input exceeds the worker's size bound", err)
	case errors.Is(err, jobs.ErrInputUnavailable):
		return worker.Permanent(CodeInputUnavailable, "no input root is configured for the asset's source type", err)
	case errors.Is(err, jobs.ErrInvalidArgument):
		return worker.Permanent(CodeInputInvalid, "input reference is not a readable regular file", err)
	case errors.Is(err, jobs.ErrNotFound):
		// A missing file may be a mount problem that an operator fixes;
		// attempts stay bounded by max attempts.
		return worker.Transient(CodeInputUnavailable, "input file is not available", err)
	}
	return worker.Transient(CodeInputUnavailable, "input could not be read", err)
}
