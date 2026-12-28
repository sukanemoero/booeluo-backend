// Package semanticsteps holds the two local (no provider) step handlers of
// the p2 semantic plans:
//
//   - index: makes the whole-image vector committed by embed_image
//     searchable. The vector is already a document of its space (exact
//     search reads embedding_vectors); the step verifies it is still the
//     active vector of the job's revision and rebuilds the bounded
//     similarity graph generation of the space (graph.BuildSimilarity) so
//     the image gets its neighbor edges.
//   - snapshot: fuses the revision's active observations into the next
//     immutable semantic snapshot (semantic.Service.RebuildFenced, fenced
//     by the attempt's lease and the revision generation), then completes
//     the step. A missing optional input (failed vision, embed_image) is
//     missing evidence, never a failure.
//
// Commit errors go to the runtime unchanged (fenced/invalidated/canceled
// are recognized; any other error is not durable and the delivery is
// retried). Both commits are two-phase but idempotent: a retried snapshot attempt
// whose earlier rebuild committed finds identical content and creates no
// new version; a rebuilt similarity generation replaces the previous one.
package semanticsteps

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// DefaultSimilarityK is the neighbor count of the similarity rebuild.
const DefaultSimilarityK = 8

// Failure codes.
const (
	CodePlanUnsupported = "plan_unsupported"
	CodeNoVector        = "vector_unavailable"
	CodeNotStored       = "revision_not_stored"
)

// Completer completes a step with a bounded JSON output in one fenced
// transaction (postgres.StepStore.CompleteStep adapter).
type Completer interface {
	Complete(ctx context.Context, l jobs.Lease, output json.RawMessage) error
}

// VectorLookup returns the active vector the embed step of job committed.
type VectorLookup interface {
	StepVector(ctx context.Context, job jobs.Job) (vectorID, spaceID string, err error)
}

// SimilarityBuilder rebuilds the similarity generation of a space.
type SimilarityBuilder interface {
	BuildSimilarity(ctx context.Context, spaceID string, k int) (generationID string, edges int, err error)
}

// Rebuilder fuses and commits a snapshot fenced by the lease.
type Rebuilder interface {
	RebuildFenced(ctx context.Context, l jobs.Lease, ref content.RevisionRef) (knowledge.RebuildResult, error)
}

// IndexHandler is the index step handler.
type IndexHandler struct {
	// NativeIndex verifies a Core-native whole-image vector and returns true
	// only for that source. It never builds an unscoped graph generation.
	NativeIndex func(context.Context, jobs.Job, string, string) (bool, error)
	Vectors     VectorLookup
	Similarity  SimilarityBuilder
	Complete    Completer
	K           int
	Log         *slog.Logger
}

// Step implements worker.Handler.
func (h *IndexHandler) Step() string { return jobs.P2IndexStep }

// Handle implements worker.Handler.
func (h *IndexHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	target, _ := jobs.ReprocessTarget(t.Job.PlanVersion)
	if (!jobs.IsSemanticPlan(t.Job.PlanVersion) && target != jobs.P2EmbedImageStep) || t.Step.Name != jobs.P2IndexStep {
		return nil, worker.Permanent(CodePlanUnsupported, "step is not the index step of a semantic plan", nil)
	}
	vid, space, err := h.Vectors.StepVector(ctx, t.Job)
	switch {
	case errors.Is(err, jobs.ErrInputInvalidated):
		return nil, err
	case errors.Is(err, jobs.ErrNotFound), errors.Is(err, jobs.ErrInvalidArgument):
		return nil, &worker.Failure{Failure: jobs.Failure{Category: jobs.ClassDataIntegrity.Category(), Code: CodeNoVector,
			Message: "the embed step committed no usable vector", Class: jobs.ClassDataIntegrity}, Err: err}
	case err != nil:
		return nil, worker.Transient("store_unavailable", "read step vector failed", err)
	}
	k := h.K
	if k <= 0 {
		k = DefaultSimilarityK
	}
	return func(ctx context.Context, l jobs.Lease) error {
		if h.NativeIndex != nil {
			native, err := h.NativeIndex(ctx, t.Job, vid, space)
			if err != nil {
				return err
			}
			if native {
				out, _ := json.Marshal(map[string]any{"vector_id": vid, "space_id": space, "index_scope": "core_native_direct", "edges": 0})
				return h.Complete.Complete(ctx, l, out)
			}
		}
		gen, edges, err := h.Similarity.BuildSimilarity(ctx, space, k)
		if err != nil {
			// Not durable: the runtime naks and the delivery is retried.
			return fmt.Errorf("similarity rebuild: %w", err)
		}
		out, _ := json.Marshal(map[string]any{"vector_id": vid, "space_id": space, "similarity_generation": gen, "edges": edges})
		if err := h.Complete.Complete(ctx, l, out); err != nil {
			return err
		}
		if h.Log != nil {
			h.Log.Info("vector indexed", "job_id", t.Job.ID, "space_id", space, "generation", gen, "edges", edges)
		}
		return nil
	}, nil
}

// SnapshotHandler is the snapshot step handler.
type SnapshotHandler struct {
	Revisions content.RevisionReader
	Semantic  Rebuilder
	Complete  Completer
	Log       *slog.Logger
}

// Step implements worker.Handler.
func (h *SnapshotHandler) Step() string { return jobs.P2SnapshotStep }

// Handle implements worker.Handler.
func (h *SnapshotHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if !jobs.BuildsSnapshot(t.Job.PlanVersion) || t.Step.Name != jobs.P2SnapshotStep {
		return nil, worker.Permanent(CodePlanUnsupported, "step is not the snapshot step of a semantic plan", nil)
	}
	ref, err := h.Revisions.StoredRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	switch {
	case errors.Is(err, jobs.ErrInputInvalidated):
		return nil, err
	case errors.Is(err, jobs.ErrNotFound):
		return nil, &worker.Failure{Failure: jobs.Failure{Category: jobs.ClassDataIntegrity.Category(), Code: CodeNotStored,
			Message: "the revision is not stored", Class: jobs.ClassDataIntegrity}, Err: err}
	case err != nil:
		return nil, worker.Transient("store_unavailable", "read stored revision failed", err)
	}
	if ref.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, ref.Generation, t.Job.AssetGeneration)
	}
	return func(ctx context.Context, l jobs.Lease) error {
		res, err := h.Semantic.RebuildFenced(ctx, l, ref)
		if err != nil {
			// Fencing, cancel and invalidation errors pass through to the
			// runtime unchanged; anything else is not durable (nak, retry).
			return err
		}
		out, _ := json.Marshal(map[string]any{"snapshot_id": res.Snapshot.ID, "version": res.Snapshot.Version,
			"changed": res.Changed, "invalidated_embeddings": len(res.InvalidatedEmbeddings),
			"review_items_proposed": len(res.ReviewItemsProposed)})
		if err := h.Complete.Complete(ctx, l, out); err != nil {
			return err
		}
		if h.Log != nil {
			h.Log.Info("semantic snapshot committed", "job_id", t.Job.ID, "snapshot_id", res.Snapshot.ID,
				"version", res.Snapshot.Version, "changed", res.Changed)
		}
		return nil
	}, nil
}
