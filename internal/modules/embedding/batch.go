package embedding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Bound both number of items and combined image payload. All results
// commit atomically; a partially successful provider result is not a
// partially committed representation.
const MaxRepresentationBatch = 8
const MaxRepresentationImageBytes = 8 << 20

func (h *VectorHandler) handleBatch(ctx context.Context, t worker.Task, ref content.RevisionRef) (worker.Commit, error) {
	built, err := h.o.BatchBuilder.BuildBatch(ctx, ref, t.Job)
	if err != nil {
		return nil, err
	}
	if len(built) == 0 || len(built) > MaxRepresentationBatch {
		return nil, representationFailure(fmt.Errorf("%w: invalid representation batch size", jobs.ErrInvalidArgument))
	}
	items := make([]provider.EmbedItem, 0, len(built))
	indices := make([]int, 0, len(built))
	es := make([]vectors.Embedding, len(built))
	seen := map[[32]byte]bool{}
	var digests []string
	imageBytes, textBytes, images := 0, 0, 0
	p := h.o.Profile
	for i, b := range built {
		jobs.ReportBatchProgress(ctx, jobs.PhaseBatchPrepare, i, len(built))
		in := b.Input
		if in.Validate() != nil || in.Source == nil || *in.Source != ref || len(b.Items) != 1 || b.RequestClass != built[0].RequestClass || seen[in.Key()] {
			return nil, representationFailure(fmt.Errorf("%w: invalid or duplicate batch input", jobs.ErrInvalidArgument))
		}
		seen[in.Key()] = true
		item := b.Items[0]
		if (in.TextDigest != ([32]byte{}) && sha256.Sum256([]byte(item.Text)) != in.TextDigest) || len(item.Text) > provider.MaxTextInputBytes || (item.Image == nil && item.Text == "") {
			return nil, representationFailure(fmt.Errorf("%w: batch content mismatch", jobs.ErrInvalidArgument))
		}
		es[i] = vectors.Embedding{SpaceID: h.o.Space.ID, ProfileID: p.ID, Input: in}
		if h.o.Reuse != nil {
			vec, found, e := h.o.Reuse.FindReusableVector(ctx, h.o.Space.ID, p.ID, in)
			if e != nil {
				return nil, worker.Transient("store_unavailable", "lookup existing representation vector", e)
			}
			if found {
				es[i].Vector = vec
				if e := es[i].Validate(h.o.Space); e != nil {
					return nil, e
				}
				continue
			}
		}
		if item.Image != nil {
			images++
			imageBytes += len(item.Image.Data)
		}
		textBytes += len(item.Text)
		digests = append(digests, hex.EncodeToString(b.Digest[:]))
		items = append(items, item)
		indices = append(indices, i)
	}
	jobs.ReportBatchProgress(ctx, jobs.PhaseBatchPrepare, len(built), len(built))
	if imageBytes > MaxRepresentationImageBytes {
		return nil, representationFailure(fmt.Errorf("%w: batch image payload exceeds bound", jobs.ErrInvalidArgument))
	}
	if len(items) > 0 {
		if err := providerstep.RequireTransfer(ctx, h.o.Transfer, ref.AssetID); err != nil {
			return nil, err
		}
		var got [][]float32
		_, err := h.o.Guard.Run(ctx, providerstep.CallSpec{Capability: jobs.CapabilityEmbedding, RequestClass: built[0].RequestClass, Profile: p, Routing: h.o.Routing, Upstream: h.o.Upstream, EstimatedUSD: h.o.Embedder.Estimate(items), InputDigest: providerstep.InputDigest(digests...), InputSummary: map[string]any{"items": len(items), "images": images, "image_bytes": imageBytes, "text_bytes": textBytes}, Purpose: built[0].Purpose, Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{ref.AssetID}}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			r, e := h.o.Embedder.Embed(ctx, provider.EmbedRequest{Items: items})
			if e != nil {
				return provider.CallInfo{}, nil, e
			}
			got = r.Vectors
			sum, _ := json.Marshal(map[string]any{"vectors": len(got), "dimension": r.Dimension})
			return r.Info, sum, nil
		})
		if err != nil {
			return nil, providerstep.Failure(ctx, err)
		}
		jobs.ReportPhase(ctx, jobs.PhaseBatchValidate)
		if len(got) != len(items) {
			return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidVector, "provider batch count mismatch", nil)
		}
		for i, index := range indices {
			jobs.ReportBatchProgress(ctx, jobs.PhaseBatchValidate, i, len(indices))
			es[index].Vector = got[i]
			if err := es[index].Validate(h.o.Space); err != nil {
				return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeInvalidVector, "provider batch vector invalid", err)
			}
		}
		jobs.ReportBatchProgress(ctx, jobs.PhaseBatchValidate, len(indices), len(indices))
	}
	return func(ctx context.Context, l jobs.Lease) error { return h.o.BatchCommit.CompleteVectors(ctx, l, es) }, nil
}
