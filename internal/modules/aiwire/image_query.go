package aiwire

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type ImageQueryPinner interface {
	PinImageQuery(context.Context, string, federation.NativeMediaSource) (postgres.ImageQueryPin, error)
}

type ImageQueryBinder func(context.Context, federation.StoredSnapshot, federation.NativeMediaSource, secrets.Secret) error

func (e *CoreSearchTaskExecutor) EnableImageQueries(images ImageQueryPinner, bind ImageQueryBinder) {
	if e != nil {
		e.images, e.bindImage = images, bind
	}
}

func imageQueryAllowed(revs []federation.RegistryRevision, root, model int64) bool {
	var profile, embedding bool
	for _, rev := range revs {
		switch {
		case rev.Kind == "profile" && rev.ID == root:
			var cfg struct {
				Workflow string `json:"workflow_contract"`
				Search   struct {
					Modalities []string `json:"query_modalities"`
				} `json:"search_config"`
			}
			profile = json.Unmarshal(rev.Settings, &cfg) == nil && cfg.Workflow == "search" &&
				(cfg.Search.Modalities == nil || slices.Contains(cfg.Search.Modalities, "image"))
		case rev.Kind == "model" && rev.ID == model:
			var cfg struct {
				Capabilities []string `json:"capabilities"`
				Modalities   []string `json:"modalities"`
			}
			embedding = json.Unmarshal(rev.Settings, &cfg) == nil && slices.Contains(cfg.Capabilities, "embeddings") &&
				slices.Contains(cfg.Modalities, "image")
		}
	}
	return profile && embedding
}

func (e *CoreSearchTaskExecutor) EmbedImageQuery(ctx context.Context, owner string, graph federation.RuntimeContext, role string, source federation.NativeMediaSource, token secrets.Secret) ([]float32, error) {
	if e.images == nil || e.bindImage == nil {
		return nil, federation.ErrCoreUnavailable
	}
	if owner == "" || token.Empty() || source.Validate() != nil || (source.ContentType != "image/png" && source.ContentType != "image/jpeg") {
		return nil, jobs.ErrInvalidArgument
	}
	binding, err := resolveRegistryBinding(graph, role, nil, nil, nil, true)
	if err != nil || !binding.Client.Connection().Supports(providers.CapEmbeddingImage) || !imageQueryAllowed(graph.Revisions, graph.RevisionID, binding.ModelRevision.ID) {
		return nil, fmt.Errorf("%w: image input requires an image-capable Search Profile", jobs.ErrInvalidArgument)
	}
	pin, err := e.images.PinImageQuery(ctx, owner, source)
	if err != nil {
		return nil, err
	}
	if !pin.Source.Same(source) || !jobs.ValidTraceID(pin.AssetID) || pin.Revision < 1 || pin.Generation < 1 {
		return nil, jobs.ErrInputInvalidated
	}
	// Core binds originals only to UUID execution IDs, never generic text search IDs.
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	id[6], id[8] = id[6]&15|64, id[8]&63|128
	jobID := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
	snap, err := e.coord.AcquireSnapshot(ctx, execution.AcquireRequest{
		JobID: jobID, CoreResourceID: graph.ResourceID, CoreRevisionID: graph.RevisionID, SubjectToken: token,
	})
	if err != nil {
		return nil, err
	}
	principal, err := federation.SubjectKey(snap.SubjectIssuer, snap.SubjectID)
	if err != nil || principal != owner || snap.JobID != jobID || snap.CoreResourceID != graph.ResourceID || snap.CoreRevisionID != graph.RevisionID {
		return nil, federation.ErrInvalidSnapshot
	}
	if err := e.bindImage(ctx, snap, source, token); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(pin)
	if err != nil {
		return nil, err
	}
	taskID, err := e.queue.Enqueue(ctx, owner, jobID, "embed_image", role, raw, e.taskTTL)
	if err != nil {
		return nil, err
	}
	done, err := e.queue.Wait(ctx, taskID, 40*time.Millisecond)
	if err != nil {
		return nil, err
	}
	if done.State != "succeeded" || done.ID != taskID || done.SnapshotJobID != jobID || done.Owner != owner || done.Kind != "embed_image" {
		return nil, federation.ErrCoreUnavailable
	}
	var result searchEmbedResultPayload
	if json.Unmarshal(done.ResultJSON, &result) != nil || len(result.Vector) == 0 {
		return nil, jobs.ErrInvalidVector
	}
	return result.Vector, nil
}

type ImageQueryReader interface {
	OpenNativeJobOriginal(context.Context, string, federation.NativeMediaSource, int64) ([]byte, error)
}

type ImageQueryPreparer func(context.Context, postgres.CoreSearchTask, federation.StoredSnapshot, *ResolvedBinding) (provider.Image, error)

// Only the embedding worker reads media. Decode and re-encode in the existing
// isolated child, then transfer the bounded derivative through the paid guard.
func NewImageQueryPreparer(core ImageQueryReader, options imagebox.Options, maxBytes int64) ImageQueryPreparer {
	return func(ctx context.Context, task postgres.CoreSearchTask, snap federation.StoredSnapshot, binding *ResolvedBinding) (provider.Image, error) {
		var empty provider.Image
		var pin postgres.ImageQueryPin
		owner, err := federation.SubjectKey(snap.SubjectIssuer, snap.SubjectID)
		if err != nil || task.Kind != "embed_image" || task.State != "running" || owner != task.Owner || snap.JobID != task.SnapshotJobID || !jobs.ValidTraceID(snap.JobID) ||
			!task.ExpiresAt.After(time.Now()) || !imageQueryAllowed(snap.Snapshot.Revisions, snap.CoreRevisionID, binding.ModelRevision.ID) ||
			json.Unmarshal(task.PayloadJSON, &pin) != nil || pin.Source.Validate() != nil || !jobs.ValidTraceID(pin.AssetID) ||
			pin.Revision < 1 || pin.Generation < 1 || (pin.Source.ContentType != "image/jpeg" && pin.Source.ContentType != "image/png") {
			return empty, jobs.ErrInputInvalidated
		}
		box, err := imagebox.NewRunner(options)
		if err != nil {
			return empty, err
		}
		raw, err := core.OpenNativeJobOriginal(ctx, snap.JobID, pin.Source, min(maxBytes, box.Limits().MaxBytes))
		if err != nil {
			return empty, err
		}
		profileID := imaging.ProfileWholeJPEG1536
		if binding.ConditionalPreprocessing {
			profileID = content.WholeConditionalProfile
		}
		profile := imaging.BuiltinProfiles()[profileID]
		derived, err := box.Derive(ctx, raw, []content.PreprocessProfile{profile}, nil)
		if err != nil || derived.Problem != nil || len(derived.Derivatives) != 1 || derived.Derivatives[0].ProfileID != profile.ID {
			return empty, jobs.ErrInputInvalidated
		}
		blob := derived.Derivatives[0].Blob
		image := provider.Image{MediaType: blob.MediaType, Width: blob.Width, Height: blob.Height, Data: blob.Bytes, SHA256: sha256.Sum256(blob.Bytes)}
		if (blob.MediaType != "image/jpeg" && blob.MediaType != "image/png") || !slices.Equal(image.SHA256[:], blob.SHA256) ||
			image.Validate(provider.DefaultMaxLongSide, provider.DefaultMaxImageBytes) != nil {
			return empty, jobs.ErrInputMismatch
		}
		return image, nil
	}
}
