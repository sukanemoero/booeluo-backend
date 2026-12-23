package regions

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// PostLocator finds the Booru post of a verified stored revision
// (postgres.RegionStore.StoredPost).
type PostLocator interface {
	StoredPost(ctx context.Context, ref content.RevisionRef) (postID int64, storedSize int64, err error)
}

// Booru reads posts and originals (moebooru client).
type Booru interface {
	GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error)
	OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error)
}

// Decoder renders derivatives in the isolated decoder (imagebox.Runner).
type Decoder interface {
	Derive(ctx context.Context, data []byte, profiles []content.PreprocessProfile, regions map[string]content.Rect) (imagebox.Response, error)
}

// ArtifactWriter stores derivative bytes (artifactfs.Store).
type ArtifactWriter interface {
	Put(data []byte, mediaType string) (string, error)
}

// StoredCropper reads the verified stored original back from the Booru,
// re-verifies its digest and size, renders the region crop in the
// isolated decoder and stores the crop bytes.
type StoredCropper struct {
	Posts         PostLocator
	Booru         Booru
	Decoder       Decoder
	Artifacts     ArtifactWriter
	MaxInputBytes int64
}

func classified(c jobs.FailureClass, code, msg string, err error) error {
	return providerstep.Classified(c, code, msg, err)
}

// CropRegion implements Cropper.
func (s StoredCropper) CropRegion(ctx context.Context, ref content.RevisionRef, key string, box content.Rect,
	profile content.PreprocessProfile, synthetic bool) (Crop, error) {
	if s.Posts == nil || s.Booru == nil || s.Decoder == nil || s.Artifacts == nil || s.MaxInputBytes < 1 {
		return Crop{}, errors.New("regions: stored cropper is not configured")
	}
	postID, size, err := s.Posts.StoredPost(ctx, ref)
	if err != nil {
		if errors.Is(err, jobs.ErrInputInvalidated) {
			return Crop{}, err
		}
		return Crop{}, worker.Transient(CodeStoreUnavailable, "locate stored post failed", err)
	}
	if size > s.MaxInputBytes {
		return Crop{}, classified(jobs.ClassInvalidInput, "decode_limit", "the stored original exceeds the input bound", nil)
	}
	posts, err := s.Booru.GetPosts(ctx, []int64{postID})
	if err != nil {
		return Crop{}, booruFailure(ctx, err)
	}
	if len(posts) != 1 || posts[0].ID != postID || posts[0].Status == booru.PostDeleted {
		return Crop{}, classified(jobs.ClassDataIntegrity, "booru_post_missing", "the stored post is missing or deleted", nil)
	}
	rc, err := s.Booru.OpenOriginal(ctx, posts[0])
	if err != nil {
		return Crop{}, booruFailure(ctx, err)
	}
	data, err := io.ReadAll(io.LimitReader(rc, s.MaxInputBytes+1))
	_ = rc.Close()
	if err != nil {
		return Crop{}, booruFailure(ctx, err)
	}
	if int64(len(data)) != size || sha256.Sum256(data) != ref.StoredSHA256 {
		return Crop{}, classified(jobs.ClassDataIntegrity, "stored_content_mismatch",
			"the original served by the Booru is not the verified stored revision", nil)
	}
	resp, err := s.Decoder.Derive(ctx, data, []content.PreprocessProfile{profile}, map[string]content.Rect{key: box})
	if err != nil {
		switch {
		case ctx.Err() != nil:
			return Crop{}, ctx.Err()
		case errors.Is(err, imagebox.ErrResourceLimit):
			return Crop{}, classified(jobs.ClassInvalidInput, "decode_limit", "the stored original exceeds the decoder limits", err)
		}
		return Crop{}, worker.TransientAfter("decoder_unavailable", "the isolated decoder is unavailable", 30*time.Second, err)
	}
	if resp.Problem != nil {
		return Crop{}, classified(jobs.ClassInvalidInput, "region_crop_failed", "the region could not be cropped", resp.Problem)
	}
	if len(resp.Derivatives) != 1 || resp.Derivatives[0].RegionKey != key || resp.Derivatives[0].ProfileID != profile.ID {
		return Crop{}, classified(jobs.ClassDataIntegrity, "crop_mismatch", "the decoder returned an unexpected derivative", nil)
	}
	d := resp.Derivatives[0]
	sref, err := s.Artifacts.Put(d.Blob.Bytes, d.Blob.MediaType)
	if err != nil {
		return Crop{}, worker.Transient("artifact_write_failed", "artifact storage write failed", err)
	}
	var sum [32]byte
	copy(sum[:], d.Blob.SHA256)
	a := content.Artifact{Source: ref, PreprocessProfile: profile.ID, RegionKey: key, Transform: d.Transform, Synthetic: synthetic,
		MediaType: d.Blob.MediaType, SHA256: sum, Size: int64(len(d.Blob.Bytes)), StorageRef: sref}
	if err := a.Validate(); err != nil {
		return Crop{}, classified(jobs.ClassDataIntegrity, "crop_invalid", "crop manifest is invalid", err)
	}
	if sha256.Sum256(d.Blob.Bytes) != sum {
		return Crop{}, classified(jobs.ClassDataIntegrity, "crop_mismatch", "crop bytes do not match their digest", nil)
	}
	return Crop{Artifact: a, Data: d.Blob.Bytes}, nil
}

func booruFailure(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, booru.ErrNotFound):
		return classified(jobs.ClassDataIntegrity, "booru_post_missing", "the stored post or original is missing", err)
	}
	return worker.Transient("booru_unavailable", "the Booru is unavailable", err)
}
