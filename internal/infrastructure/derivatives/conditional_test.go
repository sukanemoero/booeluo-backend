package derivatives

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestConditionalSourceDoesNotFallBackAcrossProfiles(t *testing.T) {
	ctx := context.Background()
	ref := content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{7}}
	data := []byte("png derivative")
	a := content.Artifact{ID: "00000000-0000-4000-8000-000000000002", Source: ref, PreprocessProfile: WholeProfile, MediaType: "image/png", SHA256: sha256.Sum256(data), Size: int64(len(data)), StorageRef: "r", Transform: content.Transform{OutputWidth: 10, OutputHeight: 5}}
	s := &Source{Artifacts: lister{a}, Files: files{"r": data}, Conditional: true}
	if _, err := s.WholeImage(ctx, ref); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("conditional source must reject legacy artifact: %v", err)
	}
	a.PreprocessProfile = content.WholeConditionalProfile
	s.Artifacts = lister{a}
	if _, err := s.WholeImage(ctx, ref); err != nil {
		t.Fatalf("read conditional artifact: %v", err)
	}
	s.Conditional = false
	if _, err := s.WholeImage(ctx, ref); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("legacy source must reject conditional artifact: %v", err)
	}
}
