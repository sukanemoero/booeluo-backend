package derivatives

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

type lister []content.Artifact

func (l lister) Artifacts(context.Context, string, int) ([]content.Artifact, error) { return l, nil }

type files map[string][]byte

func (f files) Read(ref string, max int64) ([]byte, error) {
	b, ok := f[ref]
	if !ok {
		return nil, errors.New("missing")
	}
	return b, nil
}

func TestWholeImage(t *testing.T) {
	data := []byte("jpeg bytes")
	ref := content.RevisionRef{AssetID: "a", Revision: 1, Generation: 2, StoredSHA256: [32]byte{7}}
	art := content.Artifact{ID: "x", Source: ref, PreprocessProfile: WholeProfile, MediaType: "image/jpeg",
		SHA256: sha256.Sum256(data), Size: int64(len(data)), StorageRef: "r",
		Transform: content.Transform{OutputWidth: 10, OutputHeight: 5}}
	s := &Source{Artifacts: lister{art}, Files: files{"r": data}}
	d, err := s.WholeImage(context.Background(), ref)
	if err != nil || string(d.Data) != "jpeg bytes" {
		t.Fatalf("%v", err)
	}
	other := ref
	other.StoredSHA256[0] = 9
	if _, err := s.WholeImage(context.Background(), other); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("other digest: %v", err)
	}
	moved := ref
	moved.Generation = 3
	if _, err := s.WholeImage(context.Background(), moved); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("generation: %v", err)
	}
	s.Files = files{"r": []byte("tampered!!")}
	if _, err := s.WholeImage(context.Background(), ref); !errors.Is(err, jobs.ErrInputMismatch) {
		t.Fatalf("tampered: %v", err)
	}
	s.Files = files{}
	if _, err := s.WholeImage(context.Background(), ref); err == nil || errors.Is(err, jobs.ErrInputMismatch) {
		t.Fatalf("unreadable must be retryable, not a mismatch: %v", err)
	}
	region := art
	region.RegionKey = "r1"
	s = &Source{Artifacts: lister{region}, Files: files{"r": data}}
	if _, err := s.WholeImage(context.Background(), ref); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("region: %v", err)
	}
}
