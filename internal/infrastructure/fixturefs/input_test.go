package fixturefs

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func fixtureContent(ref, data string) jobs.AssetContent {
	return jobs.AssetContent{SourceType: jobs.SourceFixture, StorageRef: ref, Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))}
}

func TestInputsReadVerified(t *testing.T) {
	dir, outside := setup(t)
	staging := t.TempDir()
	if err := os.WriteFile(filepath.Join(staging, "up.bin"), []byte("staged"), 0o644); err != nil {
		t.Fatal(err)
	}
	in, err := OpenInputs(dir, staging, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	ctx := context.Background()

	got, err := in.Read(ctx, fixtureContent("images/cat.png", "cat-bytes"))
	if err != nil || string(got) != "cat-bytes" {
		t.Fatalf("Read = %q, %v", got, err)
	}
	staged := fixtureContent("up.bin", "staged")
	staged.SourceType = jobs.SourceStagedMock
	if got, err := in.Read(ctx, staged); err != nil || string(got) != "staged" {
		t.Fatalf("staged Read = %q, %v", got, err)
	}

	for name, tc := range map[string]struct {
		c    jobs.AssetContent
		want error
	}{
		"digest mismatch": {func() jobs.AssetContent {
			c := fixtureContent("images/cat.png", "cat-bytes")
			c.SHA256[0] ^= 1
			return c
		}(), ErrContentMismatch},
		"size mismatch":      {fixtureContent("images/cat.png", "cat-bytes-longer"), ErrContentMismatch},
		"missing":            {fixtureContent("images/dog.png", "dog"), jobs.ErrNotFound},
		"symlink escape":     {fixtureContent("escape.png", "secret"), jobs.ErrInvalidArgument},
		"symlink inside":     {fixtureContent("inner-link.png", "cat-bytes"), jobs.ErrInvalidArgument},
		"directory":          {fixtureContent("images", "x"), jobs.ErrInvalidArgument},
		"traversal":          {fixtureContent("../secret.txt", "secret"), jobs.ErrInvalidArgument},
		"through dir link":   {fixtureContent("updir/secret.txt", "secret"), nil},
		"registered too big": {fixtureContent("big.png", strings.Repeat("x", 100)), ErrTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := in.Read(ctx, tc.c)
			if got != nil || err == nil {
				t.Fatalf("Read = %q, %v; want an error", got, err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if strings.Contains(err.Error(), dir) || strings.Contains(err.Error(), outside) {
				t.Fatalf("error leaks a host path: %v", err)
			}
		})
	}

	// Without a staging root staged inputs are unavailable.
	noStage, err := OpenInputs(dir, "", 64)
	if err != nil {
		t.Fatal(err)
	}
	defer noStage.Close()
	if _, err := noStage.Read(ctx, staged); !errors.Is(err, ErrSourceUnavailable) {
		t.Fatalf("staged without root = %v", err)
	}
	if _, err := OpenInputs("", "", 0); err == nil {
		t.Fatal("missing fixture root accepted")
	}
	if _, err := OpenInputs(filepath.Join(dir, "nope"), "", 0); err == nil {
		t.Fatal("nonexistent fixture root accepted")
	}

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := in.Read(cctx, fixtureContent("images/cat.png", "cat-bytes")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read = %v", err)
	}
}
