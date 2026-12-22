package fixturefs

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func setup(t *testing.T) (root string, outside string) {
	t.Helper()
	base := t.TempDir()
	root = filepath.Join(base, "fixtures")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(filepath.Join(root, "images"), 0o755))
	must(os.WriteFile(filepath.Join(root, "images", "cat.png"), []byte("cat-bytes"), 0o644))
	must(os.WriteFile(filepath.Join(root, "empty.png"), nil, 0o644))
	must(os.WriteFile(filepath.Join(root, "big.png"), []byte(strings.Repeat("x", 100)), 0o644))
	outside = filepath.Join(base, "secret.txt")
	must(os.WriteFile(outside, []byte("secret"), 0o644))
	must(os.Symlink(outside, filepath.Join(root, "escape.png")))
	must(os.Symlink(filepath.Join(root, "images", "cat.png"), filepath.Join(root, "inner-link.png")))
	must(os.Symlink(base, filepath.Join(root, "updir")))
	return root, outside
}

func TestInspect(t *testing.T) {
	dir, _ := setup(t)
	r, err := Open(dir, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c, err := r.Inspect("images/cat.png")
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte("cat-bytes"))
	if c.SHA256 != want || c.Size != 9 || c.StorageRef != "images/cat.png" || c.SourceType != jobs.SourceFixture {
		t.Errorf("content = %+v", c)
	}
	if err := c.Validate(); err != nil {
		t.Errorf("content invalid: %v", err)
	}

	bad := map[string]error{
		"../secret.txt":    jobs.ErrInvalidArgument,
		"/etc/passwd":      jobs.ErrInvalidArgument,
		"images/../../x":   jobs.ErrInvalidArgument,
		"escape.png":       jobs.ErrInvalidArgument, // symlink, even if target existed inside
		"inner-link.png":   jobs.ErrInvalidArgument,
		"updir/secret.txt": nil,                     // escape through intermediate symlink: refused by os.Root
		"images":           jobs.ErrInvalidArgument, // directory
		"empty.png":        jobs.ErrInvalidArgument,
		"big.png":          jobs.ErrInvalidArgument, // exceeds 64 bytes
		"missing.png":      jobs.ErrNotFound,
		"images/.hidden":   jobs.ErrInvalidArgument,
		"images//cat.png":  jobs.ErrInvalidArgument,
		"images/./cat.png": jobs.ErrInvalidArgument,
	}
	for ref, wantErr := range bad {
		_, err := r.Inspect(ref)
		if err == nil {
			t.Errorf("Inspect(%q) succeeded", ref)
			continue
		}
		if wantErr != nil && !errors.Is(err, wantErr) {
			t.Errorf("Inspect(%q) = %v, want %v", ref, err, wantErr)
		}
		if strings.Contains(err.Error(), dir) {
			t.Errorf("Inspect(%q) error leaks the host path: %v", ref, err)
		}
	}
}
