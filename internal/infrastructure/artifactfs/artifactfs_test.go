package artifactfs_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
)

func TestPutReadIdempotentAndContained(t *testing.T) {
	dir := t.TempDir()
	s, err := artifactfs.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ref, err := s.Put([]byte("jpeg-bytes"), "image/jpeg")
	if err != nil || !strings.HasSuffix(ref, ".jpg") {
		t.Fatalf("%q %v", ref, err)
	}
	ref2, err := s.Put([]byte("jpeg-bytes"), "image/jpeg")
	if err != nil || ref2 != ref {
		t.Fatalf("not idempotent: %q %v", ref2, err)
	}
	b, err := s.Read(ref, 100)
	if err != nil || string(b) != "jpeg-bytes" {
		t.Fatalf("read: %v", err)
	}
	if _, err := s.Read(ref, 3); err == nil {
		t.Fatal("max bound ignored")
	}
	// Tampered bytes are detected; traversal and foreign names refused.
	if err := os.WriteFile(filepath.Join(dir, ref), []byte("other"), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ref, 100); err == nil {
		t.Fatal("tampered artifact read")
	}
	for _, bad := range []string{"../x.jpg", "ab/../../etc/passwd", "/etc/passwd", "zz/" + strings.Repeat("a", 64) + ".jpg"} {
		if _, err := s.Read(bad, 100); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if _, err := s.Put([]byte("x"), "text/html"); err == nil {
		t.Fatal("html accepted")
	}
	if _, err := s.Put(nil, "image/png"); err == nil {
		t.Fatal("empty accepted")
	}
	// A symlinked shard directory cannot escape the root.
	outside := t.TempDir()
	h := strings.Repeat("c", 64)
	_ = os.Symlink(outside, filepath.Join(dir, "cc"))
	if err := os.WriteFile(filepath.Join(outside, h+".png"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read("cc/"+h+".png", 100); err == nil {
		t.Fatal("symlink escape")
	}
}
