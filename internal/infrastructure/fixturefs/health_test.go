package fixturefs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

func TestDirCheck(t *testing.T) {
	dir := t.TempDir()
	check := func(path string) health.Result {
		return NewDirCheck(CheckFixtures, path, CodeFixturesUnreadable).Check(context.Background())
	}
	if r := check(dir); r.Status != health.StatusOK {
		t.Fatalf("empty dir: %+v", r)
	}
	if err := os.WriteFile(filepath.Join(dir, "f"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if r := check(dir); r.Status != health.StatusOK {
		t.Fatalf("dir: %+v", r)
	}
	for _, bad := range []string{filepath.Join(dir, "missing"), filepath.Join(dir, "f")} {
		if r := check(bad); r.Status != health.StatusFailing || r.Code != CodeFixturesUnreadable {
			t.Fatalf("%s: %+v", bad, r)
		}
	}
	if os.Geteuid() != 0 {
		locked := filepath.Join(dir, "locked")
		if err := os.Mkdir(locked, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
		if r := check(locked); r.Status != health.StatusFailing {
			t.Fatalf("unreadable dir: %+v", r)
		}
	}
}
