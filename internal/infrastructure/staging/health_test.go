package staging

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

func TestHealthCheck(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c := NewCheck(s)
	if c.Name() != CheckStaging {
		t.Fatal(c.Name())
	}
	if r := c.Check(context.Background()); r.Status != health.StatusOK {
		t.Fatalf("writable: %+v", r)
	}
	// The probe leaves nothing behind.
	if ents, _ := os.ReadDir(filepath.Join(dir, TmpDir)); len(ents) != 0 {
		t.Fatalf("probe left %d entries", len(ents))
	}
	// Quota nearly used up: degraded, still usable.
	u, err := s.Begin(1<<20 - 1000)
	if err != nil {
		t.Fatal(err)
	}
	if r := c.Check(context.Background()); r.Status != health.StatusDegraded || r.Code != CodeStagingQuotaLow {
		t.Fatalf("low quota: %+v", r)
	}
	u.Abort()
	// Not writable.
	if os.Geteuid() != 0 {
		if err := os.Chmod(filepath.Join(dir, TmpDir), 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, TmpDir), 0o700) })
		if r := c.Check(context.Background()); r.Status != health.StatusFailing || r.Code != CodeStagingNotWritable {
			t.Fatalf("read-only: %+v", r)
		}
	}
	// A quota larger than the free space of the file system: degraded.
	big, err := Open(t.TempDir(), 1<<50)
	if err != nil {
		t.Fatal(err)
	}
	defer big.Close()
	if r := NewCheck(big).Check(context.Background()); r.Status != health.StatusDegraded || r.Code != CodeStagingSpaceLow {
		t.Fatalf("space low: %+v", r)
	}
}
