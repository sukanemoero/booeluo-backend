package g1security_test

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/attributes"
)

// TestLocalAttributeSmoke measures every image in G1_LOCAL_PICTURES_DIR
// (read-only) with the structural validator and the isolated decoder only:
// nothing is scanned remotely, uploaded or written anywhere, and only
// aggregate counts are logged (no file names, no hashes).
func TestLocalAttributeSmoke(t *testing.T) {
	dir := os.Getenv("G1_LOCAL_PICTURES_DIR")
	if dir == "" {
		t.Skip("G1_LOCAL_PICTURES_DIR not set")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	box, err := imagebox.NewRunner(imagebox.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	var structural, measured, failed int
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		s, err := imaging.Inspect(data, imaging.DefaultLimits())
		if err != nil {
			p, _ := imaging.AsProblem(err)
			counts["structure_rejected:"+p.Code]++
			continue
		}
		structural++
		counts["format:"+string(s.Format)]++
		if s.ExifOrientation != 1 {
			counts["exif_orientation_rotated"]++
		}
		if s.HasICC {
			counts["icc_present"]++
		}
		resp, err := box.Measure(context.Background(), data)
		if err != nil || resp.Problem != nil || resp.Measurement == nil {
			failed++
			continue
		}
		measured++
		c, err := attributes.Classify(*resp.Measurement, "", attributes.DefaultPolicy())
		if err != nil {
			t.Fatal(err)
		}
		counts["orientation:"+string(c.Orientation)]++
		counts["brightness:"+string(c.Brightness)]++
		for _, tag := range c.TechnicalTags {
			counts["tag:"+tag]++
		}
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	t.Logf("files %d structurally valid %d measured %d decode failures %d", len(entries), structural, measured, failed)
	for _, k := range keys {
		t.Logf("  %-40s %d", k, counts[k])
	}
	if failed > 0 {
		t.Fatalf("%d structurally valid images failed to measure", failed)
	}
}
