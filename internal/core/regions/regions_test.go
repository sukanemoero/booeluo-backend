package regions

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func f(v float64) *float64 { return &v }

func whole(sw, sh, ow, oh int) content.Transform {
	return content.Transform{SourceWidth: sw, SourceHeight: sh, ExifOrientation: 6, OutputWidth: ow, OutputHeight: oh}
}

func TestMapToSourceWholeAndCrop(t *testing.T) {
	// 4000x3000 oriented source, 1536x1152 derivative: scale 2.604...
	r, err := MapToSource(content.Rect{X: 10, Y: 20, W: 100, H: 50}, whole(4000, 3000, 1536, 1152))
	if err != nil || r.X != 26 || r.Y != 52 || r.X+r.W != 287 || r.Y+r.H != 183 {
		t.Fatalf("%+v %v", r, err)
	}
	// Full input box maps to the full source exactly.
	r, err = MapToSource(content.Rect{X: 0, Y: 0, W: 1536, H: 1152}, whole(4000, 3000, 1536, 1152))
	if err != nil || r != (content.Rect{W: 4000, H: 3000}) {
		t.Fatalf("%+v %v", r, err)
	}
	// Crop input with padding clamped at the source edge.
	tr := content.Transform{SourceWidth: 1000, SourceHeight: 800, ExifOrientation: 1, Crop: &content.Rect{X: 50, Y: 100, W: 200, H: 100},
		PaddingPx: 100, OutputWidth: 350, OutputHeight: 300}
	// effective area x 0..350, y 0..300 (clamped at 0) -> scale 1.
	r, err = MapToSource(content.Rect{X: 10, Y: 10, W: 20, H: 20}, tr)
	if err != nil || r != (content.Rect{X: 10, Y: 10, W: 20, H: 20}) {
		t.Fatalf("%+v %v", r, err)
	}
	for _, b := range []content.Rect{{X: -1, Y: 0, W: 5, H: 5}, {X: 0, Y: 0, W: 0, H: 5}, {X: 1530, Y: 0, W: 10, H: 5}, {X: 0, Y: 1150, W: 5, H: 5}} {
		if _, err := MapToSource(b, whole(4000, 3000, 1536, 1152)); err == nil {
			t.Fatalf("box %+v must be rejected", b)
		}
	}
}

func TestSelectBoundsFiltersAndOrders(t *testing.T) {
	tr := whole(2000, 1000, 2000, 1000)
	raw := []RawDetection{
		{Label: "face", Box: content.Rect{X: 0, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreNone},
		{Label: "face", Box: content.Rect{X: 100, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreModelConfidence, RawScore: f(0.4)},
		{Label: "person", Box: content.Rect{X: 300, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreModelConfidence, RawScore: f(0.9)},
		{Label: "face", Box: content.Rect{X: 0, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreNone},               // duplicate
		{Label: "face", Box: content.Rect{X: 500, Y: 0, W: 5, H: 100}, ScoreKind: evidence.ScoreNone},               // too small
		{Label: "face", Box: content.Rect{X: 1990, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreNone},            // outside
		{Label: "celebrity", Box: content.Rect{X: 0, Y: 0, W: 50, H: 50}, ScoreKind: evidence.ScoreNone},            // unknown label
		{Label: "face", Box: content.Rect{X: 0, Y: 0, W: 50, H: 50}, ScoreKind: evidence.ScoreNone, RawScore: f(1)}, // score/kind mismatch
		{Label: "object", Box: content.Rect{X: 700, Y: 0, W: 100, H: 100}, ScoreKind: evidence.ScoreNone},
	}
	p := DefaultPolicy()
	p.MaxRegions = 3
	sel, err := Select(raw, tr, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(sel.Regions) != 3 || sel.Rejected != 3 || sel.Filtered != 2 || sel.Truncated != 1 {
		t.Fatalf("%+v", sel)
	}
	if sel.Regions[0].Label != "person" || sel.Regions[1].RawScore == nil || *sel.Regions[1].RawScore != 0.4 ||
		sel.Regions[2].Box.X != 0 || sel.Regions[0].Key != "r01" || sel.Regions[2].Key != "r03" {
		t.Fatalf("order %+v", sel.Regions)
	}
	p.Labels = []string{"face"}
	sel, _ = Select(raw, tr, p)
	for _, r := range sel.Regions {
		if r.Label != "face" {
			t.Fatal("label filter")
		}
	}
	if _, err := Select(make([]RawDetection, MaxRawDetections+1), tr, p); err == nil {
		t.Fatal("too many raw detections")
	}
	if (Policy{MaxRegions: MaxRegions + 1, MinSidePx: 1}).Validate() == nil {
		t.Fatal("max regions bound")
	}
}

func TestSelectedModes(t *testing.T) {
	acg := &provider.Classification{Domain: "acg"}
	photoChar := &provider.Classification{Domain: "general", Subjects: []string{"character"}}
	land := &provider.Classification{Domain: "general", Subjects: []string{"landscape"}}
	for _, c := range []struct {
		m    SelectionMode
		cls  *provider.Classification
		want bool
	}{{ModeAlways, nil, true}, {ModeNever, acg, false}, {ModeCharacters, nil, false}, {ModeCharacters, acg, true},
		{ModeCharacters, photoChar, true}, {ModeCharacters, land, false}} {
		if got, why := Selected(c.m, c.cls); got != c.want || why == "" {
			t.Fatalf("%s %+v: %v %s", c.m, c.cls, got, why)
		}
	}
}

func TestDetectorInfoAndKeys(t *testing.T) {
	if (DetectorInfo{ID: "synthetic-fixed.v1", Kind: KindSynthetic, Version: "1", Remote: true}).Validate() == nil {
		t.Fatal("synthetic cannot be remote")
	}
	if k := ArtifactRegionKey("0123456789abcdef", "r02"); k != "rs01234567-r02" {
		t.Fatal(k)
	}
}
