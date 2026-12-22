package regions

import (
	"context"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
)

// SyntheticDetectorID identifies the fixed-rectangle detector.
const SyntheticDetectorID = "synthetic-fixed.v1"

// Fraction is a rectangle as fractions (0..1) of the input image.
type Fraction struct{ X, Y, W, H float64 }

// DefaultSyntheticRects are two fixed rectangles: the centered half and
// the upper-left quarter.
var DefaultSyntheticRects = []Fraction{{0.25, 0.25, 0.5, 0.5}, {0, 0, 0.5, 0.5}}

// SyntheticDetector returns fixed rectangles. It exercises the region
// transport (crop, artifact, embedding, observation) and is always
// labeled synthetic: its sets are never reported as detections.
type SyntheticDetector struct {
	Rects []Fraction
}

// Info implements regions.Detector.
func (s SyntheticDetector) Info() regions.DetectorInfo {
	return regions.DetectorInfo{ID: SyntheticDetectorID, Kind: regions.KindSynthetic, Version: "fixed-fractions.v1"}
}

// Detect implements regions.Detector: the rectangles in input pixels
// (label "other", no score).
func (s SyntheticDetector) Detect(_ context.Context, req regions.DetectRequest) (regions.DetectResult, error) {
	rects := s.Rects
	if len(rects) == 0 {
		rects = DefaultSyntheticRects
	}
	w, h := req.Input.OutputWidth, req.Input.OutputHeight
	if w < 1 || h < 1 {
		return regions.DetectResult{}, fmt.Errorf("synthetic detector: input geometry is missing")
	}
	var out regions.DetectResult
	for _, f := range rects {
		x, y := int(f.X*float64(w)), int(f.Y*float64(h))
		r := content.Rect{X: x, Y: y, W: min(max(1, int(f.W*float64(w))), w-x), H: min(max(1, int(f.H*float64(h))), h-y)}
		out.Detections = append(out.Detections, regions.RawDetection{Label: "other", Box: r, ScoreKind: evidence.ScoreNone})
	}
	return out, nil
}

var _ regions.Detector = SyntheticDetector{}
