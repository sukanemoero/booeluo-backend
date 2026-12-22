package attributes

import (
	"errors"
	"fmt"
	"math"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
)

// PolicyVersion names the classification rules below. The thresholds are
// PROVISIONAL defaults chosen against synthetic black/white/gray/gradient
// fixtures, not tuned on a real collection; changing any of them is a new
// policy version and recomputes classifications from the stored
// measurements without decoding again.
//
// Brightness (metric: mean linear relative luminance Y of visible pixels,
// alpha-weighted; see imaging.MeasureAlgorithmVersion):
//
//	Y mean < 0.06  -> dark   (about CIE L* < 29.5)
//	Y mean > 0.45  -> bright (about CIE L* > 72.9)
//	otherwise      -> mid
//	no brightness or visible share < 1% -> undetermined (never dark)
//
// Aspect: exact when the reduced ratio equals a common ratio (1:1, 5:4,
// 4:3, 3:2, 16:10, 16:9, 2:1, 21:9 and their portrait inverses);
// approximate when the ratio value is within 1% (relative) of one.
//
// Technical tag proposals (source computed, never written to the Booru by
// this module; colon-free names because "name:value" is metatag syntax in
// Booru searches):
//
//	tech_landscape | tech_portrait | tech_square
//	tech_aspect_<w>_<h> (exact) | tech_aspect_approx_<w>_<h>
//	tech_dark | tech_bright (no tag for mid or undetermined)
//	tech_transparent (some pixels are not fully opaque)
const PolicyVersion = "attributes-policy.v1-provisional"

// Policy holds the classification thresholds.
type Policy struct {
	DarkBelow      float64
	BrightAbove    float64
	MinVisible     float64
	RatioTolerance float64
}

// DefaultPolicy returns the provisional policy.
func DefaultPolicy() Policy {
	return Policy{DarkBelow: 0.06, BrightAbove: 0.45, MinVisible: 0.01, RatioTolerance: 0.01}
}

// Validate checks the thresholds.
func (p Policy) Validate() error {
	if !(p.DarkBelow > 0 && p.DarkBelow < p.BrightAbove && p.BrightAbove < 1) || p.MinVisible < 0 || p.MinVisible > 1 ||
		p.RatioTolerance < 0 || p.RatioTolerance > 0.1 {
		return errors.New("attributes: policy thresholds out of range")
	}
	return nil
}

type ratio struct{ w, h int }

// commonRatios are landscape forms; portrait inverses are derived.
var commonRatios = []ratio{{1, 1}, {5, 4}, {4, 3}, {3, 2}, {16, 10}, {16, 9}, {2, 1}, {21, 9}}

// RatioBucket returns the common ratio of an oriented w:h ratio (num:den
// reduced) and whether it is exact. ok is false when none is within
// tolerance.
func RatioBucket(num, den int, tol float64) (w, h int, exact, ok bool) {
	v := float64(num) / float64(den)
	best, bestErr := ratio{}, math.Inf(1)
	for _, r := range commonRatios {
		for _, c := range []ratio{r, {r.h, r.w}} {
			if reduced(c) == (ratio{num, den}) {
				return c.w, c.h, true, true
			}
			cv := float64(c.w) / float64(c.h)
			if e := math.Abs(v-cv) / cv; e < bestErr {
				best, bestErr = c, e
			}
		}
	}
	if bestErr <= tol {
		return best.w, best.h, false, true
	}
	return 0, 0, false, false
}

func reduced(r ratio) ratio {
	a, b := r.w, r.h
	for b != 0 {
		a, b = b, a%b
	}
	return ratio{r.w / a, r.h / a}
}

// Classify maps a measurement to bounded categories and technical tag
// proposals under p.
func Classify(m coreattr.Measurement, measurementID string, p Policy) (coreattr.Classification, error) {
	if err := p.Validate(); err != nil {
		return coreattr.Classification{}, err
	}
	c := coreattr.Classification{MeasurementID: measurementID, PolicyVersion: PolicyVersion, Orientation: m.Orientation,
		Brightness: coreattr.Undetermined}
	switch b := m.Brightness; {
	case b == nil || m.OpaqueFraction < p.MinVisible:
	case b.Mean < p.DarkBelow:
		c.Brightness = coreattr.Dark
	case b.Mean > p.BrightAbove:
		c.Brightness = coreattr.Bright
	default:
		c.Brightness = coreattr.Mid
	}
	c.TechnicalTags = append(c.TechnicalTags, "tech_"+string(m.Orientation))
	if w, h, exact, ok := RatioBucket(m.AspectNum, m.AspectDen, p.RatioTolerance); ok {
		switch {
		case exact && w == 1 && h == 1: // already tech_square
		case exact:
			c.TechnicalTags = append(c.TechnicalTags, fmt.Sprintf("tech_aspect_%d_%d", w, h))
		default:
			c.TechnicalTags = append(c.TechnicalTags, fmt.Sprintf("tech_aspect_approx_%d_%d", w, h))
		}
	}
	switch c.Brightness {
	case coreattr.Dark:
		c.TechnicalTags = append(c.TechnicalTags, "tech_dark")
	case coreattr.Bright:
		c.TechnicalTags = append(c.TechnicalTags, "tech_bright")
	}
	if m.OpaqueFraction < 1 || m.AlphaMode != coreattr.AlphaOpaque {
		c.TechnicalTags = append(c.TechnicalTags, "tech_transparent")
	}
	if measurementID != "" {
		if err := c.Validate(); err != nil {
			return coreattr.Classification{}, err
		}
	}
	return c, nil
}
