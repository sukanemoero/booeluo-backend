// Package attributes defines objective image attributes measured locally
// from a verified stored revision (S1 contract): oriented dimensions, the
// exact reduced aspect ratio, orientation, and brightness statistics, kept
// separately from the policy that maps them to bounded categories and
// technical tags.
//
// A Measurement is identified by (revision, algorithm version) and holds
// raw numbers; a Classification is identified by (measurement, policy
// version). Changing a threshold therefore creates a new classification
// without re-measuring, and never reruns any model call. A brightness
// category is a measured technical fact, not a semantic claim about the
// scene. Exact values stay queryable; only bounded categories become tags.
package attributes

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Orientation is the shape category of the oriented image.
type Orientation string

// Orientations.
const (
	Landscape Orientation = "landscape"
	Portrait  Orientation = "portrait"
	Square    Orientation = "square"
)

// OrientationOf returns the orientation of a w x h image.
func OrientationOf(w, h int) Orientation {
	switch {
	case w > h:
		return Landscape
	case w < h:
		return Portrait
	}
	return Square
}

// ReduceAspect returns w:h reduced by their greatest common divisor.
func ReduceAspect(w, h int) (num, den int) {
	a, b := w, h
	for b != 0 {
		a, b = b, a%b
	}
	if a == 0 {
		return 0, 0
	}
	return w / a, h / a
}

// AlphaMode records how transparency was handled when measuring.
type AlphaMode string

// Alpha modes.
const (
	AlphaOpaque AlphaMode = "opaque"
	// AlphaExcluded: fully transparent pixels were excluded and partially
	// transparent ones weighted by alpha.
	AlphaExcluded        AlphaMode = "transparent_excluded"
	AlphaCompositedBlack AlphaMode = "composited_black"
	AlphaCompositedWhite AlphaMode = "composited_white"
)

// ColorAssumption records the color handling of the measurement.
type ColorAssumption string

// Color assumptions.
const (
	ColorSRGB         ColorAssumption = "srgb"
	ColorICCConverted ColorAssumption = "icc_converted"
	ColorAssumedSRGB  ColorAssumption = "assumed_srgb"
	ColorUnknown      ColorAssumption = "unknown"
)

// Brightness holds relative luminance statistics in [0, 1] (the algorithm
// version states gamma/linearization).
type Brightness struct {
	Mean, Median, P05, P95, StdDev float64
}

// MaxExtraBytes bounds Measurement.Extra (contrast, saturation, palette...).
const MaxExtraBytes = 8 << 10

// Measurement is the raw, versioned measurement of one stored revision.
type Measurement struct {
	ID               string
	Source           content.RevisionRef
	AlgorithmVersion string
	// ExifOrientation is the orientation that was applied (1..8).
	ExifOrientation               int
	OrientedWidth, OrientedHeight int
	// AspectNum:AspectDen is the exact reduced ratio; AspectRatio their
	// quotient (float64(num)/float64(den)).
	AspectNum, AspectDen int
	AspectRatio          float64
	Orientation          Orientation
	AlphaMode            AlphaMode
	// OpaqueFraction is the share of pixels with non-zero alpha (1 for an
	// opaque image).
	OpaqueFraction float64
	Color          ColorAssumption
	// Brightness is nil exactly when nothing visible was measured
	// (OpaqueFraction == 0, a degenerate fully transparent image).
	Brightness *Brightness
	// Extra holds optional further raw measurements (JSON object).
	Extra json.RawMessage
}

// Validate checks internal consistency.
func (m Measurement) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: measurement: %s", jobs.ErrInvalidArgument, fmt.Sprintf(format, a...))
	}
	if err := m.Source.Validate(); err != nil {
		return err
	}
	if !content.ValidVersion(m.AlgorithmVersion) {
		return bad("algorithm version is invalid")
	}
	if m.ExifOrientation < 1 || m.ExifOrientation > 8 {
		return bad("exif orientation must be 1..8")
	}
	if m.OrientedWidth < 1 || m.OrientedHeight < 1 || m.OrientedWidth > 1_000_000 || m.OrientedHeight > 1_000_000 {
		return bad("oriented dimensions out of range")
	}
	if n, d := ReduceAspect(m.OrientedWidth, m.OrientedHeight); n != m.AspectNum || d != m.AspectDen {
		return bad("aspect %d:%d is not the reduced ratio %d:%d", m.AspectNum, m.AspectDen, n, d)
	}
	if m.AspectRatio != float64(m.AspectNum)/float64(m.AspectDen) {
		return bad("aspect ratio value does not match num/den")
	}
	if m.Orientation != OrientationOf(m.OrientedWidth, m.OrientedHeight) {
		return bad("orientation %q does not match the dimensions", m.Orientation)
	}
	switch m.AlphaMode {
	case AlphaOpaque, AlphaExcluded, AlphaCompositedBlack, AlphaCompositedWhite:
	default:
		return bad("unknown alpha mode %q", m.AlphaMode)
	}
	if !unit(m.OpaqueFraction) || (m.AlphaMode == AlphaOpaque && m.OpaqueFraction != 1) {
		return bad("opaque fraction must be in [0,1] (1 when opaque)")
	}
	switch m.Color {
	case ColorSRGB, ColorICCConverted, ColorAssumedSRGB, ColorUnknown:
	default:
		return bad("unknown color assumption %q", m.Color)
	}
	if (m.Brightness == nil) != (m.OpaqueFraction == 0) {
		return bad("brightness is absent exactly for a fully transparent image")
	}
	if b := m.Brightness; b != nil {
		for _, v := range []float64{b.Mean, b.Median, b.P05, b.P95, b.StdDev} {
			if !unit(v) {
				return bad("brightness statistics must be finite values in [0,1]")
			}
		}
		if b.P05 > b.Median || b.Median > b.P95 {
			return bad("brightness percentiles must be ordered")
		}
	}
	return content.ValidObject(m.Extra, MaxExtraBytes, "measurement extra")
}

// BrightnessClass is the bounded brightness category.
type BrightnessClass string

// Brightness classes.
const (
	Dark         BrightnessClass = "dark"
	Mid          BrightnessClass = "mid"
	Bright       BrightnessClass = "bright"
	Undetermined BrightnessClass = "undetermined"
)

// MaxTechnicalTags bounds the technical tags of one classification.
const MaxTechnicalTags = 32

var technicalTagRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_:()-]{0,63}$`)

// Classification maps one measurement to bounded categories under a policy
// version. TechnicalTags are proposals only; writing them to the Booru goes
// through the guarded writeback mechanism like every other tag.
type Classification struct {
	MeasurementID string
	PolicyVersion string
	Brightness    BrightnessClass
	Orientation   Orientation
	TechnicalTags []string
}

// Validate checks the classification.
func (c Classification) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: classification: %s", jobs.ErrInvalidArgument, fmt.Sprintf(format, a...))
	}
	if !content.ValidUUID(c.MeasurementID) {
		return bad("measurement id must be a lowercase UUID")
	}
	if !content.ValidVersion(c.PolicyVersion) {
		return bad("policy version is invalid")
	}
	switch c.Brightness {
	case Dark, Mid, Bright, Undetermined:
	default:
		return bad("unknown brightness class %q", c.Brightness)
	}
	switch c.Orientation {
	case Landscape, Portrait, Square:
	default:
		return bad("unknown orientation %q", c.Orientation)
	}
	if len(c.TechnicalTags) > MaxTechnicalTags {
		return bad("at most %d technical tags", MaxTechnicalTags)
	}
	seen := map[string]bool{}
	for _, t := range c.TechnicalTags {
		if !technicalTagRe.MatchString(t) || seen[t] {
			return bad("technical tag %q is invalid or duplicated", t)
		}
		seen[t] = true
	}
	return nil
}

// Technical tag score bases recorded with technical tag observations.
const (
	// BasisMeasured: the tag restates a measured fact (orientation,
	// aspect ratio).
	BasisMeasured = "measured"
	// BasisPolicy: the tag is a thresholded class of a measurement under
	// the classification policy version (brightness, transparency).
	BasisPolicy = "policy"
)

// TechnicalTagBasis returns the basis of a technical tag.
func TechnicalTagBasis(tag string) string {
	switch {
	case tag == "tech_landscape", tag == "tech_portrait", tag == "tech_square", strings.HasPrefix(tag, "tech_aspect_"):
		return BasisMeasured
	}
	return BasisPolicy
}

// Store persists measurements and classifications. Writes are fenced by
// the producing attempt's lease and idempotent on their identity.
type Store interface {
	PutMeasurement(ctx context.Context, l jobs.Lease, m Measurement) (stored Measurement, created bool, err error)
	PutClassification(ctx context.Context, l jobs.Lease, c Classification) (created bool, err error)
	Measurement(ctx context.Context, assetID string, revision int, algorithmVersion string) (Measurement, error)
}

func unit(v float64) bool { return !math.IsNaN(v) && v >= 0 && v <= 1 }
