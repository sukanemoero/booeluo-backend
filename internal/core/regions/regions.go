// Package regions defines the versioned region detection contract (S4):
// what a detector returns, how its boxes are mapped back to the oriented
// source image through a recorded transform, the bounded and conditional
// selection of regions, and the records the region workflow persists.
//
// Rules:
//   - A detector sees one input image (a derivative of the verified stored
//     revision) and returns boxes in that input image's pixel coordinates.
//     The application maps them to oriented source coordinates with the
//     input's content.Transform (MapToSource). A box outside the input or
//     degenerate is rejected, never silently repaired; a detector cannot
//     name a different image, a path or a URL.
//   - The boxes are proposals. No detector result is treated as verified
//     detection quality; scores keep their kind (evidence.ScoreKind) and are
//     never converted into a probability.
//   - A synthetic detector (fixed rectangles) exercises transport only. Its
//     sets and regions are marked Synthetic and it is never reported as a
//     detector success (Set.Detected is false).
//   - Fan-out is bounded: at most Policy.MaxRegions regions (hard limit
//     MaxRegions) per detection run, chosen deterministically.
//   - Region detection is an optional branch: whole-image analysis never
//     depends on it.
//
// The package has no infrastructure dependency.
package regions

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// ContractVersion versions the detection contract (box semantics, labels,
// mapping, selection). A change is a new version.
const ContractVersion = "region-detect.v1"

// Bounds.
const (
	// MaxRegions is the hard bound of regions per detection run (equal to
	// the runtime's fan-out bound).
	MaxRegions = jobs.MaxFanOutChildren
	// DefaultMaxRegions is the default fan-out bound.
	DefaultMaxRegions = 8
	// MaxRawDetections bounds what a detector may return before
	// selection.
	MaxRawDetections = 64
	// DefaultMinSidePx drops boxes whose oriented side is smaller.
	DefaultMinSidePx = 16
)

// DetectorKind is how a detector works.
type DetectorKind string

// Detector kinds.
const (
	// KindSynthetic: fixed rectangles, no detection (transport tests).
	KindSynthetic DetectorKind = "synthetic"
	// KindVLM: a vision-language model asked for constrained JSON boxes.
	KindVLM DetectorKind = "vlm"
	// KindLocal: a local model (for example a CPU ONNX detector).
	KindLocal DetectorKind = "local"
)

// Valid reports whether k is known.
func (k DetectorKind) Valid() bool {
	return k == KindSynthetic || k == KindVLM || k == KindLocal
}

// Labels is the closed region label vocabulary.
var Labels = []string{"face", "person", "character", "animal", "object", "text", "other"}

// ValidLabel reports whether l is in the vocabulary.
func ValidLabel(l string) bool { return slices.Contains(Labels, l) }

// DetectorInfo identifies a detector implementation (bound into every
// set it produces).
type DetectorInfo struct {
	// ID is a stable detector id, e.g. "synthetic-fixed.v1" or the
	// provider profile id of a VLM detector.
	ID      string
	Kind    DetectorKind
	Version string
	// Remote: the detector sends image bytes to an external service (the
	// external transfer approval and the budget gate apply).
	Remote bool
}

// Validate checks the info.
func (d DetectorInfo) Validate() error {
	if !content.ValidID(d.ID) || !d.Kind.Valid() || !content.ValidVersion(d.Version) {
		return fmt.Errorf("%w: detector info is invalid", jobs.ErrInvalidArgument)
	}
	if d.Kind == KindSynthetic && d.Remote {
		return fmt.Errorf("%w: a synthetic detector is never remote", jobs.ErrInvalidArgument)
	}
	return nil
}

// ScoreKinds are the score kinds a detector may report (raw, never
// converted into a probability).
var ScoreKinds = []evidence.ScoreKind{evidence.ScoreNone, evidence.ScoreModelConfidence, evidence.ScoreTaggerProbability, evidence.ScoreRank}

// RawDetection is one box in the detector input's pixel coordinates.
type RawDetection struct {
	Label     string
	Box       content.Rect
	ScoreKind evidence.ScoreKind
	RawScore  *float64
}

// DetectRequest is one detection over one input image.
type DetectRequest struct {
	Ref content.RevisionRef
	// Input is the transform of the input image relative to the oriented
	// source (whole derivative: Crop nil).
	Input content.Transform
	// Image is the input bytes (nil for a synthetic detector, which only
	// needs the geometry).
	Image *provider.Image
	// MaxDetections bounds the output (<= MaxRawDetections).
	MaxDetections int
}

// DetectResult is a detector's raw output.
type DetectResult struct {
	Detections []RawDetection
	// Info is the provider call metadata (remote detectors only).
	Info provider.CallInfo
}

// Detector detects regions in one input image.
type Detector interface {
	Info() DetectorInfo
	Detect(ctx context.Context, req DetectRequest) (DetectResult, error)
}

// MapToSource maps a box in the input image's pixels to oriented source
// pixels through t. The box must lie inside the input image and have a
// positive size. The mapped box is rounded outward and clamped to the
// input's source area, so it always covers the proposed pixels.
func MapToSource(b content.Rect, t content.Transform) (content.Rect, error) {
	if err := t.Validate(); err != nil {
		return content.Rect{}, err
	}
	if b.W < 1 || b.H < 1 || b.X < 0 || b.Y < 0 || b.X+b.W > t.OutputWidth || b.Y+b.H > t.OutputHeight {
		return content.Rect{}, fmt.Errorf("%w: box %+v is outside the %dx%d input", jobs.ErrInvalidArgument, b, t.OutputWidth, t.OutputHeight)
	}
	area := content.Rect{X: 0, Y: 0, W: t.SourceWidth, H: t.SourceHeight}
	if t.Crop != nil {
		// The input covers the crop expanded by the padding, clamped to
		// the source (imaging.PaddedRect).
		c, p := *t.Crop, t.PaddingPx
		x0, y0 := max(0, c.X-p), max(0, c.Y-p)
		x1, y1 := min(t.SourceWidth, c.X+c.W+p), min(t.SourceHeight, c.Y+c.H+p)
		area = content.Rect{X: x0, Y: y0, W: x1 - x0, H: y1 - y0}
	}
	sx := float64(area.W) / float64(t.OutputWidth)
	sy := float64(area.H) / float64(t.OutputHeight)
	x0 := area.X + int(math.Floor(float64(b.X)*sx))
	y0 := area.Y + int(math.Floor(float64(b.Y)*sy))
	x1 := area.X + int(math.Ceil(float64(b.X+b.W)*sx))
	y1 := area.Y + int(math.Ceil(float64(b.Y+b.H)*sy))
	x1, y1 = min(x1, area.X+area.W), min(y1, area.Y+area.H)
	r := content.Rect{X: x0, Y: y0, W: x1 - x0, H: y1 - y0}
	if r.W < 1 || r.H < 1 {
		return content.Rect{}, fmt.Errorf("%w: mapped box is empty", jobs.ErrInvalidArgument)
	}
	return r, nil
}

// Policy bounds and filters the selected regions.
type Policy struct {
	// MaxRegions is the fan-out bound (1..MaxRegions).
	MaxRegions int
	// MinSidePx drops boxes whose oriented width or height is smaller.
	MinSidePx int
	// Labels restricts accepted labels (empty: every label).
	Labels []string
}

// DefaultPolicy returns the default policy.
func DefaultPolicy() Policy {
	return Policy{MaxRegions: DefaultMaxRegions, MinSidePx: DefaultMinSidePx}
}

// Validate checks the policy.
func (p Policy) Validate() error {
	if p.MaxRegions < 1 || p.MaxRegions > MaxRegions {
		return fmt.Errorf("%w: max regions must be 1..%d", jobs.ErrInvalidArgument, MaxRegions)
	}
	if p.MinSidePx < 1 || p.MinSidePx > content.MaxImageDimension {
		return fmt.Errorf("%w: min side must be positive", jobs.ErrInvalidArgument)
	}
	for _, l := range p.Labels {
		if !ValidLabel(l) {
			return fmt.Errorf("%w: unknown label %q", jobs.ErrInvalidArgument, l)
		}
	}
	return nil
}

// Detection is a selected region in oriented source coordinates.
type Detection struct {
	// Key is the region key within its set ("r01".."r64"), assigned in
	// selection order.
	Key       string
	Label     string
	Box       content.Rect
	ScoreKind evidence.ScoreKind
	RawScore  *float64
}

// Selection is the outcome of Select.
type Selection struct {
	Regions []Detection
	// Rejected counts invalid boxes (outside the input, degenerate,
	// unknown label, invalid score); Filtered counts valid boxes dropped by
	// policy (too small, label not allowed, duplicates); Truncated counts
	// boxes beyond MaxRegions.
	Rejected, Filtered, Truncated int
}

// Select validates raw detections, maps them to oriented source
// coordinates, filters them by policy, drops exact duplicates and keeps at
// most p.MaxRegions, ordered by score (higher first; unscored after
// scored, in detector order) and keyed r01, r02, ...
func Select(raw []RawDetection, t content.Transform, p Policy) (Selection, error) {
	if err := p.Validate(); err != nil {
		return Selection{}, err
	}
	if err := t.Validate(); err != nil {
		return Selection{}, err
	}
	if len(raw) > MaxRawDetections {
		return Selection{}, fmt.Errorf("%w: %d detections exceed %d", jobs.ErrInvalidArgument, len(raw), MaxRawDetections)
	}
	type cand struct {
		d   Detection
		idx int
	}
	var sel Selection
	var cands []cand
	seen := map[content.Rect]bool{}
	for i, r := range raw {
		if !ValidLabel(r.Label) || !slices.Contains(ScoreKinds, r.ScoreKind) || (r.ScoreKind == evidence.ScoreNone) != (r.RawScore == nil) ||
			(r.RawScore != nil && (math.IsNaN(*r.RawScore) || math.IsInf(*r.RawScore, 0))) {
			sel.Rejected++
			continue
		}
		box, err := MapToSource(r.Box, t)
		if err != nil {
			sel.Rejected++
			continue
		}
		if box.W < p.MinSidePx || box.H < p.MinSidePx || (len(p.Labels) > 0 && !slices.Contains(p.Labels, r.Label)) || seen[box] {
			sel.Filtered++
			continue
		}
		seen[box] = true
		cands = append(cands, cand{d: Detection{Label: r.Label, Box: box, ScoreKind: r.ScoreKind, RawScore: r.RawScore}, idx: i})
	}
	slices.SortStableFunc(cands, func(a, b cand) int {
		as, bs := a.d.RawScore, b.d.RawScore
		switch {
		case as != nil && bs != nil && *as != *bs:
			return cmp.Compare(*bs, *as)
		case as != nil && bs == nil:
			return -1
		case as == nil && bs != nil:
			return 1
		}
		return cmp.Compare(a.idx, b.idx)
	})
	if len(cands) > p.MaxRegions {
		sel.Truncated = len(cands) - p.MaxRegions
		cands = cands[:p.MaxRegions]
	}
	for i, c := range cands {
		c.d.Key = RegionKey(i)
		sel.Regions = append(sel.Regions, c.d)
	}
	return sel, nil
}

// RegionKey is the key of the i-th selected region (0-based).
func RegionKey(i int) string { return fmt.Sprintf("r%02d", i+1) }

// ArtifactRegionKey is the artifacts.region_key of a region crop: it
// binds the crop to its detection set, so crops of different detection
// runs never share an identity.
func ArtifactRegionKey(setID, key string) string {
	if len(setID) >= 8 {
		setID = setID[:8]
	}
	return "rs" + setID + "-" + key
}

// SelectionMode decides whether the region branch runs for an image.
type SelectionMode string

// Selection modes.
const (
	// ModeAlways: run region detection for every image; the v2 comparison
	// origin still has to be eligible for fictional-character analysis.
	ModeAlways SelectionMode = "always"
	// ModeCharacters: v2 uses explicit visible subject counts. Existing v1
	// observations keep the old acg/mixed/character selection rule.
	ModeCharacters SelectionMode = "characters"
	// ModeNever: never run (the branch records not_selected).
	ModeNever SelectionMode = "never"
)

// Valid reports whether m is known.
func (m SelectionMode) Valid() bool {
	return m == ModeAlways || m == ModeCharacters || m == ModeNever
}

// Selected decides the branch condition. cls is the latest vision
// classification (nil when vision did not run or failed: then only
// ModeAlways selects). It returns the decision and a short reason code.
func Selected(m SelectionMode, cls *provider.Classification) (bool, string) {
	switch m {
	case ModeAlways:
		return true, "mode_always"
	case ModeCharacters:
		if cls == nil {
			return false, "classification_missing"
		}
		if u := cls.Understanding; u != nil {
			if u.RealPersonCount.Positive() || u.FictionalCharacterCount.Positive() {
				return true, "classification_visible_people"
			}
			if u.RealPersonCount != provider.CountNone || u.FictionalCharacterCount != provider.CountNone {
				return false, "classification_people_unknown"
			}
			return false, "classification_no_people"
		}
		if cls.Domain == "acg" || cls.Domain == "mixed" || slices.Contains(cls.Subjects, "character") {
			return true, "classification_characters"
		}
		return false, "classification_no_characters"
	}
	return false, "mode_never"
}

// SelectedComparison is stricter than region detection for v2 origins.
// Never send a known or potentially real-person origin into the automatic
// fictional-character comparison path. Existing v1 decisions are unchanged;
// the pair adapter's real-person and external-transfer guards remain required.
func SelectedComparison(m SelectionMode, cls *provider.Classification) (bool, string) {
	if !m.Valid() || m == ModeNever {
		return false, "mode_never"
	}
	if cls != nil && cls.Understanding != nil {
		u := cls.Understanding
		if u.RealPersonCount != provider.CountNone {
			return false, "comparison_real_people_or_unknown"
		}
		if !u.FictionalCharacterCount.Positive() || (cls.Domain != "acg" && cls.Domain != "mixed") {
			return false, "comparison_no_eligible_fictional_character"
		}
		return true, "comparison_fictional_character"
	}
	return Selected(m, cls)
}

// Outcome is a detection set's outcome (the fan-out decision).
type Outcome = jobs.BranchOutcome

// Set is one persisted detection run over one revision.
type Set struct {
	ID              string
	Ref             content.RevisionRef
	ContractVersion string
	Detector        DetectorInfo
	// InputArtifactID is the detector input derivative ("" for synthetic
	// detection, which needs no image).
	InputArtifactID string
	InputTransform  content.Transform
	Outcome         jobs.BranchOutcome
	// Reason explains the outcome (selection reason or "detected").
	Reason string
	// Synthetic: fixed rectangles, not a detection. Detected is true only
	// for a real detector that ran (never for synthetic sets).
	Synthetic bool
	Detected  bool
	Policy    Policy
	// Counts of Select.
	Rejected, Filtered, Truncated int
	// RequestRef is the provider request record (remote detectors).
	RequestRef      string
	JobID           string
	StepID          string
	CreatedAt       time.Time
	Regions         []Region
	SubjectBindings []SubjectRegionBinding
}

// Region is one persisted region.
type Region struct {
	ID        string
	SetID     string
	Detection Detection
	Synthetic bool
	// Output is set once the region's child step committed.
	Output *Output
}

// EmbeddingStatus is what happened to a region's embedding.
type EmbeddingStatus string

// Embedding statuses.
const (
	EmbeddingStored        EmbeddingStatus = "stored"
	EmbeddingDisabled      EmbeddingStatus = "disabled"
	EmbeddingNotApproved   EmbeddingStatus = "skipped_transfer_not_approved"
	EmbeddingNotApplicable EmbeddingStatus = "not_applicable"
)

// Output is what a region's analysis produced.
type Output struct {
	ArtifactID      string
	ObservationID   string
	VectorID        string
	EmbeddingStatus EmbeddingStatus
	CreatedAt       time.Time
}

// OutputCommit is what a region child step commits in one fenced
// transaction.
type OutputCommit struct {
	RegionID string
	Ref      content.RevisionRef
	// Profile is the crop's preprocessing profile (registered if new).
	Profile  content.PreprocessProfile
	Artifact content.Artifact
	// Observation is the region observation (the store fills in its
	// ArtifactID with the stored crop).
	Observation evidence.Observation
	Links       []evidence.Link
	// Vector is the region embedding, set exactly when EmbeddingStatus is
	// stored (the store fills in Input.ArtifactID).
	Vector          *vectors.Embedding
	EmbeddingStatus EmbeddingStatus
}

// Store is the persistence port of the region workflow
// (postgres.RegionStore).
type Store interface {
	CommitDetection(ctx context.Context, l jobs.Lease, set Set) (Set, error)
	// Region returns the region's set with only that region in Regions.
	Region(ctx context.Context, id string) (Set, error)
	CompleteRegion(ctx context.Context, l jobs.Lease, r OutputCommit) (Output, error)
}
