// Package comparison defines the ACG multi-image comparison contract
// (S4): bounded candidate pairs taken from an existing retrieval
// candidate set, a comparison provider that sees the actual images and
// returns separate same-character and same-work judgments with
// supporting/conflicting/unobservable evidence, and the policy applied
// before the judgments become evidence records.
//
// Rules:
//   - Pairs are planned from a bounded candidate set: the origin image
//     against at most MaxPairs candidates in retrieval order. Never all
//     pairs of a collection and never candidate-to-candidate pairs.
//   - Fictional characters and works only. The provider must report
//     whether a real person appears; then both judgments are forced to
//     inconclusive and no evidence is kept (no true-person identity
//     recognition).
//   - Character and work are separate judgments; each may be
//     inconclusive. Style, background or palette alone never establishes
//     either identity (ApplyPolicy downgrades such a likely_same), and a
//     shared character does not establish the same work. Symmetrically, a
//     different character does not establish a different work (v2).
//   - The application binds image identities; the model only chooses
//     among closed vocabularies and bounded untrusted notes.
//   - A judgment is pairwise evidence. Nothing merges entities
//     transitively; likely_same at most proposes a human review.
//   - Raw confidence is kept as model_confidence_uncalibrated (nullable),
//     never as a probability.
//
// The package has no infrastructure dependency.
package comparison

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// ContractVersion versions the request/response contract and policy.
const ContractVersion = "acg-compare.v1"

// PolicyVersion versions ApplyPolicy.
const PolicyVersion = "acg-compare-policy.v2"

// Bounds.
const (
	DefaultMaxPairs = 4
	MaxPairs        = 16
	MaxEvidence     = 16
	MaxNoteRunes    = 200
	// MaxEvidencePerDimension caps the evidence items kept per dimension
	// after exact duplicates are removed (NormalizeEvidence).
	MaxEvidencePerDimension = 6
	// MaxRawEvidence bounds the raw evidence list a provider may return
	// before normalization; a longer list is invalid output.
	MaxRawEvidence = 64
)

// EvidenceNormalizationVersion versions NormalizeEvidence.
const EvidenceNormalizationVersion = "acg-evidence-norm.v1"

// Verdict is a pairwise judgment.
type Verdict string

// Verdicts.
const (
	LikelySame      Verdict = "likely_same"
	LikelyDifferent Verdict = "likely_different"
	Inconclusive    Verdict = "inconclusive"
)

// Verdicts lists the vocabulary.
var Verdicts = []string{string(LikelySame), string(LikelyDifferent), string(Inconclusive)}

// Dimension is what a judgment is about.
type Dimension string

// Dimensions.
const (
	DimCharacter Dimension = "character"
	DimWork      Dimension = "work"
)

// Relation of an evidence item to a judgment.
type Relation string

// Relations.
const (
	Supporting   Relation = "supporting"
	Conflicting  Relation = "conflicting"
	Unobservable Relation = "unobservable"
)

// Cues is the closed vocabulary of visual cues.
var Cues = []string{"face_features", "hair", "eyes", "outfit", "accessory", "body_build", "species_traits",
	"color_scheme", "art_style", "background", "text_or_logo", "franchise_marker", "other"}

// weakCues never establish an identity on their own.
var weakCues = []string{"color_scheme", "art_style", "background", "other"}

// workCues can support the same work (a shared character alone cannot)
// and, as conflicting items, a different work.
var workCues = []string{"text_or_logo", "franchise_marker"}

// ImageSides is the vocabulary of which image an evidence item refers to.
var ImageSides = []string{"a", "b", "both"}

// Evidence is one evidence item.
type Evidence struct {
	Dimension Dimension `json:"dimension"`
	Relation  Relation  `json:"relation"`
	Cue       string    `json:"cue"`
	Image     string    `json:"image"`
	// Note is untrusted model text (bounded, never interpreted).
	Note string `json:"note,omitempty"`
}

// Judgment is one dimension's verdict.
type Judgment struct {
	Dimension Dimension `json:"dimension"`
	Verdict   Verdict   `json:"verdict"`
	// Confidence is the model's uncalibrated self-reported confidence in
	// [0, 1] (nil when not given).
	Confidence *float64 `json:"confidence,omitempty"`
	// Adjustment names the policy rule that changed the model's verdict
	// ("" when unchanged); ModelVerdict keeps the original.
	Adjustment   string  `json:"adjustment,omitempty"`
	ModelVerdict Verdict `json:"model_verdict"`
}

// Result is a validated comparison.
type Result struct {
	RealPersonDetected bool
	Character          Judgment
	Work               Judgment
	Evidence           []Evidence
	// Dropped counts the raw evidence items NormalizeEvidence removed
	// (provenance; the kept list is Evidence).
	Dropped EvidenceDrop
	Info    provider.CallInfo
}

// EvidenceDrop counts the evidence items removed by NormalizeEvidence.
type EvidenceDrop struct {
	// Duplicates are exact repeats of an earlier item (same dimension,
	// relation, cue, image side and cleaned note).
	Duplicates int `json:"duplicates"`
	// OverCap are distinct items beyond MaxEvidencePerDimension.
	OverCap int `json:"over_cap"`
}

// Total is the number of removed items.
func (d EvidenceDrop) Total() int { return d.Duplicates + d.OverCap }

// policyRelevant reports whether e can decide the policy of its
// dimension: a conflicting item with a strong cue, or a supporting item
// that can establish likely_same (strong cue for character, work cue for
// work).
func policyRelevant(e Evidence) (conflict, support bool) {
	switch e.Relation {
	case Conflicting:
		return !slices.Contains(weakCues, e.Cue), false
	case Supporting:
		if e.Dimension == DimWork {
			return false, slices.Contains(workCues, e.Cue)
		}
		return false, !slices.Contains(weakCues, e.Cue)
	}
	return false, false
}

// NormalizeEvidence removes exact duplicate items (first occurrence kept)
// and keeps at most MaxEvidencePerDimension distinct items per dimension,
// in the model's order. When a dimension is over the cap, its first
// policy-deciding conflicting item and its first policy-deciding
// supporting item are always kept, so ApplyPolicy reaches the same
// verdict on the normalized list as on the full list. The removed counts
// are returned for provenance. Notes are compared as given (callers clean
// them first).
func NormalizeEvidence(in []Evidence) ([]Evidence, EvidenceDrop) {
	var drop EvidenceDrop
	seen := make(map[Evidence]bool, len(in))
	uniq := make([]Evidence, 0, len(in))
	for _, e := range in {
		if seen[e] {
			drop.Duplicates++
			continue
		}
		seen[e] = true
		uniq = append(uniq, e)
	}
	keep := make([]bool, len(uniq))
	for _, dim := range []Dimension{DimCharacter, DimWork} {
		var idx []int
		for i, e := range uniq {
			if e.Dimension == dim {
				idx = append(idx, i)
			}
		}
		if len(idx) <= MaxEvidencePerDimension {
			for _, i := range idx {
				keep[i] = true
			}
			continue
		}
		n := 0
		reserve := func(pick func(Evidence) bool) {
			for _, i := range idx {
				if pick(uniq[i]) {
					if !keep[i] {
						keep[i] = true
						n++
					}
					return
				}
			}
		}
		reserve(func(e Evidence) bool { c, _ := policyRelevant(e); return c })
		reserve(func(e Evidence) bool { _, s := policyRelevant(e); return s })
		if dim == DimWork {
			reserve(func(e Evidence) bool { return e.Relation == Conflicting && slices.Contains(workCues, e.Cue) })
		}
		for _, i := range idx {
			if n == MaxEvidencePerDimension {
				break
			}
			if !keep[i] {
				keep[i] = true
				n++
			}
		}
		drop.OverCap += len(idx) - n
	}
	out := make([]Evidence, 0, len(uniq))
	for i, e := range uniq {
		if keep[i] {
			out = append(out, e)
		}
	}
	return out, drop
}

// Request carries the two actual images.
type Request struct {
	A, B provider.Image
}

// Comparer compares two images.
type Comparer interface {
	Compare(ctx context.Context, req Request) (Result, error)
}

// ValidateResult checks the vocabularies and bounds of a result.
func ValidateResult(r Result) error {
	bad := func(f string, a ...any) error {
		return fmt.Errorf("%w: comparison: %s", jobs.ErrInvalidArgument, fmt.Sprintf(f, a...))
	}
	for _, j := range []struct {
		j   Judgment
		dim Dimension
	}{{r.Character, DimCharacter}, {r.Work, DimWork}} {
		if j.j.Dimension != j.dim || !slices.Contains(Verdicts, string(j.j.Verdict)) ||
			(j.j.ModelVerdict != "" && !slices.Contains(Verdicts, string(j.j.ModelVerdict))) {
			return bad("invalid %s judgment", j.dim)
		}
		if c := j.j.Confidence; c != nil && (math.IsNaN(*c) || *c < 0 || *c > 1) {
			return bad("confidence must be in [0, 1]")
		}
	}
	if len(r.Evidence) > MaxEvidence {
		return bad("at most %d evidence items", MaxEvidence)
	}
	if r.Dropped.Duplicates < 0 || r.Dropped.OverCap < 0 || r.Dropped.Total() > MaxRawEvidence {
		return bad("dropped evidence counts out of range")
	}
	return ValidateEvidenceItems(r.Evidence)
}

// ValidateEvidenceItems checks the vocabularies and note bounds of
// evidence items (not their count). Providers validate the raw list with
// it before NormalizeEvidence, so a removed item cannot hide invalid
// output.
func ValidateEvidenceItems(ev []Evidence) error {
	bad := func(f string, a ...any) error {
		return fmt.Errorf("%w: comparison: %s", jobs.ErrInvalidArgument, fmt.Sprintf(f, a...))
	}
	for _, e := range ev {
		if e.Dimension != DimCharacter && e.Dimension != DimWork {
			return bad("evidence dimension %q", e.Dimension)
		}
		if e.Relation != Supporting && e.Relation != Conflicting && e.Relation != Unobservable {
			return bad("evidence relation %q", e.Relation)
		}
		if !slices.Contains(Cues, e.Cue) || !slices.Contains(ImageSides, e.Image) {
			return bad("evidence cue or image side out of vocabulary")
		}
		if utf8.RuneCountInString(e.Note) > MaxNoteRunes || !utf8.ValidString(e.Note) {
			return bad("evidence note too long")
		}
	}
	return nil
}

// CleanNote bounds and sanitizes an untrusted note: control characters
// become spaces, whitespace is collapsed, the length is capped.
func CleanNote(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return ' '
		}
		return r
	}, s)
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) > MaxNoteRunes {
		s = string([]rune(s)[:MaxNoteRunes])
	}
	return s
}

// ApplyPolicy applies the versioned comparison policy to a validated
// model result and returns the adjusted result. ModelVerdict always keeps
// the model's original verdict.
//
//   - real person reported: both judgments inconclusive, evidence dropped;
//   - likely_same without a supporting item of a strong cue for that
//     dimension: inconclusive (style_or_background_only);
//   - work likely_same needs a supporting work item with a work cue (a
//     shared character alone does not establish the same work);
//   - likely_same with a conflicting item of a strong cue for that
//     dimension: inconclusive (conflicting_evidence);
//   - work likely_different needs a conflicting work item with a work cue
//     (a different character alone does not establish a different work):
//     otherwise inconclusive (no_work_specific_conflict). (v2)
func ApplyPolicy(r Result) Result {
	for _, j := range []*Judgment{&r.Character, &r.Work} {
		if j.ModelVerdict == "" {
			j.ModelVerdict = j.Verdict
		}
	}
	if r.RealPersonDetected {
		r.Evidence = nil
		for _, j := range []*Judgment{&r.Character, &r.Work} {
			j.Verdict, j.Adjustment, j.Confidence = Inconclusive, "real_person_excluded", nil
		}
		return r
	}
	has := func(dim Dimension, rel Relation, ok func(cue string) bool) bool {
		return slices.ContainsFunc(r.Evidence, func(e Evidence) bool { return e.Dimension == dim && e.Relation == rel && ok(e.Cue) })
	}
	strong := func(c string) bool { return !slices.Contains(weakCues, c) }
	if r.Character.Verdict == LikelySame {
		switch {
		case !has(DimCharacter, Supporting, strong):
			r.Character.Verdict, r.Character.Adjustment = Inconclusive, "style_or_background_only"
		case has(DimCharacter, Conflicting, strong):
			r.Character.Verdict, r.Character.Adjustment = Inconclusive, "conflicting_evidence"
		}
	}
	if r.Work.Verdict == LikelySame {
		switch {
		case !has(DimWork, Supporting, func(c string) bool { return slices.Contains(workCues, c) }):
			r.Work.Verdict, r.Work.Adjustment = Inconclusive, "no_work_specific_support"
		case has(DimWork, Conflicting, strong):
			r.Work.Verdict, r.Work.Adjustment = Inconclusive, "conflicting_evidence"
		}
	}
	if r.Work.Verdict == LikelyDifferent &&
		!has(DimWork, Conflicting, func(c string) bool { return slices.Contains(workCues, c) }) {
		r.Work.Verdict, r.Work.Adjustment = Inconclusive, "no_work_specific_conflict"
	}
	return r
}

// ImageRef identifies one side of a pair: a stored revision, optionally a
// region of it.
type ImageRef struct {
	AssetID  string `json:"asset_id"`
	Revision int    `json:"revision"`
	// RegionID is set for a region-level comparison ("" for the whole
	// image).
	RegionID string `json:"region_id,omitempty"`
}

// Key is a stable identity for duplicate detection.
func (r ImageRef) Key() string { return fmt.Sprintf("%s/%d/%s", r.AssetID, r.Revision, r.RegionID) }

// Validate checks the reference.
func (r ImageRef) Validate() error {
	if !content.ValidUUID(r.AssetID) || r.Revision < 1 || (r.RegionID != "" && !content.ValidUUID(r.RegionID)) {
		return fmt.Errorf("%w: comparison image reference is invalid", jobs.ErrInvalidArgument)
	}
	return nil
}

// Candidate is one retrieval candidate (in candidate-set order).
type Candidate struct {
	// CandidateID is the immutable retrieval candidate id.
	CandidateID string
	Image       ImageRef
}

// Pair is one planned comparison.
type Pair struct {
	ID          string
	Key         string
	A, B        ImageRef
	CandidateID string
}

// PlanPairs pairs the origin with the first candidates (retrieval order),
// skipping the origin's own asset, duplicates and invalid references, up
// to maxPairs (1..MaxPairs). Keys are p01, p02, ...
func PlanPairs(origin ImageRef, cands []Candidate, maxPairs int) ([]Pair, int, error) {
	if err := origin.Validate(); err != nil {
		return nil, 0, err
	}
	if maxPairs < 1 || maxPairs > MaxPairs {
		return nil, 0, fmt.Errorf("%w: max pairs must be 1..%d", jobs.ErrInvalidArgument, MaxPairs)
	}
	var out []Pair
	skipped := 0
	seen := map[string]bool{}
	for _, c := range cands {
		if c.Image.Validate() != nil || c.Image.AssetID == origin.AssetID || seen[c.Image.Key()] {
			skipped++
			continue
		}
		if len(out) == maxPairs {
			skipped++
			continue
		}
		seen[c.Image.Key()] = true
		out = append(out, Pair{Key: fmt.Sprintf("p%02d", len(out)+1), A: origin, B: c.Image, CandidateID: c.CandidateID})
	}
	return out, skipped, nil
}

// Run is one persisted comparison planning over a candidate set.
type Run struct {
	ID              string
	Origin          ImageRef
	CandidateSetID  string
	ContractVersion string
	MaxPairs        int
	Skipped         int
	Outcome         jobs.BranchOutcome
	Pairs           []PairView
}

// Pair states (PairView.State). judged, refused, failed and canceled are
// terminal for the pair's step; pending covers a pair whose step has not
// finished.
const (
	StatePending  = "pending"
	StateJudged   = "judged"
	StateRefused  = "refused"
	StateFailed   = "failed"
	StateCanceled = "canceled"
)

// PairStates lists the pair states.
var PairStates = []string{StatePending, StateJudged, StateRefused, StateFailed, StateCanceled}

// ReasonTransferNotApproved is the reason of a refused pair: an image of
// the pair is not approved for external transfer and nothing was sent.
const ReasonTransferNotApproved = "transfer_not_approved"

// PairView is a persisted pair with its outcome.
type PairView struct {
	Pair
	RunID string
	// State is one of PairStates; Reason explains a refused, failed or
	// canceled pair (the pair step's error code, or the step state).
	State      string
	Reason     string
	ProfileID  string
	RequestRef string
	Policy     string
	RealPerson bool
	Judgments  []Judgment
	Evidence   []Evidence
	// Dropped counts the evidence items normalization removed (judged
	// pairs only).
	Dropped EvidenceDrop
}

// RunPlan is what a comparison selection (fan-out) step commits.
type RunPlan struct {
	Origin         content.RevisionRef
	CandidateSetID string
	MaxPairs       int
	Skipped        int
	Outcome        jobs.BranchOutcome
	Reason         string
	Pairs          []Pair
}

// ResultCommit is what a comparison pair child step commits.
type ResultCommit struct {
	PairID string
	// A and B are the verified stored revisions compared; the artifacts
	// are the derivatives actually sent.
	A, B        content.RevisionRef
	AArtifactID string
	BArtifactID string
	ProfileID   string
	RequestRef  string
	// Result has the policy applied.
	Result Result
	// CharacterObs and WorkObs are the comparison observations on the
	// origin revision (nil: none).
	CharacterObs, WorkObs *evidence.Observation
	ObservationLinks      []evidence.Link
}

// Store is the persistence port of the comparison workflow
// (postgres.ComparisonStore).
type Store interface {
	CandidateSetCandidates(ctx context.Context, setID string) ([]Candidate, error)
	CommitPairs(ctx context.Context, l jobs.Lease, p RunPlan) (Run, error)
	Pair(ctx context.Context, id string) (PairView, error)
	CompletePair(ctx context.Context, l jobs.Lease, r ResultCommit) error
}
