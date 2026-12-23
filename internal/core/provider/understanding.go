package provider

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// UnderstandingTaxonomyVersion extends, rather than reinterprets, the v1
// classification. Old observations remain valid without Understanding.
const UnderstandingTaxonomyVersion = "vision-taxonomy-v2"

const (
	MaxFacetTags          = 6
	MaxImpressions        = 4
	MaxImpressionTags     = 4
	MaxImpressionEvidence = 4
	MaxImpressionRunes    = 240
	// Bound the number of separate tag observations emitted by a single v2
	// call. All valid facet tags are also preserved in the classification.
	MaxUnderstandingCandidateTags = 48
	MaxUnderstandingJSONBytes     = 16 << 10
)

// CountBand is an estimate of visible subjects, never a claim of identity.
// none=0, one=1, few=2..5, many=6+, unknown=not reliably determined.
type CountBand string

const (
	CountNone    CountBand = "none"
	CountOne     CountBand = "one"
	CountFew     CountBand = "few"
	CountMany    CountBand = "many"
	CountUnknown CountBand = "unknown"
)

var UnderstandingCountBands = []string{"none", "one", "few", "many", "unknown"}

func (c CountBand) Positive() bool {
	return c == CountOne || c == CountFew || c == CountMany
}

// Content kind is independent of domain/medium: e.g. a game screenshot can
// contain an illustration, a software screenshot can contain a photograph.
var UnderstandingContentKinds = []string{"scene", "screenshot", "document", "abstract", "mixed", "unknown"}

// Facets are image-level observations, not per-character facts. The
// relationship facet records only visible relationships, not identities.
var UnderstandingDimensions = []string{
	"subjects", "appearance", "clothing", "actions", "time", "place",
	"objects", "relationships", "expression", "color_lighting", "composition", "style", "text",
}
var UnderstandingFacetStates = []string{"present", "absent", "unknown", "not_applicable"}
var UnderstandingImpressionKinds = []string{"atmosphere", "emotion", "theme", "narrative", "aesthetics"}

// FeatureFacet distinguishes explicit absence from uncertainty and from a
// dimension that does not apply. A missing facet is invalid in v2, not absent.
type FeatureFacet struct {
	Dimension string   `json:"dimension"`
	State     string   `json:"state"`
	Tags      []string `json:"tags"`
}

// ImageImpression is a subjective model interpretation. EvidenceTags are
// references to visible feature tags from the SAME result, not proof that
// the interpretation is correct. There is no probability/confidence field.
type ImageImpression struct {
	Kind         string   `json:"kind"`
	Tags         []string `json:"tags"`
	Description  string   `json:"description"`
	EvidenceTags []string `json:"evidence_tags"`
}

// ImageUnderstanding is a bounded, optional v2 extension of Classification.
// RealPersonCount concerns photographic depictions only; ambiguous depictions
// are unknown. FictionalCharacterCount is for visibly fictional/stylized
// characters, not named identities. Neither field is an identity decision.
type ImageUnderstanding struct {
	ContentKind             string            `json:"content_kind"`
	RealPersonCount         CountBand         `json:"real_person_count"`
	FictionalCharacterCount CountBand         `json:"fictional_character_count"`
	Facets                  []FeatureFacet    `json:"facets"`
	Impressions             []ImageImpression `json:"impressions"`
}

func badUnderstanding(why string) error {
	return fmt.Errorf("%w: image understanding %s", jobs.ErrInvalidArgument, why)
}

// NormalizeUnderstanding makes a deep copy, normalizes tag spelling and
// checks the complete contract. It never invents a missing dimension, changes
// an unknown into absence, or repairs unsupported impression evidence.
func NormalizeUnderstanding(u ImageUnderstanding) (ImageUnderstanding, error) {
	out := u
	if !oneOf(u.ContentKind, UnderstandingContentKinds) ||
		!oneOf(string(u.RealPersonCount), UnderstandingCountBands) ||
		!oneOf(string(u.FictionalCharacterCount), UnderstandingCountBands) {
		return ImageUnderstanding{}, badUnderstanding("has invalid content kind or count band")
	}
	if len(u.Facets) != len(UnderstandingDimensions) || u.Impressions == nil || len(u.Impressions) > MaxImpressions {
		return ImageUnderstanding{}, badUnderstanding("has missing facets or invalid impression count")
	}
	// Canonical dimension order makes equivalent reordered output stable.
	facets := make(map[string]FeatureFacet, len(u.Facets))
	observed := map[string]bool{}
	for _, f := range u.Facets {
		if !oneOf(f.Dimension, UnderstandingDimensions) || !oneOf(f.State, UnderstandingFacetStates) {
			return ImageUnderstanding{}, badUnderstanding("has invalid facet dimension or state")
		}
		if _, exists := facets[f.Dimension]; exists {
			return ImageUnderstanding{}, badUnderstanding("has a duplicate facet")
		}
		if f.Tags == nil || len(f.Tags) > MaxFacetTags || (f.State == "present") != (len(f.Tags) > 0) {
			return ImageUnderstanding{}, badUnderstanding("has tags inconsistent with facet state")
		}
		tags, err := normalizeUnderstandingTags(f.Tags)
		if err != nil {
			return ImageUnderstanding{}, err
		}
		f.Tags = tags
		for _, tag := range tags {
			observed[tag] = true
		}
		facets[f.Dimension] = f
	}
	out.Facets = make([]FeatureFacet, 0, len(UnderstandingDimensions))
	for _, dimension := range UnderstandingDimensions {
		out.Facets = append(out.Facets, facets[dimension])
	}
	out.Impressions = make([]ImageImpression, 0, len(u.Impressions))
	for _, p := range u.Impressions {
		if !oneOf(p.Kind, UnderstandingImpressionKinds) || len(p.Tags) < 1 || len(p.Tags) > MaxImpressionTags ||
			len(p.EvidenceTags) < 1 || len(p.EvidenceTags) > MaxImpressionEvidence {
			return ImageUnderstanding{}, badUnderstanding("has an invalid impression")
		}
		p.Description = strings.TrimSpace(p.Description)
		if !utf8.ValidString(p.Description) || utf8.RuneCountInString(p.Description) < 1 ||
			utf8.RuneCountInString(p.Description) > MaxImpressionRunes || strings.IndexFunc(p.Description, unicode.IsControl) >= 0 {
			return ImageUnderstanding{}, badUnderstanding("has invalid impression description")
		}
		var err error
		p.Tags, err = normalizeUnderstandingTags(p.Tags)
		if err != nil {
			return ImageUnderstanding{}, err
		}
		p.EvidenceTags, err = normalizeUnderstandingTags(p.EvidenceTags)
		if err != nil {
			return ImageUnderstanding{}, err
		}
		for _, tag := range p.EvidenceTags {
			if !observed[tag] {
				return ImageUnderstanding{}, errUngroundedImpression
			}
		}
		out.Impressions = append(out.Impressions, p)
	}
	raw, err := json.Marshal(out)
	if err != nil || len(raw) > MaxUnderstandingJSONBytes {
		return ImageUnderstanding{}, badUnderstanding("exceeds the serialized size limit")
	}
	return out, nil
}

func normalizeUnderstandingTags(raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	seen := map[string]bool{}
	for _, value := range raw {
		tag, err := NormalizeTag(value)
		if err != nil {
			return nil, badUnderstanding("has an invalid tag")
		}
		if !seen[tag] {
			seen[tag] = true
			out = append(out, tag)
		}
	}
	return out, nil
}

// CandidateTags projects only observable facet tags into the existing
// unscored model-tag path. Subjective impressions stay separate. Original
// flat tags have priority; full facet data is retained even when capped.
func (u ImageUnderstanding) CandidateTags(flat []string) []string {
	out := make([]string, 0, MaxUnderstandingCandidateTags)
	seen := map[string]bool{}
	add := func(tag string) {
		if len(out) < MaxUnderstandingCandidateTags && !seen[tag] {
			out = append(out, tag)
			seen[tag] = true
		}
	}
	for _, tag := range flat {
		add(tag)
	}
	// Round-robin across dimensions before taking extra tags from one facet.
	for i := 0; i < MaxFacetTags; i++ {
		for _, f := range u.Facets {
			if f.State == "present" && i < len(f.Tags) {
				add(f.Tags[i])
			}
		}
	}
	return out
}
