package provider

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// SubjectTaxonomyVersion is independent of the image-level taxonomy.
// Identifiers are local to ONE observation, never character identities.
const SubjectTaxonomyVersion = "subject-analysis.v1"
const (
	MaxLocalSubjects        = 8
	MaxSubjectRelations     = 16
	MaxSubjectFacetTags     = 4
	MaxSubjectAnalysisBytes = 10 << 10
	SubjectCoordinateScale  = 1000
)

var SubjectKinds = []string{"person", "character", "animal", "object", "other"}
var SubjectCoverage = []string{"none", "partial", "visible", "unknown"}
var SubjectDimensions = []string{"appearance", "clothing", "actions", "expression", "objects"}
var SubjectRelationKinds = []string{"left_of", "right_of", "in_front_of", "behind", "near", "holding", "wearing", "touching", "looking_at", "interacting_with", "overlaps"}

// LocalSubject describes visible features of ONE subject. Box is [] when
// localization is unknown, otherwise [left,top,right,bottom] in normalized
// whole-derivative coordinates (0..1000), with origin at the top left.
// It is a model proposal, not a verified detection or identity.
type LocalSubject struct {
	ID     string         `json:"id"`
	Kind   string         `json:"kind"`
	Box    []int          `json:"box"`
	Facets []FeatureFacet `json:"facets"`
}

type SubjectRelation struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"kind"`
}

// SubjectAnalysis keeps relationships and subject attributes together,
// separate from image-level facts and subjective impressions. Coverage
// visible means the model attempted to describe all distinguishable
// visible subjects within the bound, not proof of completeness.
type SubjectAnalysis struct {
	Coverage  string            `json:"coverage"`
	Subjects  []LocalSubject    `json:"subjects"`
	Relations []SubjectRelation `json:"relations"`
}

func ValidLocalSubjectID(id string) bool {
	if len(id) != 2 || id[0] != 's' {
		return false
	}
	return id[1] >= '1' && id[1] <= '0'+MaxLocalSubjects
}

// SubjectRef combines an application-assigned observation UUID and a
// model-local key. Its snapshot/revision is bound separately by storage.
// It is never an entity identifier and is not sent to an embedding model.
func SubjectRef(observationID, localID string) string { return observationID + "/" + localID }
func ValidSubjectRef(ref string) bool {
	obs, local, ok := strings.Cut(ref, "/")
	return ok && content.ValidUUID(obs) && ValidLocalSubjectID(local)
}

func badSubject(why string) error {
	return fmt.Errorf("%w: subject analysis %s", jobs.ErrInvalidArgument, why)
}

func NormalizeSubjectAnalysis(in SubjectAnalysis) (SubjectAnalysis, error) {
	if !oneOf(in.Coverage, SubjectCoverage) || in.Subjects == nil || in.Relations == nil || len(in.Subjects) > MaxLocalSubjects || len(in.Relations) > MaxSubjectRelations {
		return SubjectAnalysis{}, badSubject("has invalid coverage or bounds")
	}
	if (in.Coverage == "none" && len(in.Subjects) != 0) || ((in.Coverage == "visible" || in.Coverage == "partial") && len(in.Subjects) == 0) {
		return SubjectAnalysis{}, badSubject("has subjects inconsistent with coverage")
	}
	out := SubjectAnalysis{Coverage: in.Coverage, Subjects: make([]LocalSubject, 0, len(in.Subjects)), Relations: make([]SubjectRelation, 0, len(in.Relations))}
	seen := map[string]bool{}
	for _, s := range in.Subjects {
		if !ValidLocalSubjectID(s.ID) || seen[s.ID] || !oneOf(s.Kind, SubjectKinds) {
			return SubjectAnalysis{}, badSubject("has invalid or duplicate subject")
		}
		seen[s.ID] = true
		if s.Box == nil || (len(s.Box) != 0 && len(s.Box) != 4) {
			return SubjectAnalysis{}, badSubject("has invalid box shape")
		}
		if len(s.Box) == 4 && (s.Box[0] < 0 || s.Box[1] < 0 || s.Box[2] > SubjectCoordinateScale || s.Box[3] > SubjectCoordinateScale || s.Box[0] >= s.Box[2] || s.Box[1] >= s.Box[3]) {
			return SubjectAnalysis{}, badSubject("has invalid box geometry")
		}
		if len(s.Facets) != len(SubjectDimensions) {
			return SubjectAnalysis{}, badSubject("has missing subject facets")
		}
		local := LocalSubject{ID: s.ID, Kind: s.Kind, Box: append([]int{}, s.Box...), Facets: make([]FeatureFacet, 0, len(SubjectDimensions))}
		facets := map[string]FeatureFacet{}
		for _, f := range s.Facets {
			if !oneOf(f.Dimension, SubjectDimensions) || !oneOf(f.State, UnderstandingFacetStates) || f.Tags == nil || len(f.Tags) > MaxSubjectFacetTags || (f.State == "present") != (len(f.Tags) > 0) {
				return SubjectAnalysis{}, badSubject("has invalid subject facet")
			}
			if _, exists := facets[f.Dimension]; exists {
				return SubjectAnalysis{}, badSubject("has duplicate subject facet")
			}
			tags, err := normalizeUnderstandingTags(f.Tags)
			if err != nil {
				return SubjectAnalysis{}, err
			}
			slices.Sort(tags)
			f.Tags = tags
			facets[f.Dimension] = f
		}
		for _, dim := range SubjectDimensions {
			local.Facets = append(local.Facets, facets[dim])
		}
		out.Subjects = append(out.Subjects, local)
	}
	slices.SortFunc(out.Subjects, func(a, b LocalSubject) int { return strings.Compare(a.ID, b.ID) })
	relations := map[SubjectRelation]bool{}
	for _, r := range in.Relations {
		if r.From == r.To || !seen[r.From] || !seen[r.To] || !oneOf(r.Kind, SubjectRelationKinds) || relations[r] {
			return SubjectAnalysis{}, badSubject("has invalid or duplicate relationship")
		}
		relations[r] = true
		out.Relations = append(out.Relations, r)
	}
	slices.SortFunc(out.Relations, func(a, b SubjectRelation) int {
		return strings.Compare(a.From+"/"+a.To+"/"+a.Kind, b.From+"/"+b.To+"/"+b.Kind)
	})
	raw, err := json.Marshal(out)
	if err != nil || len(raw) > MaxSubjectAnalysisBytes {
		return SubjectAnalysis{}, badSubject("exceeds serialized bound")
	}
	return out, nil
}

// SubjectIDs is a fresh list for schemas (not a mutable shared registry).
func SubjectIDs() []string {
	out := make([]string, MaxLocalSubjects)
	for i := range out {
		out[i] = "s" + strconv.Itoa(i+1)
	}
	return out
}
