package constraints

import (
	"encoding/json"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"strings"
	"testing"
)

const observationID = "00000000-0000-4000-8000-000000000002"
const snapshotID = "00000000-0000-4000-8000-000000000003"

func fixture(t *testing.T) semantic.Content {
	t.Helper()
	u := provider.ImageUnderstanding{ContentKind: "scene", RealPersonCount: "none", FictionalCharacterCount: "few", Impressions: []provider.ImageImpression{}}
	for _, d := range provider.UnderstandingDimensions {
		u.Facets = append(u.Facets, provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}})
	}
	a := provider.SubjectAnalysis{Coverage: "visible", Relations: []provider.SubjectRelation{{From: "s1", To: "s2", Kind: "near"}}}
	for i, tags := range [][]string{{"black_hair", "red_eyes"}, {"blonde_hair", "blue_eyes"}} {
		s := provider.LocalSubject{ID: provider.SubjectIDs()[i], Kind: "character", Box: []int{}}
		for _, d := range provider.SubjectDimensions {
			f := provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}}
			if d == "appearance" {
				f.State = "present"
				f.Tags = tags
			}
			s.Facets = append(s.Facets, f)
		}
		a.Subjects = append(a.Subjects, s)
	}
	v := provider.Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene", Understanding: &u, SubjectAnalysis: &a}
	raw, e := json.Marshal(struct {
		provider.Classification
		Taxonomy   string `json:"subject_taxonomy"`
		ArtifactID string `json:"subject_input_artifact_id"`
	}{v, provider.SubjectTaxonomyVersion, "00000000-0000-4000-8000-000000000001"})
	if e != nil {
		t.Fatal(e)
	}
	return semantic.Content{Classifications: []semantic.Classification{{ObservationID: observationID, SourceKind: "model", SourceRef: "vision-v3", Value: raw}}}
}
func material(t *testing.T, c semantic.Content) knowledge.AdaptiveEvidence {
	t.Helper()
	b, e := json.Marshal(c)
	if e != nil {
		t.Fatal(e)
	}
	return knowledge.AdaptiveEvidence{SnapshotID: snapshotID, Content: b}
}
func pred(tags ...string) knowledge.SubjectPredicate {
	p := knowledge.SubjectPredicate{Kind: "character"}
	for _, tag := range tags {
		p.Features = append(p.Features, knowledge.FeatureRequirement{Dimension: "appearance", Tag: tag})
	}
	return p
}
func TestSameSubjectAndRelations(t *testing.T) {
	c := fixture(t)
	p := &knowledge.SubjectRequirement{SubjectPredicate: pred("black_hair", "red_eyes")}
	r, e := Evaluate(material(t, c), nil, nil, p)
	if e != nil || !r.Eligible() || len(r.Evidence.MatchedSubjectRefs) != 1 || r.Evidence.MatchedSubjectRefs[0] != provider.SubjectRef(observationID, "s1") {
		t.Fatal(r, e)
	}
	p.SubjectPredicate = pred("black_hair", "blue_eyes")
	r, e = Evaluate(material(t, c), nil, nil, p)
	if e != nil || r.Eligible() || r.Evidence.SubjectState != Unknown {
		t.Fatal(r, e)
	}
	p.SubjectPredicate = pred("black_hair")
	p.Relation = &knowledge.RelationRequirement{Kind: "near", To: pred("blue_eyes")}
	r, e = Evaluate(material(t, c), nil, nil, p)
	if e != nil || !r.Eligible() || len(r.Evidence.MatchedRelations) != 1 {
		t.Fatal(r, e)
	}
	s, e := RerankSupplement(material(t, c), r.Evidence.MatchedSubjectRefs)
	if e != nil || !strings.Contains(s, "black_hair") || strings.Contains(s, "blue_eyes") {
		t.Fatal(s, e)
	}
	p.Relation.To = pred("red_eyes")
	r, e = Evaluate(material(t, c), nil, nil, p)
	if e != nil || r.Eligible() {
		t.Fatal(r, e)
	}
	p.Relation = nil
	c.Suppressed = []semantic.Tag{{Namespace: "general", Tag: "black_hair", State: semantic.StateRejectedByHuman}}
	r, e = Evaluate(material(t, c), nil, nil, p)
	if e != nil || r.Eligible() || r.Evidence.SubjectState != Contradicted {
		t.Fatal(r, e)
	}
	c.Suppressed = nil
	c.Classifications = append(c.Classifications, c.Classifications[0])
	r, e = Evaluate(material(t, c), nil, nil, p)
	if e != nil || r.Eligible() || r.Evidence.SubjectState != Unknown {
		t.Fatal(r, e)
	}
}
func TestTagEvidenceIsOpenWorld(t *testing.T) {
	c := semantic.Content{Tags: []semantic.Tag{{Namespace: "general", Tag: "cat", State: semantic.StateBooruSource, Evidence: []semantic.Evidence{{ObservationID: observationID, SourceKind: "booru_source", Independent: true}}}, {Namespace: "general", Tag: "blue", State: semantic.StateAcceptedByPolicy}}}
	r, e := Evaluate(material(t, c), []string{"cat", "blue"}, []string{"cat"}, nil)
	if e != nil || !r.Eligible() || r.TagScore == nil || *r.TagScore != .5 || len(r.Evidence.TagObservationIDs) != 1 {
		t.Fatal(r, e)
	}
	r, e = Evaluate(material(t, c), []string{"blue"}, []string{"blue"}, nil)
	if e != nil || r.Eligible() || r.Evidence.TagState != Unknown {
		t.Fatal(r, e)
	}
	r, e = Evaluate(knowledge.AdaptiveEvidence{}, []string{"cat"}, []string{"cat"}, nil)
	if e != nil || r.Eligible() || r.TagScore != nil {
		t.Fatal(r, e)
	}
}
