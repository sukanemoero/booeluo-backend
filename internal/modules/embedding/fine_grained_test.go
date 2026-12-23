package embedding

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

func TestSubjectDocumentsKeepAttributesLocal(t *testing.T) {
	c := representationFixture(t)
	var v provider.Classification
	if err := json.Unmarshal(c.Classifications[0].Value, &v); err != nil {
		t.Fatal(err)
	}
	a := provider.SubjectAnalysis{Coverage: "visible", Relations: []provider.SubjectRelation{{From: "s1", To: "s2", Kind: "near"}}}
	for i, tags := range [][]string{{"black_hair", "red_eyes"}, {"blonde_hair", "blue_eyes"}} {
		s := provider.LocalSubject{ID: provider.SubjectIDs()[i], Kind: "character", Box: []int{}}
		for _, dim := range provider.SubjectDimensions {
			f := provider.FeatureFacet{Dimension: dim, State: "unknown", Tags: []string{}}
			if dim == "appearance" {
				f.State = "present"
				f.Tags = tags
			}
			s.Facets = append(s.Facets, f)
		}
		a.Subjects = append(a.Subjects, s)
	}
	v.SubjectAnalysis = &a
	raw, err := json.Marshal(struct {
		provider.Classification
		Taxonomy   string `json:"subject_taxonomy"`
		ArtifactID string `json:"subject_input_artifact_id"`
	}{v, provider.SubjectTaxonomyVersion, "00000000-0000-4000-8000-000000000001"})
	if err != nil {
		t.Fatal(err)
	}
	c.Classifications[0].Value = raw
	c.Classifications[0].ObservationID = "00000000-0000-4000-8000-000000000002"
	c.Classifications[0].SourceRef = "vision-v3"
	docs, err := SubjectDocuments(encodeRepresentationFixture(t, c), "vision-v3")
	if err != nil || len(docs) != 2 {
		t.Fatalf("docs %+v %v", docs, err)
	}
	if !strings.HasSuffix(docs[0].Ref, "/s1") || !strings.Contains(docs[0].Text, "black hair") || !strings.Contains(docs[0].Text, "red eyes") || strings.Contains(docs[0].Text, "blue eyes") || strings.Contains(docs[1].Text, "black hair") {
		t.Fatalf("mixed attributes: %+v", docs)
	}
	c.Suppressed = []semantic.Tag{{Namespace: "general", Tag: "red_eyes", State: semantic.StateRejectedByHuman}}
	docs, err = SubjectDocuments(encodeRepresentationFixture(t, c), "vision-v3")
	if err != nil || strings.Contains(docs[0].Text, "red eyes") {
		t.Fatalf("rejected tag %+v %v", docs, err)
	}
	if _, err := SubjectDocuments(encodeRepresentationFixture(t, c), "other-vision"); !errors.Is(err, ErrNoRepresentationEvidence) {
		t.Fatalf("unexpected source result: %v", err)
	}
	c.Classifications = append(c.Classifications, c.Classifications[0])
	if _, err := SubjectDocuments(encodeRepresentationFixture(t, c), ""); err == nil {
		t.Fatal("ambiguous source silently merged")
	}
}
