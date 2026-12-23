package regions

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"testing"
)

func TestSubjectBindingRequiresUniqueCompatibleOverlap(t *testing.T) {
	artifact := "00000000-0000-4000-8000-000000000001"
	snapshot := "00000000-0000-4000-8000-000000000002"
	obs := "00000000-0000-4000-8000-000000000003"
	region := "00000000-0000-4000-8000-000000000004"
	s := provider.LocalSubject{ID: "s1", Kind: "character", Box: []int{0, 0, 500, 1000}}
	for _, d := range provider.SubjectDimensions {
		s.Facets = append(s.Facets, provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}})
	}
	src := provider.SubjectSource{ObservationID: obs, InputArtifactID: artifact, Analysis: provider.SubjectAnalysis{Coverage: "visible", Subjects: []provider.LocalSubject{s}, Relations: []provider.SubjectRelation{}}}
	set := Set{InputArtifactID: artifact, Detected: true, InputTransform: content.Transform{SourceWidth: 2000, SourceHeight: 1000, OutputWidth: 1000, OutputHeight: 500, ExifOrientation: 1}, Regions: []Region{{ID: region, Detection: Detection{Label: "character", Box: content.Rect{W: 1000, H: 1000}}}}}
	got := BindSubjects(set, snapshot, src)
	if len(got) != 1 || got[0].IoU != 1 || got[0].SubjectRef != obs+"/s1" {
		t.Fatalf("binding: %+v", got)
	}
	// The same geometry under another detection must not choose arbitrarily.
	other := set.Regions[0]
	other.ID = "00000000-0000-4000-8000-000000000005"
	set.Regions = append(set.Regions, other)
	if got := BindSubjects(set, snapshot, src); len(got) != 0 {
		t.Fatalf("ambiguous binding: %+v", got)
	}
	set.Regions = set.Regions[:1]
	set.Regions[0].Detection.Label = "face"
	if got := BindSubjects(set, snapshot, src); len(got) != 0 {
		t.Fatal("face/body incorrectly associated")
	}
	set.Regions[0].Detection.Label = "character"
	set.Synthetic = true
	if got := BindSubjects(set, snapshot, src); len(got) != 0 {
		t.Fatal("synthetic association")
	}
	set.Synthetic = false
	src.InputArtifactID = region
	if got := BindSubjects(set, snapshot, src); len(got) != 0 {
		t.Fatal("cross derivative association")
	}
}
