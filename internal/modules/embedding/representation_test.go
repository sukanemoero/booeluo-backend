package embedding

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

func representationFixture(t *testing.T) semantic.Content {
	t.Helper()
	u := provider.ImageUnderstanding{ContentKind: "scene", RealPersonCount: "none", FictionalCharacterCount: "one",
		Impressions: []provider.ImageImpression{{Kind: "atmosphere", Description: "A sense of isolation", Tags: []string{"lonely"}, EvidenceTags: []string{"blue_light"}}}}
	for _, d := range provider.UnderstandingDimensions {
		f := provider.FeatureFacet{Dimension: d, State: "unknown", Tags: []string{}}
		if d == "color_lighting" {
			f.State = "present"
			f.Tags = []string{"blue_light"}
		}
		u.Facets = append(u.Facets, f)
	}
	v := provider.Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene", Understanding: &u}
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return semantic.Content{Caption: &semantic.Caption{Text: "A character under blue light"},
		TagCandidates:   []semantic.Tag{{Namespace: "general", Tag: "blue_light", State: semantic.StateModelUnscored}},
		Classifications: []semantic.Classification{{SourceKind: string(evidence.SourceModel), Value: raw}}}
}
func encodeRepresentationFixture(t *testing.T, c semantic.Content) []byte {
	t.Helper()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func TestRepresentationBuildersSeparateEvidence(t *testing.T) {
	c := representationFixture(t)
	raw := encodeRepresentationFixture(t, c)
	sem, err := RepresentationText("semantic", raw)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sem, "blue light") || strings.Contains(sem, "isolation") || strings.Contains(sem, "lonely") {
		t.Fatalf("semantic document: %q", sem)
	}
	aff, err := RepresentationText("affective", raw)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(aff, "Subjective atmosphere") || !strings.Contains(aff, "isolation") || strings.Contains(aff, "Caption:") {
		t.Fatalf("affective document: %q", aff)
	}
	c.Suppressed = []semantic.Tag{{Namespace: "general", Tag: "blue_light", State: semantic.StateRejectedByHuman}}
	if _, err := RepresentationText("affective", encodeRepresentationFixture(t, c)); !errors.Is(err, ErrNoRepresentationEvidence) {
		t.Fatalf("rejected cue: %v", err)
	}
	c.Caption = nil
	if _, err := RepresentationText("semantic", encodeRepresentationFixture(t, c)); !errors.Is(err, ErrNoRepresentationEvidence) {
		t.Fatalf("rejected tag: %v", err)
	}
}
func TestRepresentationLegacyCaptionAndNoImpression(t *testing.T) {
	c := semantic.Content{Caption: &semantic.Caption{Text: "A blue sky"}}
	raw := encodeRepresentationFixture(t, c)
	if v, err := RepresentationText("semantic", raw); err != nil || v != "Caption: A blue sky" {
		t.Fatalf("caption fallback %q %v", v, err)
	}
	if _, err := RepresentationText("affective", raw); !errors.Is(err, ErrNoRepresentationEvidence) {
		t.Fatalf("must not invent impression: %v", err)
	}
}
