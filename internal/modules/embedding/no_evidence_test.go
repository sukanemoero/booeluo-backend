package embedding

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

func TestAffectiveNoEvidenceReasons(t *testing.T) {
	assertReason := func(c semantic.Content, want string) {
		t.Helper()
		text, err := RepresentationText("affective", encodeRepresentationFixture(t, c))
		if text != "" || !errors.Is(err, ErrNoRepresentationEvidence) || noEvidenceReason(err) != want {
			t.Fatalf("expected no evidence (%s), got %q, %v", want, text, err)
		}
		if !strings.Contains(noEvidenceMessage(err), want) {
			t.Fatal("reason missing from bounded diagnostic message")
		}
	}
	assertReason(semantic.Content{}, "no_valid_understanding")
	c := representationFixture(t)
	c.Suppressed = []semantic.Tag{{Namespace: "general", Tag: "blue_light", State: semantic.StateRejectedByHuman}}
	assertReason(c, "impressions_not_eligible")
	c = representationFixture(t)
	var v provider.Classification
	if err := json.Unmarshal(c.Classifications[0].Value, &v); err != nil {
		t.Fatal(err)
	}
	v.Understanding.Impressions = []provider.ImageImpression{}
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	c.Classifications[0].Value = raw
	assertReason(c, "no_retained_impressions")
}

func TestNoEvidenceDiagnosticDoesNotLeakArbitraryText(t *testing.T) {
	err := noEvidence("unexpected provider text")
	if !errors.Is(err, ErrNoRepresentationEvidence) || noEvidenceReason(err) != "unknown_no_evidence" || strings.Contains(noEvidenceMessage(err), "unexpected provider text") || strings.Contains(err.Error(), "unexpected provider text") {
		t.Fatal("unbounded no-evidence reason")
	}
}
