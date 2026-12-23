package contentrating

import (
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	core "github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestHandlerAcceptsOnlyIndependentRatingContracts(t *testing.T) {
	for _, v := range []string{core.ContractVersion, core.ContractVersionV2, "unsupported"} {
		p := jobs.Profile{ID: "rating-test", Capability: jobs.CapabilityVision, Provider: "openrouter", Model: "example/vlm", ModelRevision: "unpinned", PreprocessingFingerprint: "test", Connection: "openrouter", ContractVersion: v, Params: "{}"}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		_, err := New(Options{Profile: p})
		want := "all storage, classifier, transfer and commit ports are required"
		if v == "unsupported" {
			want = "independent rating profile required"
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("version %q: %v", v, err)
		}
	}
}

func TestV2AbstentionKeepsGradeWithoutCategoryEvidence(t *testing.T) {
	ref := content.RevisionRef{AssetID: "10000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	s, tags, reason, ok := core.DecodeV2([]byte(`{"rating":"explicit","detail_outcome":"insufficient_evidence","categories":[]}`))
	if !ok {
		t.Fatal("expected valid grade")
	}
	out, err := Observations(ref, "10000000-0000-4000-8000-000000000002", "rating-v2", "request-2", core.Result{Summary: s, Categories: tags, DetailReason: reason})
	if err != nil || len(out) != 1 || out[0].Observation.Kind != evidence.KindContentRating {
		t.Fatalf("abstention emitted extra evidence: %+v %v", out, err)
	}
	got := core.FromClassification(out[0].Observation.Value)
	if got == nil || got.Rating != "explicit" || got.DetailState != "failed" || got.AnalysisState != "succeeded" {
		t.Fatalf("grade not preserved: %+v", got)
	}
}
