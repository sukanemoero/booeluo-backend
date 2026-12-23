package api

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

func TestDefaultUploadPlanPrefersAvailableFineGrained(t *testing.T) {
	s := &Server{}
	plans := []views.AIPlan{
		{Version: jobs.P2FineGrainedPlanVersion, Available: true},
		{Version: jobs.P2RepresentationPlanVersion, Available: true},
		{Version: jobs.P2SemanticV3PlanVersion, Available: true},
		{Version: jobs.P1StorageMetadataPlanVersion, Available: true},
	}
	if got := s.defaultUploadPlan(plans); got != jobs.P2FineGrainedPlanVersion {
		t.Fatalf("full default: %s", got)
	}
	plans[0].Available = false
	if got := s.defaultUploadPlan(plans); got != jobs.P2RepresentationPlanVersion {
		t.Fatalf("v4 fallback: %s", got)
	}
	s.opts.Uploads.DefaultPlan = jobs.P1StorageMetadataPlanVersion
	if got := s.defaultUploadPlan(plans); got != jobs.P1StorageMetadataPlanVersion {
		t.Fatalf("explicit storage default overridden: %s", got)
	}
}
