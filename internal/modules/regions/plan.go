package regions

import "github.com/sukanemoero/booeluo-backend/internal/core/jobs"

// Attempt bounds of the region steps.
const (
	DetectMaxAttempts  = 4
	AnalyzeMaxAttempts = 4
)

// Steps returns the proposed plan steps of the region branch for a plan
// version owned by the lead (for example p2-semantic-v2):
//
//	verify_stored ──► region_detect (optional, fan-out region ≤ maxRegions)
//	vision ─ ─ ─ ─ ─►      └──► region_analyze × N (optional children)
//
// region_detect waits for vision only as an optional dependency (for the
// "characters" selection mode) and nothing in the whole-image path
// depends on either step, so the snapshot never waits for regions.
// detectorProfile is "" for a local or synthetic detector;
// embeddingProfile is "" when region embedding is disabled.
func Steps(after, vision, detectorProfile, embeddingProfile string, maxRegions int) []jobs.StepSpec {
	s := jobs.StepSpec{Name: DetectStep, DependsOn: []string{after}, ProfileID: detectorProfile, MaxAttempts: DetectMaxAttempts,
		Optional: true, FanOut: &jobs.FanOutSpec{Kind: jobs.BranchRegion, MaxChildren: maxRegions, ChildrenOptional: true,
			Child: jobs.ChildTemplate{Name: AnalyzeStep, ProfileID: embeddingProfile, MaxAttempts: AnalyzeMaxAttempts}}}
	if vision != "" {
		s.OptionalDependsOn = []string{vision}
	}
	return []jobs.StepSpec{s}
}
