package regions

import (
	"context"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
)

func TestStepsAreOptionalAndBounded(t *testing.T) {
	steps := append([]jobs.StepSpec{{Name: "base", MaxAttempts: 3}, {Name: "vision", DependsOn: []string{"base"}, Optional: true, MaxAttempts: 3}},
		Steps("base", "vision", "det", "emb", 8)...)
	p := jobs.Plan{Version: "t-regions-v1", Steps: steps}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	s, _ := p.StepByName(DetectStep)
	if !s.Optional || s.FanOut == nil || !s.FanOut.ChildrenOptional || s.FanOut.MaxChildren != 8 || len(s.DependsOn) != 1 {
		t.Fatalf("%+v", s)
	}
	if err := (jobs.Plan{Version: "t", Steps: append([]jobs.StepSpec{{Name: "base", MaxAttempts: 1}}, Steps("base", "", "", "", 65)...)}).Validate(); err == nil {
		t.Fatal("more than 64 children must be rejected")
	}
}

func TestSyntheticDetectorIsLabeled(t *testing.T) {
	d := SyntheticDetector{}
	if d.Info().Kind != regions.KindSynthetic || d.Info().Remote {
		t.Fatal("synthetic detector must be local and labeled synthetic")
	}
	res, err := d.Detect(context.Background(), regions.DetectRequest{Input: content.Transform{OutputWidth: 100, OutputHeight: 50}})
	if err != nil || len(res.Detections) != 2 {
		t.Fatalf("%v %v", res, err)
	}
	if res.Detections[0].Box != (content.Rect{X: 25, Y: 12, W: 50, H: 25}) {
		t.Fatalf("%+v", res.Detections[0].Box)
	}
	if _, err := d.Detect(context.Background(), regions.DetectRequest{}); err == nil {
		t.Fatal("missing geometry")
	}
}
