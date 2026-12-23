package api

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestExecutionViewDoesNotExposeStaleOrInternalData(t *testing.T) {
	st := jobs.Step{ID: "step", State: jobs.StateRunning, Attempt: 2, DispatchGeneration: 4, FencingToken: 123456789}
	seq := int64(7)
	e := jobs.StepExecution{Attempt: 2, DispatchGeneration: 4, FencingToken: 123456789,
		Checkpoint: jobs.PhaseCheckpoint{Phase: jobs.PhaseProviderHTTP}, PhaseEventSeq: &seq}
	v := viewExecution(st, e)
	if v == nil || v.Phase == nil || *v.Phase != string(jobs.PhaseProviderHTTP) {
		t.Fatalf("view = %+v", v)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "fencing") || strings.Contains(string(raw), "123456789") {
		t.Fatal("internal lease data leaked")
	}
	st.FencingToken++
	if viewExecution(st, e) != nil {
		t.Fatal("stale execution attached to new attempt")
	}
}

func TestStepErrorMessageFiltered(t *testing.T) {
	st := jobs.Step{ErrorCode: "no_endpoint", ErrorCategory: jobs.CategoryPermanent,
		FailureClass: jobs.ClassBlockedAuthPaymentConfig, ErrorMessage: "no compatible endpoint", State: jobs.StateFailed}
	v := viewStep(st)
	if v.Error == nil || v.Error.Message != st.ErrorMessage || v.Error.RetryScheduled {
		t.Fatalf("error = %+v", v.Error)
	}
	st.ErrorMessage = "Authorization: Bearer private-secret"
	st.State = jobs.StateRetryWait
	v = viewStep(st)
	if v.Error.Message != "details withheld" || !v.Error.RetryScheduled {
		t.Fatalf("error = %+v", v.Error)
	}
}

func TestExtendedSemanticAIReflectsFanoutFailures(t *testing.T) {
	steps := []jobs.Step{}
	for _, name := range []string{jobs.P2VisionStep, jobs.P2EmbedImageStep, jobs.P2IndexStep, jobs.P2SnapshotStep,
		jobs.P2RegionDetectStep, jobs.P2CompareSelectStep, jobs.P2EmbedSemanticStep, jobs.P2EmbedAffectiveStep,
		jobs.P2EmbedSubjectStep, jobs.P2EmbedRegionStep, jobs.P2EmbedEnrichedStep} {
		steps = append(steps, jobs.Step{Name: name, State: jobs.StateSucceeded})
	}
	steps = append(steps, jobs.Step{Name: jobs.P2ComparePairStep, ParentStepID: "p", State: jobs.StateSucceeded},
		jobs.Step{Name: jobs.P2ComparePairStep, ParentStepID: "p", State: jobs.StateFailed})
	d := &dimensionsView{}
	semanticAI(d, steps, true)
	if d.AI != "partial" || d.AICapabilities[jobs.P2ComparePairStep] != "failed" {
		t.Fatalf("dimensions = %+v", d)
	}
	steps[len(steps)-1].State = jobs.StateRunning
	semanticAI(d, steps, false)
	if d.AI != "pending" || d.AICapabilities[jobs.P2ComparePairStep] != "pending" {
		t.Fatalf("dimensions = %+v", d)
	}
	steps[len(steps)-1].State = jobs.StateSucceeded
	semanticAI(d, steps, true)
	if d.AI != "succeeded" {
		t.Fatalf("dimensions = %+v", d)
	}
	if processingOutcome(jobs.Job{State: jobs.StateSucceeded}, true) != "partial" ||
		processingOutcome(jobs.Job{State: jobs.StateFailed}, true) != "failed" {
		t.Fatal("incorrect outcome")
	}
}
