package api

import (
	"context"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

type executionReader interface {
	ExecutionDetails(context.Context, string) (map[string]jobs.StepExecution, error)
}

// executionView is additive and contains no lease owner, fencing token,
// request/response body, URLs, paths, prompts or raw upstream error text.
// Phase is the last observed checkpoint, not a synthetic progress estimate.
type executionView struct {
	Attempt              int                   `json:"attempt"`
	Phase                *string               `json:"phase"`
	PhaseObservedAt      *string               `json:"phase_observed_at"`
	FirstCheckpointAt    *string               `json:"first_checkpoint_at"`
	PhaseEventSeq        *int64                `json:"phase_event_seq"`
	WorkerRole           string                `json:"worker_role,omitempty"`
	Progress             *jobs.PhaseUnits      `json:"progress,omitempty"`
	Provider             *jobs.ProviderAttempt `json:"provider,omitempty"`
	ProviderRequestCount int64                 `json:"provider_request_count"`
}

func viewExecution(st jobs.Step, e jobs.StepExecution) *executionView {
	if !e.Matches(st) {
		return nil
	}
	if e.PhaseEventSeq == nil && e.Provider == nil {
		return nil
	}
	return &executionView{Attempt: e.Attempt, Phase: optString(string(e.Checkpoint.Phase)),
		PhaseObservedAt: optTimestamp(e.PhaseObservedAt), FirstCheckpointAt: optTimestamp(e.FirstCheckpointAt),
		PhaseEventSeq: e.PhaseEventSeq, WorkerRole: e.WorkerRole, Progress: e.Checkpoint.Progress, Provider: e.Provider,
		ProviderRequestCount: e.ProviderRequestCount}
}

func (s *Server) executionSnapshot(ctx context.Context, snap *jobSnapshot, j jobs.Job, steps []jobs.Step) {
	reader, ok := s.st.Jobs.(executionReader)
	if !ok {
		snap.DiagnosticsStatus = "not_supported"
		return
	}
	dctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	details, err := reader.ExecutionDetails(dctx, j.ID)
	if err != nil {
		// Keep job state readable when optional diagnostics cannot be read.
		// The API exposes no internal SQL error to the caller.
		snap.DiagnosticsStatus = "unavailable"
		s.log.Warn("job execution diagnostics unavailable", "job_id", j.ID)
		return
	}
	snap.DiagnosticsStatus = "available"
	for i, st := range steps {
		if e, ok := details[st.ID]; ok {
			snap.Steps[i].Execution = viewExecution(st, e)
		}
	}
}

func processingOutcome(j jobs.Job, partial bool) string {
	if !j.State.Terminal() {
		return "in_progress"
	}
	if j.State == jobs.StateSucceeded && partial {
		return "partial"
	}
	return string(j.State)
}

// extendedAIState folds repeated fan-out children into one capability key.
// Success means all present children succeeded. A still-running child
// keeps the group pending; one failed child prevents a false green summary.
func extendedAIState(previous, current string) string {
	switch {
	case previous == "pending" || current == "pending":
		return "pending"
	case previous == "failed" || current == "failed":
		return "failed"
	case previous == "missing" || current == "missing":
		return "missing"
	default:
		return current
	}
}
