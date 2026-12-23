package api

// S2 security-image: the separate status dimensions of an upload job
// (knowledge/10 section 2): durable acceptance, security, ingestion,
// computed attributes and AI are reported side by side; none of them is
// folded into another or into a percentage.

import (
	"context"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
)

// securityView is the upload security dimension. State is "pending" until
// the gate decided, then the latest verdict's state (passed, rejected_*,
// blocked_*). No scan progress is invented.
type securityView struct {
	State            string  `json:"state"`
	Code             *string `json:"code"`
	Message          string  `json:"message"`
	DecidedAt        *string `json:"decided_at"`
	Engine           *string `json:"engine"`
	SignatureVersion *int64  `json:"signature_version"`
	PreviewAvailable bool    `json:"preview_available"`
}

// dimensionsView reports each status dimension of the job.
type dimensionsView struct {
	// Acceptance is "staged": the job exists only after the durable
	// receipt (staged file + job + outbox) committed.
	Acceptance string        `json:"acceptance"`
	Security   *securityView `json:"security,omitempty"`
	// Ingestion: queued, running, retry_wait, needs_reconciliation,
	// duplicate, failed, stored, canceled (storage plans only).
	Ingestion *string `json:"ingestion,omitempty"`
	// Attributes is the computed-attributes step state (attributes plans).
	Attributes *string `json:"attributes,omitempty"`
	// AI is "disabled" when the plan has no AI step. For the P0 embedding
	// plan it is the embedding step state. For the semantic plans it
	// summarizes AICapabilities: "pending" while any capability is
	// pending, else "succeeded" when all succeeded, "failed" when none
	// succeeded, "partial" otherwise.
	AI string `json:"ai"`
	// AICapabilities is the per-capability state of a semantic plan
	// (vision, embed_image, index, snapshot): succeeded, failed, missing
	// (not in the plan, canceled, superseded, or never finished in a
	// terminal job) or pending (not yet terminal). Absent for other plans.
	AICapabilities map[string]string `json:"ai_capabilities,omitempty"`
}

// aiCapabilitySteps are the AI-related steps of the semantic plans.
var aiCapabilitySteps = []string{jobs.P2VisionStep, jobs.P2EmbedImageStep, jobs.P2IndexStep, jobs.P2SnapshotStep}

// aiCapabilityState maps a step state to a capability state.
func aiCapabilityState(s jobs.State) string {
	switch s {
	case jobs.StateSucceeded:
		return "succeeded"
	case jobs.StateFailed:
		return "failed"
	case jobs.StateCanceled, jobs.StateSuperseded:
		return "missing"
	}
	return "pending"
}

// semanticAI fills the AI dimension of a semantic plan job. When the job is
// terminal, a capability that never reached a terminal state is missing.
func semanticAI(d *dimensionsView, steps []jobs.Step, jobTerminal bool) {
	caps := map[string]string{}
	for _, name := range aiCapabilitySteps {
		caps[name] = "missing"
	}
	for _, st := range steps {
		state := aiCapabilityState(st.State)
		if jobTerminal && state == "pending" {
			state = "missing"
		}
		switch st.Name {
		case jobs.P2VisionStep, jobs.P2EmbedImageStep, jobs.P2IndexStep, jobs.P2SnapshotStep:
			if !st.IsChild() {
				caps[st.Name] = state
			}
		case jobs.P2RegionDetectStep, jobs.P2RegionAnalyzeStep, jobs.P2CompareSelectStep, jobs.P2ComparePairStep,
			jobs.P2EmbedSemanticStep, jobs.P2EmbedAffectiveStep, jobs.P2EmbedSubjectStep, jobs.P2EmbedRegionStep, jobs.P2EmbedEnrichedStep, jobs.P2ContentRatingStep:
			caps[st.Name] = extendedAIState(caps[st.Name], state)
		}
	}
	n := map[string]int{}
	for _, v := range caps {
		n[v]++
	}
	switch {
	case n["pending"] > 0:
		d.AI = "pending"
	case n["succeeded"] == len(caps):
		d.AI = "succeeded"
	case n["succeeded"] == 0:
		d.AI = "failed"
	default:
		d.AI = "partial"
	}
	d.AICapabilities = caps
}

func (s *Server) jobDimensions(ctx context.Context, j jobs.Job, steps []jobs.Step, rec *storage.Record) (*dimensionsView, error) {
	// Only staged uploads stored permanently have all dimensions (a P0
	// job may be a fixture job without any receipt).
	if !jobs.StoresPermanently(j.PlanVersion) {
		return nil, nil
	}
	d := &dimensionsView{Acceptance: "staged", AI: "disabled"}
	for _, st := range steps {
		state := string(st.State)
		switch st.Name {
		case jobs.P1IngestionStep:
			v := ingestionState(st, rec)
			d.Ingestion = &v
		case jobs.P2AttributesStep:
			d.Attributes = &state
		case jobs.P0EmbeddingStep:
			d.AI = state
		}
	}
	if jobs.IsSemanticPlan(j.PlanVersion) {
		semanticAI(d, steps, j.State.Terminal())
	}
	if rec!=nil&&rec.ExactReused {
		d.AI="disabled"
		d.AICapabilities=nil
		d.Attributes=nil
	}
	if s.st.Security != nil {
		v, err := s.st.Security.Latest(ctx, j.AssetID, j.AssetRevision)
		switch {
		case errors.Is(err, jobs.ErrNotFound):
			d.Security = &securityView{State: "pending", Message: "waiting for the security check"}
		case err != nil:
			return nil, err
		default:
			sv := &securityView{State: string(v.State), Code: optString(v.Code), Message: v.State.Message(),
				DecidedAt: optTimestamp(&v.DecidedAt), Engine: optString(v.Engine.Name)}
			if v.Engine.SignatureVersion > 0 {
				n := v.Engine.SignatureVersion
				sv.SignatureVersion = &n
			}
			if v.State == uploadsec.StatePassed {
				_, perr := s.st.Security.Preview(ctx, v.ID)
				sv.PreviewAvailable = perr == nil
			}
			d.Security = sv
		}
	}
	return d, nil
}

// ingestionState maps the ingestion step and storage record to the
// ingestion dimension.
func ingestionState(st jobs.Step, rec *storage.Record) string {
	if rec != nil {
		switch rec.State {
		case storage.StateStored:
			if rec.Provenance == storage.ProvenanceDuplicate {
				return "duplicate"
			}
			return "stored"
		case storage.StateUnresolved, storage.StateUncertain:
			return "needs_reconciliation"
		}
	}
	switch st.State {
	case jobs.StatePending, jobs.StateQueued:
		return "queued"
	case jobs.StateRunning, jobs.StateCancelRequested:
		return "running"
	case jobs.StateRetryWait:
		return "retry_wait"
	case jobs.StateFailed:
		return "failed"
	case jobs.StateCanceled, jobs.StateSuperseded:
		return "canceled"
	}
	return string(st.State)
}
