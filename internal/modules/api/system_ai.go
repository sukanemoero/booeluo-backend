package api

import (
	"context"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// AIStatusSource reports the AI capabilities, search defaults and budget
// of this installation (wired by cmd/api from the provider registry and
// the budget ledger). The server adds the plans. A nil source means AI is
// disabled.
type AIStatusSource interface {
	AIStatus(ctx context.Context) (views.AIStatus, error)
}

// disabledAIStatus is the status of an installation without AI.
func disabledAIStatus() views.AIStatus {
	st := views.AIStatus{Capabilities: make([]views.AICapability, 0, len(views.AICapabilityNames)), Budget: []views.AIBudget{}}
	for _, c := range views.AICapabilityNames {
		st.Capabilities = append(st.Capabilities, views.AICapability{Capability: c,
			BlockedCode: views.AIBlockedDisabled, BlockedReason: "AI is disabled on this server"})
	}
	return st
}

// usesAI reports whether plan v binds a provider profile (p2-semantic-v1
// runs local attribute analysis only and binds none).
func usesAI(v string) bool { return len(jobs.SemanticBindings{}.Requires(v)) > 0 }

// aiPlans lists the plans an upload may select with their availability,
// decided exactly like POST /v1/uploads decides it (selectPlan).
func (s *Server) aiPlans() []views.AIPlan {
    ctx,cancel:=context.WithTimeout(context.Background(),s.opts.RequestTimeout);defer cancel()
    return s.aiPlansContext(ctx)
}
func (s *Server) aiPlansContext(ctx context.Context)[]views.AIPlan{
	out := make([]views.AIPlan, 0, len(jobs.UploadPlanVersions()))
	for _, v := range jobs.UploadPlanVersions() {
		p := views.AIPlan{Version: v, AI: usesAI(v), Available: true}
		if _, e := s.selectPlanContext(ctx,map[string][]string{"plan": {v}},"","",nil); e != nil {
			p.Available, p.Reason = false, e.message
		}
		out = append(out, p)
	}
	return out
}

// defaultUploadPlan is the plan a client should preselect: the configured
// default when it stores permanently and is available, else the richest
// available plan (full analysis, analysis, storage with metadata, storage),
// else the configured default.
func (s *Server) defaultUploadPlan(plans []views.AIPlan) string {
	ok := map[string]bool{}
	for _, p := range plans {
		ok[p.Version] = p.Available
	}
	def := s.opts.Uploads.defaultPlan()
	if jobs.StoresPermanently(def) && ok[def] {
		return def
	}
	for _, v := range []string{jobs.P2FineGrainedPlanVersion, jobs.P2RepresentationPlanVersion,
		jobs.P2SemanticV3PlanVersion, jobs.P2SemanticV2PlanVersion,
		jobs.P1StorageMetadataPlanVersion, jobs.P1StoragePlanVersion} {
		if ok[v] {
			return v
		}
	}
	return def
}

func (s *Server) systemAI(w http.ResponseWriter, r *http.Request, _ *principal) {
	st := disabledAIStatus()
	if s.opts.AI != nil {
		got, err := s.opts.AI.AIStatus(r.Context())
		if err != nil {
			s.storeError(w, r, "system ai", err)
			return
		}
		st = got
		if st.Capabilities == nil {
			st.Capabilities = []views.AICapability{}
		}
		if st.Budget == nil {
			st.Budget = []views.AIBudget{}
		}
	}
	st.GeneratedAt = s.opts.Now().UTC()
	st.Plans = s.aiPlansContext(r.Context())
	st.DefaultPlan = s.defaultUploadPlan(st.Plans)
	s.writeJSON(w, r, http.StatusOK, st)
}
