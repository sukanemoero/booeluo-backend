package api

// External transfer approval write routes and the p2-semantic-v3
// analysis refresh (S4 integration).
//
// An asset's image bytes (and derivatives) are sent to an external model
// provider only while the asset carries an active external_model approval
// (internal/core/transfer). The owner (or an administrator) grants or
// revokes it per asset; administrators can grant it for a list of asset
// IDs in one request. Revocation takes effect for every later send.

import (
	"context"
	"errors"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// TransferService grants and revokes external transfer approvals
// (postgres.TransferStore in production).
type TransferService interface {
	Approve(ctx context.Context, v knowledge.Viewer, assetID, note string) (transfer.Approval, bool, error)
	Revoke(ctx context.Context, v knowledge.Viewer, assetID string) (transfer.Approval, error)
}

// AnalysisService creates p2-semantic-v3-refresh jobs (postgres.JobStore).
type AnalysisService interface {
	CreateAnalysisRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error)
}

type RepresentationRefreshService interface {
	CreateRepresentationRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error)
}

type FineGrainedRefreshService interface {
	CreateFineGrainedRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error)
}

type ContentRatingRefreshService interface {
	CreateContentRatingRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error)
}

type IndependentContentRatingRefreshService interface {
	CreateIndependentContentRatingRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error)
}

// MaxApprovalBatch bounds the admin bulk approval.
const MaxApprovalBatch = 50

var transferRouteTable = []routeSpec{
	{http.MethodPost, "/v1/assets/{id}/transfer-approval", authClient, false, (*Server).approveTransfer},
	{http.MethodDelete, "/v1/assets/{id}/transfer-approval", authClient, false, (*Server).revokeTransfer},
	{http.MethodPost, "/v1/admin/transfer-approvals", authAdmin, false, (*Server).approveTransfers},
	{http.MethodPost, "/v1/assets/{id}/analysis/refresh", authClient, false, (*Server).refreshAnalysis},
}

var (
	errTransfersNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "external transfer approvals are not enabled on this server"}
	errAnalysisNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "analysis refresh is not enabled on this server"}
	errAnalysisInProgress = newError(http.StatusConflict, "analysis_refresh_in_progress",
		"another principal's analysis refresh of this asset revision is in progress")
	errQuarantined = newError(http.StatusConflict, "asset_quarantined",
		"the asset's stored content no longer matches its verified digest; it is quarantined")
)

type approvalRequest struct {
	Note string `json:"note"`
}

type approvalView struct {
	AssetID    string  `json:"asset_id"`
	Scope      string  `json:"scope"`
	Active     bool    `json:"active"`
	ApprovedBy string  `json:"approved_by"`
	ApprovedAt string  `json:"approved_at"`
	Note       string  `json:"note"`
	RevokedAt  *string `json:"revoked_at"`
}

func approvalJSON(a transfer.Approval) approvalView {
	return approvalView{AssetID: a.AssetID, Scope: a.Scope, Active: a.Active(), ApprovedBy: a.ApprovedBy,
		ApprovedAt: timestamp(a.ApprovedAt), Note: a.Note, RevokedAt: optTimestamp(a.RevokedAt)}
}

func (s *Server) transfersOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.Transfers == nil {
		s.writeError(w, r, errTransfersNotEnabled)
		return false
	}
	return true
}

func (s *Server) approveTransfer(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.transfersOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	var req approvalRequest
	if e := s.decodeOptionalJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	a, created, err := s.st.Transfers.Approve(r.Context(), viewer(p), id, req.Note)
	if err != nil {
		s.knowledgeError(w, r, "approve transfer", err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		s.log.Info("external transfer approved", "asset_id", id, "principal", p.name)
	}
	s.writeJSON(w, r, status, approvalJSON(a))
}

func (s *Server) revokeTransfer(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.transfersOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	a, err := s.st.Transfers.Revoke(r.Context(), viewer(p), id)
	if err != nil {
		s.knowledgeError(w, r, "revoke transfer", err)
		return
	}
	s.log.Info("external transfer revoked", "asset_id", id, "principal", p.name)
	s.writeJSON(w, r, http.StatusOK, approvalJSON(a))
}

type bulkApprovalRequest struct {
	AssetIDs []string `json:"asset_ids"`
	Note     string   `json:"note"`
}

type bulkApprovalResult struct {
	AssetID  string        `json:"asset_id"`
	Status   string        `json:"status"` // approved | already_approved | not_found | error
	Approval *approvalView `json:"approval,omitempty"`
}

// approveTransfers grants the approval for the listed asset IDs (admin).
// Each ID is processed independently; the response lists every outcome.
func (s *Server) approveTransfers(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.transfersOn(w, r) {
		return
	}
	var req bulkApprovalRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	if len(req.AssetIDs) < 1 || len(req.AssetIDs) > MaxApprovalBatch {
		s.writeError(w, r, badRequest("invalid_parameter", "asset_ids must list 1..50 asset IDs"))
		return
	}
	seen := map[string]bool{}
	for _, id := range req.AssetIDs {
		if !uuidRe.MatchString(id) || seen[id] {
			s.writeError(w, r, badRequest("invalid_parameter", "asset_ids must be distinct lowercase UUIDs"))
			return
		}
		seen[id] = true
	}
	out := make([]bulkApprovalResult, 0, len(req.AssetIDs))
	for _, id := range req.AssetIDs {
		a, created, err := s.st.Transfers.Approve(r.Context(), viewer(p), id, req.Note)
		res := bulkApprovalResult{AssetID: id}
		switch {
		case errors.Is(err, jobs.ErrNotFound):
			res.Status = "not_found"
		case err != nil:
			s.log.Warn("bulk transfer approval failed", "asset_id", id, "error", err)
			res.Status = "error"
		default:
			v := approvalJSON(a)
			res.Approval = &v
			res.Status = "already_approved"
			if created {
				res.Status = "approved"
				s.log.Info("external transfer approved", "asset_id", id, "principal", p.name, "bulk", true)
			}
		}
		out = append(out, res)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"results": out})
}

// refreshAnalysis accepts a p2-semantic-v3-refresh job (region and
// comparison branches) for the asset's current stored revision. The job
// runs as the caller: comparison candidates are the caller's visible
// assets, and only approved assets are ever sent.
func (s *Server) refreshAnalysis(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Analysis == nil {
		s.writeError(w, r, errAnalysisNotEnabled)
		return
	}
	key, e := idempotencyKey(r)
	if e == nil {
		e = s.requireEmptyBody(w, r)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	// New refresh jobs bind the configured profiles; a replay of an
	// accepted one is recognized by the store under the job's own plan.
	version := jobs.P2SemanticV3RefreshPlanVersion
	q := r.URL.Query()
	if r.URL.RawQuery != "" {
		values := q["plan"]
		if len(q) != 1 || len(values) != 1 || (values[0] != jobs.P2SemanticV3RefreshPlanVersion && values[0] != jobs.P2RepresentationRefreshPlanVersion && values[0] != jobs.P2FineGrainedRefreshPlanVersion && values[0] != jobs.P2ContentRatingRefreshPlanVersion && values[0] != jobs.P2IndependentRatingRefreshVersion) {
			s.writeError(w, r, newError(http.StatusBadRequest, "invalid_refresh_plan", "plan must select a supported refresh version"))
			return
		}
		version = values[0]
	}
	var plan jobs.Plan
    var replay *jobs.Job
    if s.opts.ManagedPlan!=nil{
        scope:=map[string]string{
            jobs.P2SemanticV3RefreshPlanVersion:"POST/v1/assets/analysis/refresh",
            jobs.P2RepresentationRefreshPlanVersion:"POST/v1/assets/representations/refresh",
            jobs.P2FineGrainedRefreshPlanVersion:"POST/v1/assets/fine-grained/refresh",
            jobs.P2ContentRatingRefreshPlanVersion:"POST/v1/assets/content-rating/refresh",
            jobs.P2IndependentRatingRefreshVersion:"POST/v1/assets/independent-content-rating/refresh",
        }[version]
        old,err:=s.st.Jobs.FindByKey(r.Context(),p.name,scope,key)
        if err==nil{replay=&old}else if !errors.Is(err,jobs.ErrNotFound){s.storeError(w,r,"find refresh replay",err);return}
    }
    if replay!=nil{
        if replay.PlanVersion!=version||replay.AssetID!=id{s.conflict(w,r);return}
        var err error
        plan,err=jobs.BoundPlan(*replay);if err!=nil{s.writeError(w,r,errPlanUnavailable);return}
    }else{
        plan,e=s.admissionPlanContext(r.Context(),version,p.name,"")
        if e!=nil{s.writeError(w,r,e);return}
    }
	traceID := requestID(r.Context())
	var job jobs.Job
	var created bool
	var err error
	if version == jobs.P2IndependentRatingRefreshVersion {
		reps, ok := s.st.Analysis.(IndependentContentRatingRefreshService)
		if !ok {
			s.writeError(w, r, errAnalysisNotEnabled)
			return
		}
		job, created, err = reps.CreateIndependentContentRatingRefresh(r.Context(), p.name, p.admin, id, key, traceID, jobs.BindingsOf(plan))
	} else if version == jobs.P2ContentRatingRefreshPlanVersion {
		reps, ok := s.st.Analysis.(ContentRatingRefreshService)
		if !ok {
			s.writeError(w, r, errAnalysisNotEnabled)
			return
		}
		job, created, err = reps.CreateContentRatingRefresh(r.Context(), p.name, p.admin, id, key, traceID, jobs.BindingsOf(plan))
	} else if version == jobs.P2FineGrainedRefreshPlanVersion {
		reps, ok := s.st.Analysis.(FineGrainedRefreshService)
		if !ok {
			s.writeError(w, r, errAnalysisNotEnabled)
			return
		}
		job, created, err = reps.CreateFineGrainedRefresh(r.Context(), p.name, p.admin, id, key, traceID, jobs.BindingsOf(plan))
	} else if version == jobs.P2RepresentationRefreshPlanVersion {
		reps, ok := s.st.Analysis.(RepresentationRefreshService)
		if !ok {
			s.writeError(w, r, errAnalysisNotEnabled)
			return
		}
		job, created, err = reps.CreateRepresentationRefresh(r.Context(), p.name, p.admin, id, key, traceID, jobs.BindingsOf(plan))
	} else {
		job, created, err = s.st.Analysis.CreateAnalysisRefresh(r.Context(), p.name, p.admin, id, key, traceID, jobs.BindingsOf(plan))
	}
	switch {
	case errors.Is(err, jobs.ErrQuarantined):
		s.writeError(w, r, errQuarantined)
	case errors.Is(err, jobs.ErrContentRatingRefreshBusy):
		s.writeError(w, r, newError(http.StatusConflict, "analysis_refresh_in_progress", "another analysis of this asset revision is in progress"))
	case errors.Is(err, jobs.ErrConflict):
		s.conflict(w, r)
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errNotFound)
	case errors.Is(err, metadata.ErrNotStored), errors.Is(err, jobs.ErrInvalidTransition):
		s.writeError(w, r, errStorageNotStored)
	case errors.Is(err, jobs.ErrPlanSourceMismatch):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "plan_source_mismatch",
			"only a stored upload can be analysed"))
	case errors.Is(err, jobs.ErrInputInvalidated):
		s.writeError(w, r, errInputInvalidated)
	case err != nil:
		s.storeError(w, r, "create analysis refresh", err)
	case created:
		w.Header().Set("Location", jobPath(job.ID))
		s.metrics.jobsAccepted.Add(1)
		s.log.Info("analysis refresh accepted", "request_id", traceID, "job_id", job.ID, "asset_id", job.AssetID,
			"principal", p.name, "plan_version", job.PlanVersion)
		s.writeJSON(w, r, http.StatusAccepted, summarize(job))
	case job.Principal == p.name && job.IdempotencyKey == key:
		s.replay(w, r, job)
	case p.canSee(job.Principal):
		w.Header().Set("Location", jobPath(job.ID))
		s.writeJSON(w, r, http.StatusOK, summarize(job))
	default:
		s.writeError(w, r, errAnalysisInProgress)
	}
}
