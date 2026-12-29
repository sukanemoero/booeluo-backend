package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

type ReprocessService interface {
	CreateReprocess(context.Context, jobs.ReprocessRequest) (jobs.Job, bool, error)
}

var recoveryRouteTable = []routeSpec{
	{http.MethodGet, "/v1/assets/{id}/processing", authClient, false, (*Server).getProcessing},
	{http.MethodPost, "/v1/assets/{id}/reprocess", authClient, false, (*Server).reprocessAsset},
	{http.MethodPost, "/v1/assets/{id}/profile-apply", authClient, false, (*Server).applyCoreProfile},
	{http.MethodPost, "/v1/jobs/{id}/steps/{step_id}/retry", authClient, false, (*Server).repairStep},
}

type reprocessBody struct {
	Capability string `json:"capability"`
	Revision int `json:"expected_asset_revision"`
	Generation int64 `json:"expected_generation"`
}

func (s *Server) reprocessAsset(w http.ResponseWriter,r *http.Request,p *principal) {
	id,ok := s.validID(w,r)
	if !ok { return }
	var b reprocessBody
	if e := s.decodeJSON(w,r,&b); e != nil { s.writeError(w,r,e); return }
	if b.Revision<1 || b.Revision>maxRevision || b.Generation<1 {
		s.writeError(w,r,badRequest("invalid_parameter","expected revision and generation are required")); return
	}
	s.submitReprocess(w,r,p,jobs.ReprocessRequest{AssetID:id,Revision:b.Revision,Generation:b.Generation,Target:jobs.RepairTarget(b.Capability)})
}

func (s *Server) repairStep(w http.ResponseWriter,r *http.Request,p *principal) {
	if e:=s.requireEmptyBody(w,r); e!=nil {s.writeError(w,r,e);return}
	j,ok:=s.visibleJob(w,r,p)
	if !ok{return}
	id:=strings.ToLower(r.PathValue("step_id"))
	if !uuidRe.MatchString(id){s.writeError(w,r,errNotFound);return}
	steps,err:=s.st.Jobs.Steps(r.Context(),j.ID)
	if err!=nil{s.storeError(w,r,"get repair source",err);return}
	for _,st:=range steps{
		if st.ID==id {
			s.submitReprocess(w,r,p,jobs.ReprocessRequest{AssetID:j.AssetID,Revision:j.AssetRevision,Generation:j.AssetGeneration,Target:jobs.RepairTarget(st.Name),SourceJobID:j.ID,SourceStepID:st.ID})
			return
		}
	}
	s.writeError(w,r,errNotFound)
}

func (s *Server) submitReprocess(w http.ResponseWriter,r *http.Request,p *principal,req jobs.ReprocessRequest){
	key,e:=idempotencyKey(r)
	if e!=nil{s.writeError(w,r,e);return}
	version,ok:=jobs.ReprocessVersion(req.Target)
	if !ok{s.writeError(w,r,badRequest("unsupported_capability","the capability is not a supported repair or reprocess target"));return}
	// Integrated provider operations must obtain a job-scoped Core receipt
	// before admission; no legacy global binding or unpinned repair fallback.
	// Historical step retries pin to the exact original Core resource/revision
	// from the source job's immutable execution snapshot under a new receipt.
	if s.opts.AuthMode==federation.AuthModeIntegrated && req.Target!=jobs.ImageRelationshipsCapability {
		if req.SourceJobID=="" || s.st.CoreSnapshots==nil || !s.coreProfileApplyEnabled() {
			s.writeError(w,r,newError(http.StatusConflict,"core_profile_required","use a selected Core Profile; unpinned reprocess is not allowed in integrated mode"))
			return
		}
		oldSnap,err:=s.st.CoreSnapshots.GetSnapshotByJob(r.Context(),req.SourceJobID)
		if err!=nil {
			s.writeError(w,r,newError(http.StatusConflict,"core_profile_required","source job lacks an immutable Core execution snapshot for pinned retry"))
			return
		}
		req.Principal,req.Admin,req.Key,req.TraceID=p.name,p.admin,key,requestID(r.Context())
		if req.ValidateCoreIntent(oldSnap.CoreResourceID,oldSnap.CoreRevisionID)!=nil {
			s.writeError(w,r,newError(http.StatusUnprocessableEntity,"profile_admission_blocked","historical target or pinned Core revision is not eligible for retry"))
			return
		}
		s.admitCoreProfileRequest(w,r,p,req,oldSnap.CoreResourceID,oldSnap.CoreRevisionID)
		return
	}
	port,ok:=s.st.Jobs.(ReprocessService)
	if !ok{s.writeError(w,r,errAnalysisNotEnabled);return}
	req.Principal,req.Admin,req.Key,req.TraceID=p.name,p.admin,key,requestID(r.Context())
	// An existing key is resolved by the durable admission service before
	// applying current configuration. It must match the original intent.
	_,err:=s.st.Jobs.FindByKey(r.Context(),p.name,jobs.ReprocessScope,key)
	if errors.Is(err,jobs.ErrNotFound){
        if s.opts.ManagedPlan!=nil&&req.SourceJobID!=""{
            old,err:=s.st.Jobs.Get(r.Context(),req.SourceJobID)
            if err!=nil{s.storeError(w,r,"find repair source",err);return}
            bound,err:=jobs.BoundPlan(old)
            if err!=nil{s.writeError(w,r,errPlanUnavailable);return}
            req.Bindings=jobs.BindingsOf(bound)
        }else{
            plan,e:=s.admissionPlanContext(r.Context(),version,p.name,"");if e!=nil{s.writeError(w,r,e);return}
            req.Bindings=jobs.BindingsOf(plan)
        }
    }else if err!=nil{s.storeError(w,r,"find reprocess request",err);return}
    if s.opts.ManagedPlan==nil{req.Bindings=s.opts.SemanticBindings}
	job,created,err:=port.CreateReprocess(r.Context(),req)
	switch {
	case errors.Is(err,jobs.ErrConflict):s.conflict(w,r)
	case errors.Is(err,jobs.ErrNotFound):s.writeError(w,r,errNotFound)
	case errors.Is(err,jobs.ErrContentRatingRefreshBusy):s.writeError(w,r,errAnalysisInProgress)
	case errors.Is(err,jobs.ErrQuarantined):s.writeError(w,r,errQuarantined)
	case errors.Is(err,jobs.ErrInputInvalidated):s.writeError(w,r,errInputInvalidated)
	case errors.Is(err,jobs.ErrRepairIneligible):
		s.writeError(w,r,newError(http.StatusConflict,"repair_ineligible","source, prerequisite, retry budget or pinned profile is no longer eligible"))
	case errors.Is(err,jobs.ErrPlanSourceMismatch):s.writeError(w,r,newError(http.StatusUnprocessableEntity,"plan_source_mismatch","only a stored upload can be reprocessed"))
	case errors.Is(err,jobs.ErrInvalidArgument):s.writeError(w,r,badRequest("invalid_parameter","invalid reprocess request or profile"))
	case err!=nil:s.storeError(w,r,"admit reprocess",err)
	case !created:s.replay(w,r,job)
	default:
		w.Header().Set("Location",jobPath(job.ID))
		s.metrics.jobsAccepted.Add(1)
		s.writeJSON(w,r,http.StatusAccepted,summarize(job))
	}
}
