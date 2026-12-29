package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type coreReprocessService interface {
	ReserveCoreReprocess(context.Context,jobs.ReprocessRequest,int64,int64)(jobs.Job,bool,error)
	CreateCoreReprocess(context.Context,jobs.ReprocessRequest,federation.PreparedReprocess)(jobs.Job,bool,error)
}

func(s *Server)coreProfileApplyEnabled()bool{
	_,ok:=s.st.Jobs.(coreReprocessService)
	return ok && s.opts.AuthMode==federation.AuthModeIntegrated && s.opts.CoreTokenVerifier!=nil &&
		s.st.ExecutionCoordinator!=nil && s.st.CoreProfileCompiler!=nil && s.st.CoreProfileAuthorize!=nil
}

func(s *Server)nativeMediaExecutionEnabled(ctx context.Context)bool{
	return s.coreProfileApplyEnabled() && s.st.NativeMediaForAsset!=nil && s.st.NativeMediaBinder!=nil &&
		s.st.NativeMediaAvailable!=nil && s.st.NativeMediaAvailable(ctx)
}

type profileApplyBody struct{
	Capability string `json:"capability"`
	Revision int `json:"expected_asset_revision"`
	Generation int64 `json:"expected_generation"`
	ResourceID int64 `json:"core_resource_id"`
	RevisionID int64 `json:"core_revision_id"`
}

func(s *Server)applyCoreProfile(w http.ResponseWriter,r *http.Request,p *principal){
	w.Header().Set("Cache-Control","no-store")
	if !s.coreProfileApplyEnabled(){s.writeError(w,r,errNotEnabled);return}
	if !slices.Contains(p.scopes,"backend.jobs.write"){s.writeError(w,r,errForbidden);return}
	id,ok:=s.validID(w,r)
	if !ok{return}
	var b profileApplyBody
	if e:=s.decodeJSON(w,r,&b);e!=nil{s.writeError(w,r,e);return}
	key,e:=idempotencyKey(r)
	if e!=nil{s.writeError(w,r,e);return}
	req:=jobs.ReprocessRequest{Principal:p.name,AssetID:id,Revision:b.Revision,Generation:b.Generation,Target:b.Capability,Key:key,TraceID:requestID(r.Context())}
	if b.Revision>maxRevision||req.ValidateCoreIntent(b.ResourceID,b.RevisionID)!=nil{
		s.writeError(w,r,badRequest("invalid_profile_apply","a supported capability, exact asset revision/generation and positive Core profile/revision IDs are required"));return
	}
	s.admitCoreProfileRequest(w,r,p,req,b.ResourceID,b.RevisionID)
}

func(s *Server)admitCoreProfileRequest(w http.ResponseWriter,r *http.Request,p *principal,req jobs.ReprocessRequest,resourceID,revisionID int64){
	// Only the BFF's separate verified Core audience token can delegate.
	// The browser cannot supply a subject token in JSON.
	values:=r.Header.Values("X-Core-Delegation-Token")
	if len(values)!=1||strings.TrimSpace(values[0])==""{s.writeError(w,r,errUnauthorized);return}
	raw:=strings.TrimSpace(values[0])
	claims,err:=s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(),raw)
	if err!=nil{s.profileApplyError(w,r,err);return}
	owner,err:=claims.PrincipalKey()
	if err!=nil||owner!=p.name||!claims.HasScope("core.registry.use"){s.writeError(w,r,errForbidden);return}
	acr:=s.opts.CoreProfileRequiredACR
	if acr==""{acr=federation.DefaultRequiredACR}
	if claims.ACR!=acr{s.profileApplyError(w,r,federation.ErrInsufficientAssurance);return}
	port:=s.st.Jobs.(coreReprocessService)
	old,replayed,err:=port.ReserveCoreReprocess(r.Context(),req,resourceID,revisionID)
	if err!=nil{s.profileApplyError(w,r,err);return}
	if replayed{s.replay(w,r,old);return}
	var source *federation.NativeMediaSource
	if s.st.NativeMediaForAsset!=nil {
		source,err=s.st.NativeMediaForAsset(r.Context(),req)
		if err!=nil{s.profileApplyError(w,r,err);return}
	}
	if source!=nil {
		if !claims.HasScope("core.library.read"){s.writeError(w,r,errForbidden);return}
		if !jobs.CoreNativeProfileTarget(req.Target){s.profileApplyError(w,r,jobs.ErrPlanSourceMismatch);return}
		if !s.nativeMediaExecutionEnabled(r.Context()){s.profileApplyError(w,r,federation.ErrCoreUnavailable);return}
	}
	snap,err:=s.st.ExecutionCoordinator.AcquireSnapshot(r.Context(),execution.AcquireRequest{
		JobID:jobs.CoreReprocessJobID(p.name,req.Key),CoreResourceID:resourceID,CoreRevisionID:revisionID,SubjectToken:secrets.New(raw)})
	if err!=nil{s.profileApplyError(w,r,err);return}
	// Exact receipt identity, including caller, is checked again before
	// any plan compilation or durable job insertion.
	kind,res,rev,err:=snap.Snapshot.RootIdentity()
	subject,subErr:=federation.SubjectKey(snap.SubjectIssuer,snap.SubjectID)
	if err!=nil||subErr!=nil||subject!=p.name||kind!="profile"||res!=resourceID||rev!=revisionID||
		snap.CoreResourceID!=res||snap.CoreRevisionID!=rev||snap.JobID!=jobs.CoreReprocessJobID(p.name,req.Key)||snap.Snapshot.JobID!=snap.JobID||snap.SnapshotID!=snap.Snapshot.SnapshotID||snap.Snapshot.Validate()!=nil{
		s.profileApplyError(w,r,federation.ErrInvalidSnapshot);return
	}
	// Recovered receipts do not constitute live use permission.
	if source==nil {
		if err:=s.st.CoreProfileAuthorize(r.Context(),snap);err!=nil{s.profileApplyError(w,r,err);return}
	}
	plan,bindings,err:=s.st.CoreProfileCompiler(snap,req.Target)
	if err!=nil{s.writeError(w,r,newError(http.StatusUnprocessableEntity,"profile_incompatible","selected Profile cannot execute this capability with the supported adapter and deployment policy"));return}
	if source!=nil {
		// Binding is idempotent and revalidates both the human and the
		// exact redeemed resource graph. No token is persisted.
		if err:=s.st.NativeMediaBinder(r.Context(),snap,*source,secrets.New(raw));err!=nil{s.profileApplyError(w,r,err);return}
	}
	job,created,err:=port.CreateCoreReprocess(r.Context(),req,federation.PreparedReprocess{Snapshot:snap,Plan:plan,Bindings:bindings,NativeSource:source})
	if err!=nil{s.profileApplyError(w,r,err);return}
	if !created{s.replay(w,r,job);return}
	w.Header().Set("Location",jobPath(job.ID))
	s.metrics.jobsAccepted.Add(1)
	s.writeJSON(w,r,http.StatusAccepted,summarize(job))
}

func(s *Server)profileApplyError(w http.ResponseWriter,r *http.Request,err error){
	switch{
	case errors.Is(err,jobs.ErrConflict):s.conflict(w,r)
	case errors.Is(err,jobs.ErrNotFound):s.writeError(w,r,errNotFound)
	case errors.Is(err,jobs.ErrContentRatingRefreshBusy):s.writeError(w,r,errAnalysisInProgress)
	case errors.Is(err,jobs.ErrQuarantined):s.writeError(w,r,errQuarantined)
	case errors.Is(err,jobs.ErrInputInvalidated):s.writeError(w,r,errInputInvalidated)
	case errors.Is(err,transfer.ErrNotApproved):s.writeError(w,r,newError(http.StatusForbidden,"transfer_not_approved","external transfer approval is required"))
	case errors.Is(err,federation.ErrInsufficientAssurance):s.writeError(w,r,newError(http.StatusForbidden,"insufficient_assurance","higher authentication assurance is required"))
	case errors.Is(err,federation.ErrForbidden):s.writeError(w,r,errForbidden)
	case errors.Is(err,federation.ErrUnauthorized),errors.Is(err,federation.ErrDelegationRequired),errors.Is(err,federation.ErrInvalidToken),errors.Is(err,federation.ErrWrongAudience):s.writeError(w,r,errUnauthorized)
	case errors.Is(err,federation.ErrRevisionChanged),errors.Is(err,federation.ErrRevisionOrResourceNotFound),errors.Is(err,federation.ErrGrantConsumed):
		s.writeError(w,r,newError(http.StatusConflict,"execution_snapshot_conflict","selected Profile revision changed or cannot be authorized"))
	case errors.Is(err,federation.ErrCoreUnavailable),errors.Is(err,federation.ErrSecurityUnavailable),errors.Is(err,federation.ErrRedemptionUncertain):
		s.writeError(w,r,&apiError{status:http.StatusServiceUnavailable,code:"peer_unavailable",message:"execution authority unavailable; retry the same request",retryAfter:5})
	case errors.Is(err,jobs.ErrPlanSourceMismatch),errors.Is(err,jobs.ErrRepairIneligible),errors.Is(err,jobs.ErrInvalidArgument):
		s.writeError(w,r,newError(http.StatusUnprocessableEntity,"profile_admission_blocked","stored asset, prerequisites or operator budget account unavailable"))
	case errors.Is(err,federation.ErrInvalidSnapshot),errors.Is(err,federation.ErrSnapshotNotFound):
		s.writeError(w,r,newError(http.StatusServiceUnavailable,"snapshot_unavailable","verified execution receipt unavailable"))
	default:s.storeError(w,r,"Core Profile apply",err)
	}
}
