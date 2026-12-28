package api

import (
	"context"
	"errors"
	"maps"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

type processingReader interface {
	Processing(context.Context,knowledge.Viewer,string)(views.ProcessingStatus,error)
}

func(s *Server) getProcessing(w http.ResponseWriter,r *http.Request,p *principal){
	id,ok:=s.validID(w,r);if !ok{return}
	reader,ok:=s.st.AssetDetails.(processingReader);if !ok{s.writeError(w,r,errNotEnabled);return}
	d,err:=reader.Processing(r.Context(),viewer(p),id)
	if errors.Is(err,jobs.ErrNotFound){s.writeError(w,r,errNotFound);return}
	if err!=nil{s.storeError(w,r,"asset processing",err);return}
	seen:=map[string]bool{}
	for _,st:=range d.Stages{seen[st.Capability]=true}
	for i:=range d.Stages{if d.Stages[i].Capability==jobs.P2AttributesStep{st:=d.Stages[i];st.Capability=jobs.ImageRelationshipsCapability;d.Stages=append(d.Stages,st);seen[st.Capability]=true;break}}
	for _,name:=range []string{jobs.P2VisionStep,jobs.P2ContentRatingStep,jobs.P2EmbedImageStep,jobs.P2EmbedSemanticStep,jobs.P2EmbedAffectiveStep,jobs.P2EmbedSubjectStep,jobs.P2EmbedEnrichedStep,jobs.P2RegionDetectStep,jobs.P2EmbedRegionStep,jobs.P2CompareSelectStep,jobs.P2SnapshotStep,jobs.ImageRelationshipsCapability}{
		if !seen[name]{d.Stages=append(d.Stages,views.ProcessingStage{Capability:name,ResultState:"unknown"})}
	}
	_,enabled:=s.st.Jobs.(ReprocessService)
	for i:=range d.Stages{
		st:=&d.Stages[i]
		target:=jobs.RepairTarget(st.Capability)
		version,supported:=jobs.ReprocessVersion(target)
		a:=views.ProcessingAction{Supported:enabled&&supported}
		var plan jobs.Plan
		switch{
		case !a.Supported:a.Reason="use the dedicated operation for this stage"
		case d.BlockedReason!="":a.Reason=d.BlockedReason
		default:
			var e *apiError
			plan,e=s.admissionPlanContext(r.Context(),version,p.name,"")
			if e!=nil{a.Reason="required capability or profile is unavailable"}else{
				for _,step:=range plan.Steps{a.AffectedSteps=append(a.AffectedSteps,step.Name)}
				switch target{
				case jobs.P2EmbedSemanticStep,jobs.P2EmbedAffectiveStep,jobs.P2EmbedSubjectStep,jobs.P2EmbedEnrichedStep:
					if !d.HasSnapshot{a.Reason="a semantic snapshot is required"}
				}
				a.Allowed=a.Reason==""
			}
		}
		if d.NativeSource || s.opts.AuthMode==federation.AuthModeIntegrated && target!=jobs.ImageRelationshipsCapability {
			a.Allowed=false
			a.Reason="select a Core Profile for new provider work; pinned repair is pending"
		}
		st.Reprocess=a
		st.Retry=a
		if st.Retry.Allowed{
			e:=st.Latest
			if e==nil || e.State!="failed" || e.Canceled || (e.JobState!="failed"&&e.JobState!="succeeded"){
				st.Retry.Allowed=false;st.Retry.Reason="no eligible failed step"
			}else if old,err:=jobs.ParseDocument(e.Plan);err!=nil{
				st.Retry.Allowed=false;st.Retry.Reason="source plan is unavailable"
			}else if pinned,err:=jobs.PlanWithBindings(version,jobs.BindingsOf(old));err!=nil||(s.opts.ManagedPlan==nil&&!maps.Equal(jobs.ProfileBindings(pinned.Steps),jobs.ProfileBindings(plan.Steps))){
				st.Retry.Allowed=false;st.Retry.Reason="pinned source profile differs from current configuration"
			}
		}
	}
	// Apply eligibility is independent of the legacy global plan catalog.
	if s.coreProfileApplyEnabled(){
		d.CoreProfileApply=true
		d.CoreProfileReason=d.BlockedReason
		if d.NativeSource && !s.nativeMediaExecutionEnabled(r.Context()){
			d.CoreProfileReason="native Core execution is unavailable"
		}
		// Do not offer cross-owner admin bypass or auto-grant transfer consent.
		ownerStatus,err:=reader.Processing(r.Context(),knowledge.Viewer{Principal:p.name},id)
		if errors.Is(err,jobs.ErrNotFound){d.CoreProfileReason="only the asset owner may apply a Core Profile"}
		if err!=nil&&!errors.Is(err,jobs.ErrNotFound){s.storeError(w,r,"profile apply owner scope",err);return}
		if d.CoreProfileReason==""{
			checker,ok:=s.st.Transfers.(transfer.Checker)
			if !ok{d.CoreProfileReason="transfer authority unavailable"}else{
				approved,err:=checker.ExternalTransferApproved(r.Context(),id)
				if err!=nil{s.storeError(w,r,"profile apply transfer approval",err);return}
				if !approved{d.CoreProfileReason="external transfer approval required"}
			}
		}
		if d.CoreProfileReason==""{
			for _,stage:=range d.Stages{
				target:=stage.Capability
				if !jobs.CoreProfileTarget(target)||d.NativeSource&&!jobs.CoreNativeProfileTarget(target){continue}
				switch target{
				case jobs.P2EmbedSemanticStep,jobs.P2EmbedAffectiveStep,jobs.P2EmbedSubjectStep,jobs.P2EmbedEnrichedStep:
					if !ownerStatus.HasSnapshot{continue}
				}
				d.CoreProfileTargets=append(d.CoreProfileTargets,target)
			}
		}
	}
	s.writeJSON(w,r,http.StatusOK,d)
}
