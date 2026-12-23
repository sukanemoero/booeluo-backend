package aimanager

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// Tests owns the isolated management test runner, not production jobs.
// Static validation is allowed with AI disabled. Metadata probes must
// explicitly authorize transfer and pass the deployment AI kill switch.
type Tests struct {
	airegistry.TestStore
	drafts *Drafts
	credentials airegistry.CredentialReader
	enabled bool
	log *slog.Logger
	inference func(context.Context,aiwire.ManagedDefinition,airegistry.TestRecord,secrets.Secret,providers.ManagedSendCheck)airegistry.TestResult
}

func NewTests(store airegistry.TestStore, drafts *Drafts, credentials airegistry.CredentialReader, enabled bool, log *slog.Logger) *Tests {
	if log == nil { log = slog.Default() }
	return &Tests{TestStore:store,drafts:drafts,credentials:credentials,enabled:enabled,log:log}
}

// SetInference is called during wiring, before Run or HTTP admission.
func(s *Tests) SetInference(run func(context.Context,aiwire.ManagedDefinition,airegistry.TestRecord,secrets.Secret,providers.ManagedSendCheck)airegistry.TestResult){s.inference=run}

func (s *Tests) EnqueueTest(ctx context.Context,r airegistry.TestRequest)(airegistry.TestRecord,bool,error){
	if err:=r.Validate();err!=nil{return airegistry.TestRecord{},false,err}
	if r.Mode=="inference"&&s.inference==nil{return airegistry.TestRecord{},false,airegistry.ErrTestMode}
	if r.Mode!="validate"&&!s.enabled{return airegistry.TestRecord{},false,airegistry.ErrAIConfigDisabled}
	return s.TestStore.EnqueueTest(ctx,r)
}

// Run executes one bounded claim at a time per API role. Shared database
// admission limits apply across replicas. A lost lease is never replayed.
func(s *Tests) Run(ctx context.Context)error{
	ticker:=time.NewTicker(500*time.Millisecond)
	defer ticker.Stop()
	lastPrune:=time.Time{}
	for {
		select{case <-ctx.Done():return nil;case <-ticker.C:}
		claimCtx,cancel:=context.WithTimeout(ctx,5*time.Second)
		t,ok,err:=s.ClaimTest(claimCtx)
		cancel()
		if err!=nil{
			s.log.Debug("AI management test claim unavailable")
			continue
		}
		if ok{
			runCtx,stop:=context.WithTimeout(ctx,30*time.Second)
			result:=s.execute(runCtx,t)
			stop()
			finishCtx,finish:=context.WithTimeout(context.WithoutCancel(ctx),5*time.Second)
			err:=s.FinishTest(finishCtx,t.ID,t.Lease,result)
			finish()
			if err!=nil&&!errors.Is(err,airegistry.ErrTestNotRunning){
				s.log.Warn("AI management test completion unavailable","test_id",t.ID)
			}
		}
		if time.Since(lastPrune)>=time.Hour {
			pruneCtx,stop:=context.WithTimeout(ctx,5*time.Second)
			err:=s.PruneTests(pruneCtx)
			stop()
			if err==nil{lastPrune=time.Now()}
		}
	}
}

func testResult(status,code string)airegistry.TestResult{
	return airegistry.TestResult{Status:status,Code:code}
}

func safeTestFailure(err error)airegistry.TestResult{
	switch{
	case errors.Is(err,aiendpoint.ErrNotAllowed):return testResult("failed","endpoint_not_allowed")
	case errors.Is(err,airegistry.ErrCredentialMissing),errors.Is(err,airegistry.ErrCredentialRevoked):return testResult("failed","credential_missing")
	case errors.Is(err,airegistry.ErrCredentialAuthority):return testResult("failed","credential_authority_unavailable")
	case errors.Is(err,airegistry.ErrInvalidDraft),errors.Is(err,airegistry.ErrIncompatible):return testResult("failed","configuration_invalid")
	case errors.Is(err,airegistry.ErrDraftNotFound):return testResult("failed","revision_unavailable")
	case errors.Is(err,context.Canceled),errors.Is(err,context.DeadlineExceeded):return testResult("inconclusive","timeout_or_canceled")
	default:return testResult("inconclusive","configuration_unavailable")
	}
}

func(s *Tests) execute(ctx context.Context,t airegistry.TestRecord)airegistry.TestResult{
	kind,ref:=t.Kind,t.Resource
	if kind==airegistry.Models&&t.Mode=="inference"{kind,ref=airegistry.Profiles,t.TestProfile}
	var profileDraft,modelDraft,connectionDraft airegistry.Draft
	var profile *airegistry.ProfileDraft
	var profileID string
	var model *airegistry.ModelDraft
	var child *airegistry.Definition
	var childKind airegistry.Kind
	var conn providers.ManagedConnection
	for i:=0;i<4;i++{
		d,err:=s.drafts.GetDraft(ctx,kind,ref.ID,ref.Revision)
		if err!=nil{return safeTestFailure(err)}
		def:=d.Definition
		if err:=def.Validate(kind);err!=nil{return safeTestFailure(err)}
		if child!=nil{
			if err:=child.CheckDependency(childKind,def);err!=nil{return safeTestFailure(err)}
		}
		switch kind{
		case airegistry.Profiles:profile,profileID=def.Profile,d.ID;profileDraft=d
		case airegistry.Models:model=def.Model;modelDraft=d
			if t.Kind==airegistry.Models&&ref!=t.Resource{return testResult("failed","configuration_invalid")}
		case airegistry.Connections:connectionDraft=d;conn=providers.ManagedConnection{Ref:ref,Definition:*def.Connection}
		}
		if kind==airegistry.Connections{break}
		parent,ok:=def.Dependency(kind)
		if !ok{return testResult("failed","configuration_invalid")}
		child,childKind=&def,kind
		kind,ref=parent.Kind,parent.Ref
	}
	if conn.Ref!=t.Connection{return testResult("failed","configuration_invalid")}
	if _,err:=providers.NewManagedPlanClient(conn,s.drafts.policy);err!=nil{return safeTestFailure(err)}
	if profile!=nil{
		if model==nil{return testResult("failed","configuration_invalid")}
		if err:=providers.ValidateManagedProfile(conn,s.drafts.policy,profileID,*model,*profile);err!=nil{return safeTestFailure(err)}
	}
	if t.Mode=="validate"{return testResult("passed","static_validation_passed")}
	if (t.Mode!="probe"&&t.Mode!="inference")||!t.AllowExternal||!s.enabled{return testResult("failed","ai_disabled")}
	var key secrets.Secret
	if conn.Definition.Auth=="api_key"{
		if s.credentials==nil{return testResult("failed","credential_authority_unavailable")}
		var gen int64
		var err error
		key,gen,err=s.credentials.ResolveCredential(ctx,conn.Ref)
		if err!=nil{return safeTestFailure(err)}
		if gen!=t.CredentialGeneration{return testResult("failed","credential_changed")}
	}
	check:=func(ctx context.Context)error{
		if !s.enabled{return airegistry.ErrAIConfigDisabled}
		if err:=s.CheckTestRunning(ctx,t.ID,t.Lease);err!=nil{return err}
		if _,err:=s.drafts.GetDraft(ctx,airegistry.Connections,conn.Ref.ID,conn.Ref.Revision);err!=nil{return err}
		if conn.Definition.Auth=="api_key"{
			return s.credentials.CheckCredentialGeneration(ctx,conn.Ref,t.CredentialGeneration)
		}
		return nil
	}
	if t.Mode=="inference"{
		if s.inference==nil||profile==nil||model==nil{return testResult("failed","configuration_invalid")}
		return s.inference(ctx,aiwire.ManagedDefinition{Profile:profileDraft,Model:modelDraft,Connection:connectionDraft,AnalysisPreprocessing:content.AnalysisConditionalV2},t,key,check)
	}
	client,err:=providers.NewManagedClient(conn,s.drafts.policy,key,1,true,check)
	if err!=nil{return safeTestFailure(err)}
	defer client.CloseIdleConnections()
	probe:=client.ProbeModels(ctx)
	if probe.Status!="passed"{return testResult(probe.Status,probe.Code)}
	if model!=nil{
		if !slices.Contains(probe.Models,model.Name){return testResult("inconclusive","model_not_listed")}
		return testResult("inconclusive","inference_unverified")
	}
	result:=testResult("passed",probe.Code)
	if t.Discovery{result.Models=probe.Models}
	return result
}
