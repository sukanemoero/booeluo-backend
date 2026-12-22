package aiwire

import (
    "context"
    "errors"
    "fmt"
    "slices"

    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// ResolveBinding selects from one immutable release. Every eligible
// contract is rebuilt through the actual adapter for its dialect before
// it participates in selection. No network or client initialization.
func(r *ManagedRuntime) ResolveBinding(ctx context.Context,rev int64,req airegistry.Requirement,choice airegistry.Selection)(airegistry.Resolution,error){
    if !r.options.Enabled()||rev<=0{return airegistry.Resolution{},airegistry.ErrNotConfigured}
    view,err:=r.store.LoadCandidateView(ctx,rev,req.Binding);if err!=nil{return airegistry.Resolution{},err}
    // Internal callers that omit a specific dialect contract accept only
    // contracts successfully recompiled and fingerprint verified below.
    anyVerified:=req.Contract==""
    if anyVerified{req.Contract="verified-managed-contract"}
    for i:=range view.Profiles{
        p:=&view.Profiles[i]
        stored,err:=r.store.LoadManagedDefinition(ctx,p.ExecutionID)
        if err!=nil{return airegistry.Resolution{},err}
        compiled,err:=CompileManagedProfile(ManagedDefinition{Profile:stored.Profile,Model:stored.Model,Connection:stored.Connection,AnalysisPreprocessing:stored.AnalysisPreprocessing},r.policy)
        if err!=nil||compiled.Profile.Fingerprint()!=stored.Execution.Fingerprint()||compiled.Profile.ContractVersion!=p.Contract||stored.Profile.Definition.Profile.Binding!=req.Binding{continue}
        endpoint,err:=r.policy.Approve(stored.Connection.Definition.Connection.BaseURL);if err!=nil{continue}
        free:=stored.Connection.Definition.Connection.Billing=="free"||budget.IsFree(stored.Execution.Model)
        if free&&!endpoint.AllowsFreeBilling()||!free&&stored.Profile.Definition.Profile.Prices==nil{continue}
        p.PolicyAllowed=true
        if anyVerified{p.Contract=req.Contract}
    }
    return airegistry.Resolve(req,choice,view)
}

func managedBindingRole(binding string)string{
    switch binding{
    case "vision","content_rating","regions","compare":return "worker-vision"
    case "rerank":return "api"
    default:return "worker-embedding"
    }
}

func(r *ManagedRuntime) planAt(ctx context.Context,version string,rev int64)(jobs.Plan,error){
    b:=jobs.SemanticBindings{ConfigurationRevision:rev}
    roles:=map[string]bool{}
    for _,binding:=range b.Requires(version){
        role:=managedBindingRole(binding)
        if !roles[role]{
            ok,err:=r.store.ManagedRoleAvailable(ctx,role);if err!=nil{return jobs.Plan{},err};if !ok{return jobs.Plan{},airegistry.ErrRuntimeUnavailable};roles[role]=true
        }
        req:=airegistry.Requirement{Binding:binding}
        if slices.Contains([]string{"embedding","semantic","affective","subject","region_embedding","enriched"},binding){req.Role="document"}
        pick,err:=r.ResolveBinding(ctx,rev,req,airegistry.Selection{})
        if err!=nil{return jobs.Plan{},fmt.Errorf("%s: %w",binding,err)}
        id:=pick.ExecutionID
        switch binding{
        case jobs.BindingVision:b.Vision=id
        case jobs.BindingEmbedding:b.Embedding=id
        case jobs.BindingRegions:b.Detect=id
        case jobs.BindingCompare:b.Compare=id
        case jobs.BindingSemantic:b.Semantic=id
        case jobs.BindingAffective:b.Affective=id
        case jobs.BindingSubject:b.Subject=id
        case jobs.BindingRegionEmbedding:b.RegionEmbedding=id
        case jobs.BindingEnriched:b.Enriched=id
        case jobs.BindingContentRating:b.ContentRating=id
        }
    }
    return jobs.PlanWithBindings(version,b)
}

// ResolvePlan is called only for a new admission; retries use BoundPlan.
// The first owner-scoped batch preparation pins the entire plan document,
// not merely the active pointer. No default or policy change reselects it.
func(r *ManagedRuntime) ResolvePlan(ctx context.Context,version,principal,batch string)(jobs.Plan,error){
    if batch!=""{
        old,ok,err:=r.store.UploadBatchPlan(ctx,principal,batch)
        if err!=nil{return jobs.Plan{},err}
        if ok{
            if old.Version!=version{return jobs.Plan{},airegistry.ErrConflict}
            // Never replace a previously chosen model; workers still
            // enforce current transfer, destination and budget policies.
            return old,nil
        }
    }
    var plan jobs.Plan
    var err error
    if len((jobs.SemanticBindings{}).Requires(version))==0{
        plan,err=jobs.PlanWithBindings(version,jobs.SemanticBindings{})
    }else{
        var rev int64
        rev,err=r.store.ActiveRevision(ctx)
        if err==nil{plan,err=r.planAt(ctx,version,rev)}
    }
    if err!=nil{return jobs.Plan{},err}
    if batch!=""{return r.store.PinUploadBatch(ctx,principal,batch,plan)}
    return plan,nil
}

func ManagedPlanUnavailable(err error)string{
    switch{
    case errors.Is(err,airegistry.ErrRuntimeUnavailable):return "required managed worker role is unavailable"
    case errors.Is(err,airegistry.ErrConflict):return "upload batch is already pinned to another configuration or plan"
    case errors.Is(err,airegistry.ErrNotAllowed):return "configured profile is not allowed by current policy"
    default:return "required compatible managed profile is not configured or available"
    }
}
