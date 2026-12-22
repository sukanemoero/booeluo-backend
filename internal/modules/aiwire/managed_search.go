package aiwire

import (
    "context"
    "slices"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
    "github.com/sukanemoero/booeluo-backend/internal/core/transfer"
    "github.com/sukanemoero/booeluo-backend/internal/core/vectors"
    "github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// ManagedSearch reuses the guarded query and rerank adapter ports. It
// never resolves a draft or replaces an explicitly named historical space
// with a different model. Legacy exact profiles remain optional.
type ManagedSearch struct {
    Runtime *ManagedRuntime
    LegacyEmbed *QueryEmbedder
    LegacyRerank *TextReranker
    Transfers transfer.Checker
}

func(q *ManagedSearch) queryProfile(ctx context.Context,id string)(string,vectors.Space,error){
    binding,err:=q.Runtime.store.PublishedManagedBinding(ctx,id)
    if err!=nil{return "",vectors.Space{},err}
    space,err:=q.Runtime.SpaceForExecution(ctx,id);if err!=nil{return "",vectors.Space{},err}
    m,err:=q.Runtime.vectors.Member(ctx,space.ID,id);if err!=nil{return "",vectors.Space{},err}
    if (m.Role!=vectors.RoleBoth&&m.Role!=vectors.RoleQuery)||!slices.Contains(m.Scopes,vectors.ScopeText){return "",vectors.Space{},airegistry.ErrIncompatible}
    return binding,space,nil
}
func(q *ManagedSearch) ServesQueryProfile(id string)bool{
    if !IsManagedExecutionID(id){return q.LegacyEmbed!=nil&&q.LegacyEmbed.ServesQueryProfile(id)}
    ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second);defer cancel()
    _,_,err:=q.queryProfile(ctx,id);return err==nil
}
func(q *ManagedSearch) ResolveQuerySpace(ctx context.Context,space,profile string)(knowledge.SpaceRef,error){
    if profile==""{
        if space!=""{
            var err error
            profile,err=q.Runtime.store.PublishedQueryMember(ctx,space)
            if err!=nil{return knowledge.SpaceRef{},knowledge.ErrCapabilityUnavailable}
        }else{
            rev,err:=q.Runtime.store.ActiveRevision(ctx);if err!=nil{return knowledge.SpaceRef{},err}
            pick,err:=q.Runtime.ResolveBinding(ctx,rev,airegistry.Requirement{Binding:"embedding",Role:"query",Scope:"text"},airegistry.Selection{})
            if err!=nil{return knowledge.SpaceRef{},knowledge.ErrCapabilityUnavailable}
            profile=pick.ExecutionID
        }
    }
    if !IsManagedExecutionID(profile){
        if space!=""&&q.LegacyEmbed!=nil&&q.LegacyEmbed.ServesQueryProfile(profile){return knowledge.SpaceRef{SpaceID:space,QueryProfileID:profile},nil}
        return knowledge.SpaceRef{},knowledge.ErrCapabilityUnavailable
    }
    _,sp,err:=q.queryProfile(ctx,profile)
    if err!=nil{return knowledge.SpaceRef{},knowledge.ErrCapabilityUnavailable}
    if space!=""&&sp.ID!=space{return knowledge.SpaceRef{},knowledge.ErrIncompatibleSpace}
    return knowledge.SpaceRef{SpaceID:sp.ID,QueryProfileID:profile},nil
}
func(q *ManagedSearch) EmbedQuery(ctx context.Context,id,text string)([]float32,error){
    if err:=knowledge.ValidateQueryText(text);err!=nil{return nil,err}
    if !IsManagedExecutionID(id){
        if q.LegacyEmbed==nil{return nil,knowledge.ErrCapabilityUnavailable}
        return q.LegacyEmbed.EmbedQuery(ctx,id,text)
    }
    binding,_,err:=q.queryProfile(ctx,id);if err!=nil{return nil,err}
    lease,err:=q.Runtime.Acquire(ctx,id,binding);if err!=nil{return nil,err};defer lease.Release()
    // The authenticated retrieval operation explicitly requests text
    // embedding. No asset, derivative or caption is sent by this port.
    call,revoke,err:=lease.Authorize(ctx,func(ctx context.Context)error{return ctx.Err()})
    if err!=nil{return nil,err};defer revoke()
    return (&QueryEmbedder{B:lease.Runtime.Embedding,Representations:lease.Runtime.Representations}).EmbedQuery(call,id,text)
}
func(q *ManagedSearch) AdaptiveTargets()[]knowledge.AdaptiveTarget{
    ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second);defer cancel()
    return q.AdaptiveTargetsContext(ctx)
}
func(q *ManagedSearch) AdaptiveTargetsContext(ctx context.Context)[]knowledge.AdaptiveTarget{
    rev,err:=q.Runtime.store.ActiveRevision(ctx);if err!=nil||rev==0{return nil}
    out:=[]knowledge.AdaptiveTarget{}
    for _,b:=range []struct{binding,role string;scope vectors.InputScope}{
        {"embedding","visual",vectors.ScopeFull},{"semantic","semantic",vectors.ScopeText},
        {"affective","affective",vectors.ScopeText},{"subject","subject",vectors.ScopeText},
        {"region_embedding","region",vectors.ScopeRegion},{"enriched","enriched",vectors.ScopeEnriched},
    }{
        pick,err:=q.Runtime.ResolveBinding(ctx,rev,airegistry.Requirement{Binding:b.binding,Role:"query",Scope:"text"},airegistry.Selection{})
        if err!=nil{continue}
        _,sp,err:=q.queryProfile(ctx,pick.ExecutionID);if err!=nil{continue}
        member,err:=q.Runtime.vectors.Member(ctx,sp.ID,pick.ExecutionID)
        if err!=nil||!slices.Contains(member.Scopes,b.scope){continue}
        out=append(out,knowledge.AdaptiveTarget{Role:b.role,TextTarget:knowledge.TextTarget{Space:knowledge.SpaceRef{SpaceID:sp.ID,QueryProfileID:pick.ExecutionID},Scopes:[]vectors.InputScope{b.scope}}})
    }
    return out
}
func(q *ManagedSearch) DefaultRerankProfile(ctx context.Context)(string,error){
    rev,err:=q.Runtime.store.ActiveRevision(ctx);if err!=nil{return "",err}
    pick,err:=q.Runtime.ResolveBinding(ctx,rev,airegistry.Requirement{Binding:"rerank"},airegistry.Selection{})
    if err!=nil{return "",knowledge.ErrCapabilityUnavailable}
    return pick.ExecutionID,nil
}
func(q *ManagedSearch) Capabilities(ctx context.Context,id string)(rerank.Capabilities,error){
    if !IsManagedExecutionID(id){
        if q.LegacyRerank!=nil{return q.LegacyRerank.Capabilities(ctx,id)}
        return rerank.Capabilities{},&rerank.Error{Code:"profile_unsupported",Class:jobs.ClassBlockedAuthPaymentConfig}
    }
    binding,err:=q.Runtime.store.PublishedManagedBinding(ctx,id)
    if err!=nil||binding!="rerank"{return rerank.Capabilities{},&rerank.Error{Code:"profile_unsupported",Class:jobs.ClassBlockedAuthPaymentConfig}}
    return rerank.Capabilities{TextToText:true,MaxDocuments:20},nil
}
func(q *ManagedSearch) Rerank(ctx context.Context,req rerank.Request)(rerank.Response,error){
    if !IsManagedExecutionID(req.ProfileID){
        if q.LegacyRerank==nil{return rerank.Response{},knowledge.ErrCapabilityUnavailable}
        return q.LegacyRerank.Rerank(ctx,req)
    }
    if _,err:=q.Capabilities(ctx,req.ProfileID);err!=nil{return rerank.Response{},err}
    if len(req.TransferAssets)==0{return rerank.Response{},&rerank.Error{Code:"transfer_not_approved",Class:jobs.ClassBlockedAuthPaymentConfig}}
    check:=func(ctx context.Context)error{return transfer.Require(ctx,q.Transfers,req.TransferAssets...)}
    if err:=check(ctx);err!=nil{return rerank.Response{},&rerank.Error{Code:"transfer_not_approved",Class:jobs.ClassBlockedAuthPaymentConfig}}
    lease,err:=q.Runtime.Acquire(ctx,req.ProfileID,"rerank");if err!=nil{return rerank.Response{},err};defer lease.Release()
    call,revoke,err:=lease.Authorize(ctx,check);if err!=nil{return rerank.Response{},err};defer revoke()
    return (&TextReranker{B:lease.Runtime.Rerank}).Rerank(call,req)
}
