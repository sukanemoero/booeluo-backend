package aiwire

import (
    "context"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type nativeSimilarityCore interface {
    ReadRuntimeContext(context.Context,int64,int64,secrets.Secret)(federation.RuntimeContext,error)
    ReadNativeMediaSource(context.Context,int64,secrets.Secret)(federation.NativeMediaSource,error)
    ReadNativeMediaSources(context.Context,[]int64,secrets.Secret)(map[int64]federation.NativeMediaSource,error)
}
type nativeSimilarityStore interface {
    NativeSimilarityCandidates(context.Context,string,federation.NativeMediaSource,federation.NativeSimilarityRequest,federation.MaterializedBinding)([]federation.NativeSimilarityCandidate,bool,error)
}
type NativeSimilarity struct{core nativeSimilarityCore;store nativeSimilarityStore}
func NewNativeSimilarity(core nativeSimilarityCore,store nativeSimilarityStore)*NativeSimilarity{
    return &NativeSimilarity{core:core,store:store}
}

// Search uses existing vectors only. It cannot redeem a grant, resolve
// credentials, reserve budget, dispatch inference or create a candidate set.
// The bounded ranked prefix is filtered by fresh Core checks; when the
// prefix is exhausted without enough authorized hits, completeness is false.
func(s *NativeSimilarity)Search(ctx context.Context,owner string,postID int64,req federation.NativeSimilarityRequest,token secrets.Secret)(federation.NativeSimilarityResult,error){
    var empty federation.NativeSimilarityResult
    if postID<1||owner==""||token.Empty()||req.Validate()!=nil{return empty,jobs.ErrInvalidArgument}
    ctx,cancel:=context.WithTimeout(ctx,15*time.Second);defer cancel()
    graph,err:=s.core.ReadRuntimeContext(ctx,req.ResourceID,req.RevisionID,token)
    if err!=nil{return empty,err}
    if graph.Validate(req.ResourceID,req.RevisionID)!=nil||graph.Kind!="profile"{return empty,federation.ErrInvalidSnapshot}
    m,err:=CompileCoreRuntimeBinding(graph,req.Role)
    if err!=nil||m.Space==nil{return empty,federation.ErrNativeVectorMissing}
    origin,err:=s.core.ReadNativeMediaSource(ctx,postID,token)
    if err!=nil{return empty,err}
    if origin.PostID!=postID||origin.Validate()!=nil{return empty,federation.ErrInvalidSnapshot}
    candidates,more,err:=s.store.NativeSimilarityCandidates(ctx,owner,origin,req,m)
    if err!=nil{return empty,err}
    if len(candidates)>federation.NativeSimilarityScanLimit{return empty,federation.ErrInvalidSnapshot}
    out:=federation.NativeSimilarityResult{OriginPostID:postID,ResourceID:req.ResourceID,RevisionID:req.RevisionID,Role:req.Role,Hits:[]federation.NativeSimilarityHit{}}
    // Batch includes the origin even for an empty result. If Core changes
    // the origin mid-search, none of the calculated distances may escape.
    seen:=map[int64]bool{postID:true}
    for start:=0;start<len(candidates)||start==0;start+=63{
        end:=min(start+63,len(candidates))
        ids:=[]int64{postID}
        for _,c:=range candidates[start:end]{
            if seen[c.Source.PostID]||c.Source.Validate()!=nil{return empty,federation.ErrInvalidSnapshot}
            seen[c.Source.PostID]=true
            ids=append(ids,c.Source.PostID)
        }
        sources,err:=s.core.ReadNativeMediaSources(ctx,ids,token)
        if err!=nil{return empty,err}
        fresh,ok:=sources[postID]
        if !ok||!origin.Same(fresh){return empty,jobs.ErrInputInvalidated}
        for _,c:=range candidates[start:end]{
            if v,ok:=sources[c.Source.PostID];ok&&v.Same(c.Source){
                out.Hits=append(out.Hits,federation.NativeSimilarityHit{PostID:c.Source.PostID,Distance:c.Distance})
                if len(out.Hits)==req.TopK{break}
            }
        }
        if len(out.Hits)==req.TopK{break}
    }
    // Recheck the chosen Profile's live permission after the media checks.
    // No long-lived authorization cache is used.
    fresh,err:=s.core.ReadRuntimeContext(ctx,req.ResourceID,req.RevisionID,token)
    if err!=nil{return empty,err}
    if fresh.Validate(req.ResourceID,req.RevisionID)!=nil||fresh.Kind!="profile"{return empty,federation.ErrInvalidSnapshot}
    check,err:=CompileCoreRuntimeBinding(fresh,req.Role)
    if err!=nil||check.Profile.Fingerprint()!=m.Profile.Fingerprint(){return empty,federation.ErrRevisionChanged}
    out.Complete=len(out.Hits)==req.TopK||!more
    return out,nil
}
