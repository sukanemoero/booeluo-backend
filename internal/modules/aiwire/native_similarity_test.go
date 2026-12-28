package aiwire

import (
    "context"
    "errors"
    "fmt"
    "strings"
    "testing"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func similaritySource(id int64) federation.NativeMediaSource {
    return federation.NativeMediaSource{SchemaVersion:1,PostID:id,IngestionID:fmt.Sprintf("11111111-1111-4111-8111-%012d",id),MediaRevision:1,
        SHA256:strings.Repeat("a",64),MD5:strings.Repeat("b",32),FileSize:123,ContentType:"image/png",VerifiedAt:time.Date(2026,12,28,0,0,0,0,time.UTC)}
}
type similarityCoreStub struct {
    graph federation.RuntimeContext
    sources map[int64]federation.NativeMediaSource
    reads,batches int
    revokeProfile,removeOrigin bool
}
func(s *similarityCoreStub)ReadRuntimeContext(context.Context,int64,int64,secrets.Secret)(federation.RuntimeContext,error){
    s.reads++
    if s.revokeProfile&&s.reads>1{return federation.RuntimeContext{},federation.ErrForbidden}
    return s.graph,nil
}
func(s *similarityCoreStub)ReadNativeMediaSource(_ context.Context,id int64,_ secrets.Secret)(federation.NativeMediaSource,error){
    src,ok:=s.sources[id];if !ok{return src,federation.ErrRevisionOrResourceNotFound};return src,nil
}
func(s *similarityCoreStub)ReadNativeMediaSources(_ context.Context,ids []int64,_ secrets.Secret)(map[int64]federation.NativeMediaSource,error){
    s.batches++
    if len(ids)>64||ids[0]!=1{return nil,federation.ErrInvalidSnapshot}
    out:=map[int64]federation.NativeMediaSource{}
    for _,id:=range ids{if v,ok:=s.sources[id];ok&&!(s.removeOrigin&&id==1){out[id]=v}}
    return out,nil
}
type similarityStoreStub struct{
    expected jobs.Profile
    candidates []federation.NativeSimilarityCandidate
    more bool
}
func(s similarityStoreStub)NativeSimilarityCandidates(_ context.Context,owner string,origin federation.NativeMediaSource,req federation.NativeSimilarityRequest,m federation.MaterializedBinding)([]federation.NativeSimilarityCandidate,bool,error){
    if owner!="fixture"||origin.PostID!=1||m.Profile.Fingerprint()!=s.expected.Fingerprint()||req.Role!="semantic"{return nil,false,jobs.ErrConflict}
    return s.candidates,s.more,nil
}
func TestNativeSimilarityFiltersLiveMediaAndRechecksProfile(t *testing.T){
    snap:=directMaterializationFixture()
    graph:=federation.RuntimeContext{SchemaVersion:1,Kind:"profile",ResourceID:snap.CoreResourceID,RevisionID:snap.CoreRevisionID,
        Revisions:snap.Snapshot.Revisions,EffectiveBindings:snap.Snapshot.EffectiveBindings}
    expected,err:=CompileCoreBinding(snap,"semantic")
    if err!=nil{t.Fatal(err)}
    m,err:=CompileCoreRuntimeBinding(graph,"semantic")
    if err!=nil||m.Profile.Fingerprint()!=expected.Profile.Fingerprint(){t.Fatalf("runtime identity differs: %v",err)}
    core:=&similarityCoreStub{graph:graph,sources:map[int64]federation.NativeMediaSource{1:similaritySource(1),3:similaritySource(3),4:similaritySource(4)}}
    changed:=core.sources[3];changed.SHA256=strings.Repeat("c",64);core.sources[3]=changed
    candidates:=[]federation.NativeSimilarityCandidate{{Source:similaritySource(2),Distance:0.1},{Source:similaritySource(3),Distance:0.2},{Source:similaritySource(4),Distance:0.3}}
    service:=NewNativeSimilarity(core,similarityStoreStub{expected:expected.Profile,candidates:candidates,more:true})
    req:=federation.NativeSimilarityRequest{ResourceID:3,RevisionID:30,Role:"semantic",TopK:2}
    result,err:=service.Search(context.Background(),"fixture",1,req,secrets.New("synthetic"))
    if err!=nil||result.Complete||len(result.Hits)!=1||result.Hits[0].PostID!=4||core.reads!=2||core.batches!=1{
        t.Fatalf("unexpected result: %+v %v",result,err)
    }
    req.TopK=1
    result,err=service.Search(context.Background(),"fixture",1,req,secrets.New("synthetic"))
    if err!=nil||!result.Complete||len(result.Hits)!=1{t.Fatalf("verified top-k: %+v %v",result,err)}
    core.removeOrigin=true
    if _,err=service.Search(context.Background(),"fixture",1,req,secrets.New("synthetic"));!errors.Is(err,jobs.ErrInputInvalidated){t.Fatalf("removed origin: %v",err)}
    core.removeOrigin=false;core.revokeProfile=true;core.reads=0
    if result,err=service.Search(context.Background(),"fixture",1,req,secrets.New("synthetic"));!errors.Is(err,federation.ErrForbidden)||len(result.Hits)!=0{t.Fatalf("revoked profile: %+v %v",result,err)}
}
