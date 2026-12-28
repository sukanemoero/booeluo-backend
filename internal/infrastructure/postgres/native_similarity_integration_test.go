package postgres

import (
    "crypto/sha256"
    "errors"
    "fmt"
    "strings"
    "testing"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
    "github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// Synthetic database fixtures only. Exercise the exact candidate SQL with
// native digest constraints, receipts, owners and current snapshots; no
// network, grant redemption, provider requests or storage receipts.
func TestIntegrationNativeSimilarityPinnedCurrentOwnerOnly(t *testing.T){
    f:=newFixture(t);ctx:=testCtx(t)
    links:=NewNativeMediaLinkStore(f.pool)
    owner,_:=federation.SubjectKey("https://security.invalid/realms/booeluo","alice")
    other,_:=federation.SubjectKey("https://security.invalid/realms/booeluo","bob")
    req:=federation.NativeSimilarityRequest{ResourceID:3,RevisionID:30,Role:"semantic",TopK:20}
    pr:=jobs.Profile{ID:"core-"+strings.Repeat("a",56),Capability:jobs.CapabilityEmbedding,Provider:"openrouter",Model:"fixture/embedding",ModelRevision:"20",
        Connection:"core-conn-1",Dimension:2,PreprocessingFingerprint:"semantic-document.v1",ContractVersion:"openrouter-embeddings.v1",Params:`{"core_binding_role":"semantic","core_connection_revision_id":10,"core_model_revision_id":20,"core_root_resource_id":3,"core_root_revision_id":30}`}
    sp:=vectors.Space{ID:pr.ID,Dimension:2,Metric:vectors.Cosine,Normalization:vectors.NormNone,Description:"Core immutable semantic representation"}
    member:=vectors.Member{SpaceID:sp.ID,ProfileID:pr.ID,Role:vectors.RoleBoth,Scopes:[]vectors.InputScope{vectors.ScopeText}}
    m:=federation.MaterializedBinding{Role:"semantic",Profile:pr,Space:&sp,Member:&member}
    if _,err:=NewProfileStore(f.pool).Register(ctx,pr);err!=nil{t.Fatal(err)}
    vs:=NewVectorStore(f.pool)
    if _,err:=vs.CreateSpace(ctx,sp);err!=nil{t.Fatal(err)}
    if _,err:=vs.AddMember(ctx,member);err!=nil{t.Fatal(err)}
    version,_:=jobs.ReprocessVersion(jobs.P2EmbedSemanticStep)
    plan,err:=jobs.PlanWithBindings(version,jobs.SemanticBindings{Semantic:pr.ID});if err!=nil{t.Fatal(err)}
    doc,err:=plan.Document();if err!=nil{t.Fatal(err)}
    seed:=func(post int64,principal,vector string,receiptRev int64,stale bool)federation.NativeMediaSource{
        t.Helper()
        src:=federation.NativeMediaSource{SchemaVersion:1,PostID:post,IngestionID:fmt.Sprintf("11111111-1111-4111-8111-%012d",post),MediaRevision:1,
            SHA256:strings.Repeat("a",64),MD5:strings.Repeat("b",32),FileSize:123,ContentType:"image/png",VerifiedAt:time.Date(2026,12,28,0,0,0,0,time.UTC)}
        link,_,err:=links.ResolveNativeMedia(ctx,principal,src,true);if err!=nil{t.Fatal(err)}
        digest:=mustNativeDigest(src.SHA256)
        hash:=sha256.Sum256([]byte(fmt.Sprintf("fixture-%d",post)))
        var jid,sid string
        err=f.pool.QueryRow(ctx,`INSERT INTO jobs(principal,scope,idempotency_key,request_hash,asset_id,asset_revision,asset_generation,plan_version,plan,trace_id,state)
            VALUES($1,'native-test',$2,$3,$4,1,$5,$6,$7::jsonb,gen_random_uuid(),'succeeded') RETURNING id::text`,
            principal,fmt.Sprint(post),hash[:],link.AssetID,link.Generation,version,string(doc)).Scan(&jid)
        if err!=nil{t.Fatal(err)}
        if receiptRev>0{
            if _,err=f.pool.Exec(ctx,`INSERT INTO core_execution_snapshots(job_id,core_resource_id,core_revision_id,snapshot_id,subject_issuer,subject_id,grant_jti,workload_identity,snapshot_json)
              VALUES($1,3,$2,$3,'https://security.invalid/realms/booeluo','fixture',$1,'fixture','{}')`,jid,receiptRev,"sha256:"+strings.Repeat("a",64));err!=nil{t.Fatal(err)}
        }
        err=f.pool.QueryRow(ctx,`INSERT INTO semantic_snapshots(asset_id,asset_revision,source_sha256,snapshot_version,policy_version,input_digest,content)
            VALUES($1,1,$2,1,'fixture.v1',$3,'{}') RETURNING id::text`,link.AssetID,digest,hash[:]).Scan(&sid)
        if err!=nil{t.Fatal(err)}
        if _,err=f.pool.Exec(ctx,`INSERT INTO embedding_vectors(space_id,profile_id,dimension,input_scope,input_key,asset_id,asset_revision,source_sha256,semantic_snapshot_id,text_digest,text_kind,embedding,job_id)
            VALUES($1,$1,2,'text',$2,$3,1,$4,$5,$2,'snapshot',$6::text::public.vector,$7)`,pr.ID,hash[:],link.AssetID,digest,sid,vector,jid);err!=nil{t.Fatal(err)}
        if stale{
            if _,err=f.pool.Exec(ctx,`INSERT INTO semantic_snapshots(asset_id,asset_revision,source_sha256,snapshot_version,policy_version,input_digest,content,previous_snapshot_id)
                VALUES($1,1,$2,2,'fixture.v1',$3,'{}',$4)`,link.AssetID,digest,hash[:],sid);err!=nil{t.Fatal(err)}
        }
        return src
    }
    origin:=seed(1,owner,"[1,0]",30,false)
    seed(2,owner,"[0.8,0.2]",30,false)
    seed(3,owner,"[0,1]",30,false)
    seed(4,other,"[1,0]",30,false)
    seed(5,owner,"[1,0]",30,true)
    seed(6,owner,"[1,0]",31,false)
    seed(7,owner,"[1,0]",0,false)
    hits,more,err:=links.NativeSimilarityCandidates(ctx,owner,origin,req,m)
    if err!=nil||more||len(hits)!=2||hits[0].Source.PostID!=2||hits[1].Source.PostID!=3||hits[0].Distance>=hits[1].Distance{
        t.Fatalf("native candidates: %+v %v %v",hits,more,err)
    }
    if _,_,err=links.NativeSimilarityCandidates(ctx,other,origin,req,m);!errors.Is(err,jobs.ErrNotFound){t.Fatalf("foreign origin: %v",err)}
    // Legacy search must not accidentally surface these native results.
    if got,err:=vs.NearestVisible(ctx,vectors.Query{SpaceID:sp.ID,ProfileID:pr.ID,Vector:[]float32{1,0},TopK:20},knowledge.Viewer{Principal:owner},20);err!=nil||len(got)!=0{t.Fatalf("legacy search leaked native results: %+v %v",got,err)}
    if _,err=f.pool.Exec(ctx,"UPDATE embedding_vectors SET lifecycle='invalidated' WHERE asset_id=(SELECT asset_id FROM core_native_media_links WHERE post_id=1)");err!=nil{t.Fatal(err)}
    if _,_,err=links.NativeSimilarityCandidates(ctx,owner,origin,req,m);!errors.Is(err,federation.ErrNativeVectorMissing){t.Fatalf("missing origin: %v",err)}
}
