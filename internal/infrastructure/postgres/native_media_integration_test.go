package postgres

import (
    "errors"
    "strings"
    "testing"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationNativeMediaLinkNeverAdmitsWork(t *testing.T){
    f:=newFixture(t)
    ctx:=testCtx(t)
    links:=NewNativeMediaLinkStore(f.pool)
    owner,_:=federation.SubjectKey("https://security.invalid/realms/booeluo","alice")
    other,_:=federation.SubjectKey("https://security.invalid/realms/booeluo","bob")
    src:=federation.NativeMediaSource{SchemaVersion:1,PostID:42,IngestionID:"11111111-1111-4111-8111-111111111111",MediaRevision:1,
        SHA256:strings.Repeat("a",64),MD5:strings.Repeat("b",32),FileSize:123,ContentType:"image/png",VerifiedAt:time.Date(2026,12,28,0,0,0,0,time.UTC)}
    if _,_,err:=links.ResolveNativeMedia(ctx,owner,src,false);!errors.Is(err,federation.ErrNativeMediaUnlinked){t.Fatalf("read before link: %v",err)}
    link,created,err:=links.ResolveNativeMedia(ctx,owner,src,true)
    if err!=nil||!created||!jobs.ValidTraceID(link.AssetID)||link.AnalysisReady||!link.Source.Same(src){t.Fatalf("link: %+v %v %v",link,created,err)}
    replay,created,err:=links.ResolveNativeMedia(ctx,owner,src,true)
    if err!=nil||created||replay.AssetID!=link.AssetID{t.Fatalf("replay: %+v %v %v",replay,created,err)}
    read,created,err:=links.ResolveNativeMedia(ctx,owner,src,false)
    if err!=nil||created||read.AssetID!=link.AssetID{t.Fatalf("read: %+v %v",read,err)}
    if _,_,err:=links.ResolveNativeMedia(ctx,other,src,true);!errors.Is(err,jobs.ErrNotFound){t.Fatalf("foreign owner: %v",err)}
    changed:=src;changed.SHA256=strings.Repeat("c",64)
    if _,_,err:=links.ResolveNativeMedia(ctx,owner,changed,true);!errors.Is(err,jobs.ErrConflict){t.Fatalf("changed digest: %v",err)}
    changed=src;changed.PostID=43
    if _,_,err:=links.ResolveNativeMedia(ctx,owner,changed,true);!errors.Is(err,jobs.ErrConflict){t.Fatalf("duplicate ingestion: %v",err)}
    asset,err:=f.assets.Get(ctx,link.AssetID)
    if err!=nil||asset.Content.SourceType!=jobs.SourceCoreNative||asset.Content.SourceType.Staged(){t.Fatalf("native asset: %+v %v",asset,err)}
    if _,_,err:=f.assets.Register(ctx,asset.Content);!errors.Is(err,jobs.ErrInvalidArgument){t.Fatalf("generic register bypass: %v",err)}
    nj,err:=jobs.P1StoragePlan().NewJob(jobs.Submission{Principal:owner,Scope:"POST/v1/jobs",IdempotencyKey:"native-fixture",AssetID:link.AssetID,AssetRevision:1})
    if err!=nil{t.Fatal(err)}
    if _,_,err:=f.jobs.Create(ctx,nj);!errors.Is(err,jobs.ErrPlanSourceMismatch)&&!errors.Is(err,jobs.ErrInvalidArgument){t.Fatalf("native job was not refused: %v",err)}
    for _,query:=range []string{
        "SELECT count(*) FROM jobs WHERE asset_id=$1",
        "SELECT count(*) FROM asset_storage WHERE asset_id=$1",
        "SELECT count(*) FROM booru_upload_operations WHERE asset_id=$1",
        "SELECT count(*) FROM asset_transfer_approvals WHERE asset_id=$1",
    }{
        var n int
        if err:=f.pool.QueryRow(ctx,query,link.AssetID).Scan(&n);err!=nil||n!=0{t.Fatalf("unexpected side effect %s: %d %v",query,n,err)}
    }
    var count int
    if err:=f.pool.QueryRow(ctx,"SELECT count(*) FROM assets WHERE source_type='core_native'").Scan(&count);err!=nil||count!=1{t.Fatalf("duplicate or partial asset: %d %v",count,err)}
    if err:=f.assets.InvalidateRevision(ctx,link.AssetID,1);err!=nil{t.Fatal(err)}
    if _,_,err:=links.ResolveNativeMedia(ctx,owner,src,true);!errors.Is(err,jobs.ErrInputInvalidated){t.Fatalf("invalidated link revived: %v",err)}
}
