package postgres

import (
    "context"
    "encoding/hex"
    "errors"
    "fmt"
    "regexp"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

var nativeOwner = regexp.MustCompile(`^oidc:[0-9a-f]{64}$`)

type NativeMediaLinkStore struct{ pool *pgxpool.Pool }
func NewNativeMediaLinkStore(pool *pgxpool.Pool)*NativeMediaLinkStore{return &NativeMediaLinkStore{pool:pool}}

// ResolveNativeMedia resolves exactly one immutable native post identity in
// this configured Core library. Only the trusted API adapter calls it, after
// revalidating live ownership and the Core descriptor. It is never an
// admission API. For read-only resolution no transaction writes are made.
func(s *NativeMediaLinkStore)ResolveNativeMedia(ctx context.Context,owner string,source federation.NativeMediaSource,create bool)(federation.NativeMediaLink,bool,error){
    if !nativeOwner.MatchString(owner)||source.Validate()!=nil{return federation.NativeMediaLink{},false,jobs.ErrInvalidArgument}
    var out federation.NativeMediaLink
    var created bool
    err:=WithTx(ctx,s.pool,func(tx pgx.Tx)error{
        if create{
            if _,err:=tx.Exec(ctx,`SELECT pg_advisory_xact_lock(hashtextextended('core-native-post:' || ($1::bigint)::text,0))`,source.PostID);err!=nil{return err}
        }
        link,err:=readNativeMediaLink(ctx,tx,owner,source)
        if err==nil{out=link;return nil}
        if !errors.Is(err,pgx.ErrNoRows){return err}
        if !create{return federation.ErrNativeMediaUnlinked}
        var id string
        ref:=fmt.Sprintf("core-native/posts/%d",source.PostID)
        if err:=tx.QueryRow(ctx,`INSERT INTO assets(source_type,source_key,owner_principal)
            VALUES('core_native',$1,$2) RETURNING id::text`,ref,owner).Scan(&id);err!=nil{return err}
        sha,_:=hex.DecodeString(source.SHA256)
        if _,err:=tx.Exec(ctx,`INSERT INTO asset_revisions(asset_id,revision,sha256,size_bytes,storage_ref)
            VALUES($1,1,$2,$3,$4)`,id,sha,source.FileSize,ref);err!=nil{return err}
        if _,err:=tx.Exec(ctx,`INSERT INTO core_native_media_links(post_id,ingestion_id,asset_id,asset_revision,media_revision,md5,content_type,verified_at)
            VALUES($1,$2,$3,1,$4,$5,$6,$7)`,source.PostID,source.IngestionID,id,source.MediaRevision,source.MD5,source.ContentType,source.VerifiedAt);err!=nil{return err}
        out,err=readNativeMediaLink(ctx,tx,owner,source)
        created=err==nil
        return err
    })
    if err!=nil{return federation.NativeMediaLink{},false,mapErr(err)}
    return out,created,nil
}

func readNativeMediaLink(ctx context.Context,tx pgx.Tx,owner string,source federation.NativeMediaSource)(federation.NativeMediaLink,error){
    var out federation.NativeMediaLink
    var principal,sourceType,assetLifecycle,revisionLifecycle string
    var currentRevision int
    var digest []byte
    out.Source.SchemaVersion=1
    err:=tx.QueryRow(ctx,`SELECT l.asset_id::text,l.asset_revision,a.generation,l.post_id,l.ingestion_id::text,l.media_revision,r.sha256,
           l.md5,r.size_bytes,l.content_type,l.verified_at,a.owner_principal,a.source_type,a.lifecycle,r.lifecycle,a.current_revision
        FROM core_native_media_links l
        JOIN assets a ON a.id=l.asset_id
        JOIN asset_revisions r ON r.asset_id=l.asset_id AND r.revision=l.asset_revision
        WHERE l.post_id=$1 FOR SHARE OF a,r,l`,source.PostID).Scan(
            &out.AssetID,&out.AssetRevision,&out.Generation,&out.Source.PostID,&out.Source.IngestionID,&out.Source.MediaRevision,&digest,
            &out.Source.MD5,&out.Source.FileSize,&out.Source.ContentType,&out.Source.VerifiedAt,&principal,&sourceType,&assetLifecycle,&revisionLifecycle,&currentRevision)
    if err!=nil{return federation.NativeMediaLink{},err}
    if principal!=owner{return federation.NativeMediaLink{},jobs.ErrNotFound}
    if sourceType!=string(jobs.SourceCoreNative)||assetLifecycle!="active"||revisionLifecycle!="active"||currentRevision!=out.AssetRevision{
        return federation.NativeMediaLink{},jobs.ErrInputInvalidated
    }
    out.Source.SHA256=hex.EncodeToString(digest)
    if !out.Source.Same(source){return federation.NativeMediaLink{},jobs.ErrConflict}
    out.State="linked"
    out.AnalysisReady=false
    out.Reason="native_worker_read_pending"
    return out,nil
}
