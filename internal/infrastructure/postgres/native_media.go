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
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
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

// nativeSourceForAsset reads the immutable Core descriptor from the local
// link. Nil means a non-native asset, not a missing native descriptor.
// It does not claim live Core visibility or authorize provider transfer.
func nativeSourceForAsset(ctx context.Context,q interface{QueryRow(context.Context,string,...any)pgx.Row},assetID string,revision int)(*federation.NativeMediaSource,int64,error){
    var kind,active,owner string
    var gen int64
    err:=q.QueryRow(ctx,`SELECT a.source_type,a.lifecycle,a.generation,coalesce(a.owner_principal,'')
        FROM assets a WHERE a.id=$1`,assetID).Scan(&kind,&active,&gen,&owner)
    if err!=nil{return nil,0,wrapNotFound(err,"asset")}
    if kind!=string(jobs.SourceCoreNative){return nil,gen,nil}
    if active!="active"||!nativeOwner.MatchString(owner){return nil,0,jobs.ErrInputInvalidated}
    src:=federation.NativeMediaSource{SchemaVersion:1}
    var digest []byte
    err=q.QueryRow(ctx,`SELECT l.post_id,l.ingestion_id::text,l.media_revision,r.sha256,l.md5,r.size_bytes,l.content_type,l.verified_at
        FROM core_native_media_links l JOIN asset_revisions r ON r.asset_id=l.asset_id AND r.revision=l.asset_revision
        JOIN assets a ON a.id=l.asset_id
        WHERE l.asset_id=$1 AND l.asset_revision=$2 AND r.lifecycle='active' AND a.current_revision=l.asset_revision
          AND NOT EXISTS(SELECT 1 FROM asset_integrity i WHERE i.asset_id=a.id AND (i.quarantined OR i.status<>'active'))
          AND NOT EXISTS(SELECT 1 FROM deletion_intents d WHERE d.asset_id=a.id AND d.state='requested')`,assetID,revision).Scan(
        &src.PostID,&src.IngestionID,&src.MediaRevision,&digest,&src.MD5,&src.FileSize,&src.ContentType,&src.VerifiedAt)
    if errors.Is(err,pgx.ErrNoRows){return nil,0,jobs.ErrInputInvalidated}
    if err!=nil{return nil,0,err}
    src.SHA256=hex.EncodeToString(digest)
    if src.Validate()!=nil{return nil,0,jobs.ErrInputInvalidated}
    return &src,gen,nil
}

// NativeMediaForAsset is used only after owner-scoped admission preflight.
// It rechecks the same generation; the subsequent job transaction verifies
// the descriptor again under the asset/source locks.
func(s *NativeMediaLinkStore)NativeMediaForAsset(ctx context.Context,req jobs.ReprocessRequest)(*federation.NativeMediaSource,error){
    var owner string
    if err:=s.pool.QueryRow(ctx,"SELECT coalesce(owner_principal,'') FROM assets WHERE id=$1",req.AssetID).Scan(&owner);err!=nil{return nil,wrapNotFound(err,"asset")}
    if owner!=req.Principal{return nil,jobs.ErrNotFound}
    src,gen,err:=nativeSourceForAsset(ctx,s.pool,req.AssetID,req.Revision)
    if err!=nil{return nil,err}
    if gen!=req.Generation{return nil,jobs.ErrInputInvalidated}
    return src,nil
}

// NativeMediaForJob is part of the production dispatch gate: determine
// the actual source from the admitted job, never from caller JSON. Test or
// historical snapshots with no job do not imply native access; Core still
// refuses a native binding when the expected native marker is absent.
func(s *CoreSnapshotStore)NativeMediaForJob(ctx context.Context,jobID string)(*federation.NativeMediaSource,error){
    if !jobs.ValidTraceID(jobID){return nil,nil}
    var id,principal,owner string
    var revision int
    var gen int64
    err:=s.pool.QueryRow(ctx,`SELECT j.asset_id::text,j.asset_revision,j.asset_generation,j.principal,coalesce(a.owner_principal,'')
        FROM jobs j JOIN assets a ON a.id=j.asset_id WHERE j.id=$1`,jobID).Scan(&id,&revision,&gen,&principal,&owner)
    if errors.Is(err,pgx.ErrNoRows){return s.imageQuerySource(ctx,jobID)}
    if err!=nil{return nil,err}
    src,current,err:=nativeSourceForAsset(ctx,s.pool,id,revision)
    if err!=nil{return nil,err}
    if src!=nil&&(current!=gen||principal!=owner){return nil,jobs.ErrInputInvalidated}
    return src,nil
}

// Read-only analysis provenance. Never use this union for legacy storage
// mutation, writeback, deletion or candidate retrieval.
const analysisStoredSourcesSQL = `(SELECT s.asset_id,s.asset_revision,s.state,s.stored_sha256 FROM asset_storage s
	JOIN assets a ON a.id=s.asset_id WHERE a.source_type<>'core_native'
	UNION ALL SELECT l.asset_id,l.asset_revision,'stored'::text,r.sha256 FROM core_native_media_links l
	JOIN assets a ON a.id=l.asset_id JOIN asset_revisions r ON r.asset_id=l.asset_id AND r.revision=l.asset_revision
	WHERE a.source_type='core_native' AND a.lifecycle='active' AND r.lifecycle='active' AND a.current_revision=l.asset_revision)`

// NativeSnapshot is used only after the Core owner-scoped source check.
// Do not expose this as generic graph/search or legacy Booru media access.
func(s *NativeMediaLinkStore)NativeSnapshot(ctx context.Context,owner string,link federation.NativeMediaLink)(knowledge.SnapshotView,error){
	src,err:=s.NativeMediaForAsset(ctx,jobs.ReprocessRequest{Principal:owner,AssetID:link.AssetID,Revision:link.AssetRevision,Generation:link.Generation})
	if err!=nil{return knowledge.SnapshotView{},err}
	if src==nil||!src.Same(link.Source){return knowledge.SnapshotView{},jobs.ErrInputInvalidated}
	sum,_:=hex.DecodeString(src.SHA256)
	v,err:=scanSnapshot(s.pool.QueryRow(ctx,snapshotSelect+`
		WHERE ss.asset_id=$1 AND ss.asset_revision=$2 AND ss.source_sha256=$3
		AND EXISTS(SELECT 1 FROM assets a WHERE a.id=ss.asset_id AND a.owner_principal=$4
			AND a.generation=$5 AND a.lifecycle='active')
		ORDER BY ss.snapshot_version DESC LIMIT 1`,link.AssetID,link.AssetRevision,sum,owner,link.Generation))
	return v,mapErr(wrapNotFound(err,"native semantic snapshot"))
}
