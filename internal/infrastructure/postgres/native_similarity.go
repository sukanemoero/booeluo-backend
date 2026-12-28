package postgres

import (
    "context"
    "encoding/hex"
    "errors"
    "math"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// NativeSimilarityCandidates is deliberately separate from legacy retrieval,
// graph and Atlas. Local owner, current digest, source provenance and
// snapshot checks are necessary but not sufficient. Every candidate MUST
// pass a fresh Core owner/source check before it is returned to a human.
func(s *NativeMediaLinkStore)NativeSimilarityCandidates(ctx context.Context,owner string,origin federation.NativeMediaSource,req federation.NativeSimilarityRequest,m federation.MaterializedBinding)([]federation.NativeSimilarityCandidate,bool,error){
    scopes:=[]vectors.InputScope{vectors.ScopeText}
    if req.Role==jobs.BindingEmbedding{scopes=[]vectors.InputScope{vectors.ScopeFull,vectors.ScopeText}}
    if !nativeOwner.MatchString(owner)||origin.Validate()!=nil||req.Validate()!=nil||m.Role!=req.Role||
        m.Space==nil||m.Member==nil||m.Space.ID!=m.Profile.ID||m.Profile.Capability!=jobs.CapabilityEmbedding||
        m.Space.Metric!=vectors.Cosine||m.Member.Role!=vectors.RoleBoth||!sameScopes(m.Member.Scopes,scopes) {
        return nil,false,jobs.ErrInvalidArgument
    }
    link,_,err:=s.ResolveNativeMedia(ctx,owner,origin,false)
    if errors.Is(err,federation.ErrNativeMediaUnlinked){return nil,false,federation.ErrNativeVectorMissing}
    if err!=nil{return nil,false,err}
    profile,err:=NewProfileStore(s.pool).Get(ctx,m.Profile.ID)
    if errors.Is(err,jobs.ErrNotFound){return nil,false,federation.ErrNativeVectorMissing}
    if err!=nil{return nil,false,err}
    if profile.Fingerprint()!=m.Profile.Fingerprint(){return nil,false,jobs.ErrConflict}
    vs:=NewVectorStore(s.pool)
    sp,fp,err:=vs.Space(ctx,m.Space.ID)
    if err!=nil{return nil,false,err}
    if fp!=m.Space.Fingerprint()||fp!=sp.Fingerprint(){return nil,false,jobs.ErrConflict}
    member,err:=vs.Member(ctx,sp.ID,profile.ID)
    if err!=nil{return nil,false,err}
    if member.Role!=m.Member.Role||!sameScopes(member.Scopes,m.Member.Scopes){return nil,false,jobs.ErrConflict}

    // One current document per asset; an old semantic snapshot, invalidated
    // vector, unpinned import, foreign owner or stale generation cannot rank.
    // Include the origin as a sentinel in this single statement so that an
    // empty candidate set is distinguishable from a missing origin vector.
    rows,err:=s.pool.Query(ctx,`
      WITH eligible AS (
        SELECT DISTINCT ON (a.id) a.id AS asset_id,l.post_id,l.ingestion_id,l.media_revision,
          r.sha256,l.md5,r.size_bytes,l.content_type,l.verified_at,ev.embedding
        FROM embedding_vectors ev
        JOIN assets a ON a.id=ev.asset_id
        JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=ev.asset_revision
        JOIN core_native_media_links l ON l.asset_id=a.id AND l.asset_revision=r.revision
        JOIN analysis_source_digests d ON d.asset_id=a.id AND d.asset_revision=r.revision AND d.source_sha256=r.sha256
        LEFT JOIN semantic_snapshots ss ON ss.id=ev.semantic_snapshot_id AND ss.asset_id=a.id AND ss.asset_revision=r.revision AND ss.source_sha256=r.sha256
        LEFT JOIN artifacts ar ON ar.id=ev.artifact_id AND ar.asset_id=a.id AND ar.asset_revision=r.revision AND ar.source_sha256=r.sha256
        JOIN jobs j ON j.id=ev.job_id AND j.asset_id=a.id AND j.asset_revision=r.revision AND j.asset_generation=a.generation AND j.principal=a.owner_principal
        JOIN core_execution_snapshots cs ON cs.job_id=j.id::text AND cs.core_resource_id=$4 AND cs.core_revision_id=$5
        JOIN provider_profiles pp ON pp.id=ev.profile_id
        WHERE ev.space_id=$1 AND ev.profile_id=$1 AND ev.lifecycle='active'
          AND ev.subject_ref IS NULL
          AND (($9::text='embedding' AND `+nativeWholeVectorPredicate+`)
            OR ($9::text IN ('semantic','affective') AND ev.input_scope='text'
              AND ev.text_kind='snapshot' AND ev.artifact_id IS NULL AND ss.id IS NOT NULL
              AND ss.id=(SELECT sn.id FROM semantic_snapshots sn WHERE sn.asset_id=a.id AND sn.asset_revision=r.revision ORDER BY sn.snapshot_version DESC LIMIT 1)))
          AND a.owner_principal=$2 AND a.source_type='core_native' AND a.lifecycle='active'
          AND r.lifecycle='active' AND a.current_revision=r.revision AND ev.source_sha256=r.sha256 AND d.source_kind='core_native'
          AND NOT EXISTS(SELECT 1 FROM asset_integrity i WHERE i.asset_id=a.id AND (i.quarantined OR i.status<>'active'))
          AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested')
        ORDER BY a.id,ev.created_at DESC,ev.id DESC
      ), origin AS (SELECT * FROM eligible WHERE asset_id=$3 AND post_id=$6 AND sha256=$7)
      SELECT e.asset_id=origin.asset_id AS self,e.post_id,e.ingestion_id::text,e.media_revision,e.sha256,
        e.md5,e.size_bytes,e.content_type,e.verified_at,
        CASE WHEN e.asset_id=origin.asset_id THEN 0::float8 ELSE (e.embedding <=> origin.embedding)::float8 END AS distance
      FROM eligible e CROSS JOIN origin
      ORDER BY self DESC,distance,e.post_id LIMIT $8`,
      profile.ID,owner,link.AssetID,req.ResourceID,req.RevisionID,origin.PostID,mustNativeDigest(origin.SHA256),federation.NativeSimilarityScanLimit+2,req.Role)
    if err!=nil{return nil,false,err}
    defer rows.Close()
    found:=false
    out:=make([]federation.NativeSimilarityCandidate,0,federation.NativeSimilarityScanLimit+1)
    for rows.Next(){
        var self bool
        var digest []byte
        c:=federation.NativeSimilarityCandidate{Source:federation.NativeMediaSource{SchemaVersion:1}}
        x:=&c.Source
        if err:=rows.Scan(&self,&x.PostID,&x.IngestionID,&x.MediaRevision,&digest,&x.MD5,&x.FileSize,&x.ContentType,&x.VerifiedAt,&c.Distance);err!=nil{return nil,false,err}
        x.SHA256=hex.EncodeToString(digest)
        if x.Validate()!=nil{return nil,false,jobs.ErrConflict}
        if self{
            if found||!x.Same(origin){return nil,false,jobs.ErrInputInvalidated}
            found=true
            continue
        }
        if math.IsNaN(c.Distance)||math.IsInf(c.Distance,0){return nil,false,jobs.ErrInvalidVector}
        out=append(out,c)
    }
    if err:=rows.Err();err!=nil{return nil,false,err}
    if !found{return nil,false,federation.ErrNativeVectorMissing}
    more:=len(out)>federation.NativeSimilarityScanLimit
    if more{out=out[:federation.NativeSimilarityScanLimit]}
    return out,more,nil
}
func mustNativeDigest(s string)[]byte{v,_:=hex.DecodeString(s);return v}

