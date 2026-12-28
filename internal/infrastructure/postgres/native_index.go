package postgres

import (
    "context"

    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// A full-image document must use the actual derivative recipe represented by
// its immutable profile, not a region, synthetic crop or stale artifact.
// Shared by the native index and native similarity SQL.
const nativeWholeVectorPredicate = `ev.input_scope='full' AND ev.semantic_snapshot_id IS NULL
    AND ev.text_kind IS NULL AND ev.text_digest IS NULL AND ev.subject_ref IS NULL
    AND ar.id IS NOT NULL AND ar.lifecycle='active' AND NOT ar.synthetic AND ar.region_key=''
    AND ((pp.preprocessing_fingerprint='remote-whole-1536' AND ar.preprocess_profile_id='whole-jpeg-1536.v1')
      OR (pp.preprocessing_fingerprint='whole-conditional-1536.v2' AND ar.preprocess_profile_id='whole-conditional-1536.v2'))`

// CheckNativeIndex handles the local index step after a fenced full-image
// vector commit. Native documents are searchable directly by the separate
// owner-verified retrieval API. Never add native media to the old global graph.
func(s *VectorStore)CheckNativeIndex(ctx context.Context,job jobs.Job,vectorID,spaceID string)(bool,error){
    source,generation,err:=nativeSourceForAsset(ctx,s.pool,job.AssetID,job.AssetRevision)
    if err!=nil{return false,err}
    if source==nil{return false,nil}
    target,_:=jobs.ReprocessTarget(job.PlanVersion)
    if generation!=job.AssetGeneration||target!=jobs.P2EmbedImageStep||!jobs.ValidTraceID(vectorID){return false,jobs.ErrInputInvalidated}
    var ok bool
    err=s.pool.QueryRow(ctx,`SELECT EXISTS(
        SELECT 1 FROM embedding_vectors ev
        JOIN assets a ON a.id=ev.asset_id
        JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=ev.asset_revision AND r.sha256=ev.source_sha256
        JOIN artifacts ar ON ar.id=ev.artifact_id AND ar.asset_id=a.id AND ar.asset_revision=r.revision AND ar.source_sha256=r.sha256
        JOIN analysis_source_digests d ON d.asset_id=a.id AND d.asset_revision=r.revision AND d.source_sha256=r.sha256 AND d.source_kind='core_native'
        JOIN provider_profiles pp ON pp.id=ev.profile_id
        JOIN jobs producer ON producer.id=ev.job_id AND producer.asset_id=a.id AND producer.asset_revision=r.revision AND producer.asset_generation=a.generation AND producer.principal=a.owner_principal
        JOIN core_execution_snapshots pc ON pc.job_id=producer.id::text
        JOIN jobs j ON j.id=$1 AND j.asset_id=a.id AND j.asset_revision=r.revision AND j.asset_generation=a.generation AND j.principal=a.owner_principal
        JOIN core_execution_snapshots jc ON jc.job_id=j.id::text AND jc.core_resource_id=pc.core_resource_id AND jc.core_revision_id=pc.core_revision_id
        JOIN job_steps st ON st.job_id=j.id AND st.name='embed_image' AND st.parent_step_id IS NULL AND st.state='succeeded' AND st.profile_id=ev.profile_id
        WHERE ev.id=$2 AND ev.space_id=$3 AND ev.space_id=ev.profile_id AND ev.lifecycle='active'
          AND a.source_type='core_native' AND a.lifecycle='active' AND r.lifecycle='active' AND a.current_revision=r.revision
          AND a.generation=$4 AND r.sha256=$5 AND pp.params::jsonb->>'core_binding_role'='embedding'
          AND pp.params::jsonb->>'core_root_resource_id'=jc.core_resource_id::text
          AND pp.params::jsonb->>'core_root_revision_id'=jc.core_revision_id::text
          AND `+nativeWholeVectorPredicate+`
          AND NOT EXISTS(SELECT 1 FROM asset_integrity i WHERE i.asset_id=a.id AND (i.quarantined OR i.status<>'active'))
          AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested'))`,
        job.ID,vectorID,spaceID,job.AssetGeneration,mustNativeDigest(source.SHA256)).Scan(&ok)
    if err!=nil{return false,err}
    if !ok{return false,jobs.ErrInputInvalidated}
    return true,nil
}
