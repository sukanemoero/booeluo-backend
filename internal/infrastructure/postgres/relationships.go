package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

type fingerprintRef struct {
	ID string
	Revision int
	Generation int64
	Media string
	Fingerprint relationships.Fingerprint
}

// Same owner's candidate search is serialized, short and entirely local;
// no network calls while transaction locks are held. Existing imagebox and
// CompleteStepWith supply decoding limits, lease and generation fencing.
func commitImageRelationships(ctx context.Context,tx pgx.Tx,job jobs.Job,st jobs.Step,m coreattr.Measurement,fp relationships.Fingerprint)error{
	if err:=fp.Validate();err!=nil{return err}
	if fp.Width!=m.OrientedWidth||fp.Height!=m.OrientedHeight{return jobs.ErrInvalidArgument}
	var owner,media string
	src,_,err:=nativeSourceForAsset(ctx,tx,job.AssetID,job.AssetRevision)
	if err!=nil{return err}
	if src!=nil{
		if err:=tx.QueryRow(ctx,"SELECT owner_principal FROM assets WHERE id=$1",job.AssetID).Scan(&owner);err!=nil{return err}
		media=src.ContentType
	}else{
		if err:=tx.QueryRow(ctx,`SELECT a.owner_principal,s.media_type FROM assets a JOIN asset_storage s ON s.asset_id=a.id AND s.asset_revision=$2 WHERE a.id=$1`,job.AssetID,job.AssetRevision).Scan(&owner,&media);err!=nil{return err}
	}
	if _,err:=tx.Exec(ctx,`SELECT pg_advisory_xact_lock(hashtextextended('image-relations:' || $1,0))`,owner);err!=nil{return err}
	data,err:=json.Marshal(fp);if err!=nil{return err}
	if _,err:=tx.Exec(ctx,`INSERT INTO image_fingerprints(asset_id,revision,generation,source_sha256,algorithm,pixel_sha256,bands,payload,job_id,step_id)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING`,job.AssetID,job.AssetRevision,job.AssetGeneration,m.Source.StoredSHA256[:],fp.Algorithm,fp.PixelSHA256,fp.Bands(),data,job.ID,st.ID);err!=nil{return err}
	var saved []byte
	if err:=tx.QueryRow(ctx,`SELECT payload FROM image_fingerprints WHERE asset_id=$1 AND revision=$2 AND generation=$3 AND algorithm=$4`,job.AssetID,job.AssetRevision,job.AssetGeneration,fp.Algorithm).Scan(&saved);err!=nil{return err}
	if err:=json.Unmarshal(saved,&fp);err!=nil{return err};if err:=fp.Validate();err!=nil{return err}
	// Native candidate matching awaits live visibility in retrieval.
	if src!=nil{return nil}
	rows,err:=tx.Query(ctx,`SELECT f.asset_id::text,f.revision,f.generation,s.media_type,f.payload
		FROM image_fingerprints f JOIN assets a ON a.id=f.asset_id AND a.current_revision=f.revision AND a.generation=f.generation
		JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
		JOIN asset_storage s ON s.asset_id=a.id AND s.asset_revision=r.revision AND s.stored_sha256=f.source_sha256
		WHERE f.asset_id<>$1 AND a.owner_principal=$2 AND f.algorithm=$3 AND (f.pixel_sha256=$4 OR f.bands&&$5::text[])
		AND a.lifecycle='active' AND r.lifecycle='active' AND s.state='stored'
		AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=a.id AND (ai.quarantined OR ai.status<>'active'))
		AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested')
		ORDER BY (f.pixel_sha256=$4) DESC,f.created_at DESC,f.asset_id LIMIT 128 FOR SHARE OF a,r,s`,
		job.AssetID,owner,fp.Algorithm,fp.PixelSHA256,fp.Bands())
	if err!=nil{return err}
	var candidates []fingerprintRef
	for rows.Next(){var c fingerprintRef;var raw []byte;if err:=rows.Scan(&c.ID,&c.Revision,&c.Generation,&c.Media,&raw);err!=nil{rows.Close();return err}
		if err:=json.Unmarshal(raw,&c.Fingerprint);err!=nil{rows.Close();return err}
		if err:=c.Fingerprint.Validate();err!=nil{rows.Close();return err}
		candidates=append(candidates,c)}
	err=rows.Err();rows.Close();if err!=nil{return err}
	for _,other:=range candidates{
		for _,e:=range relationships.Compare(fp,other.Fingerprint,media,other.Media){
			aID,aRev,aGen,bID,bRev,bGen:=job.AssetID,job.AssetRevision,job.AssetGeneration,other.ID,other.Revision,other.Generation
			if e.Reverse||(!e.Directed&&aID>bID){aID,bID=bID,aID;aRev,bRev=bRev,aRev;aGen,bGen=bGen,aGen}
			raw,err:=json.Marshal(e);if err!=nil{return err}
			if _,err:=tx.Exec(ctx,`INSERT INTO image_relationship_evidence(a_asset_id,a_revision,a_generation,b_asset_id,b_revision,b_generation,algorithm,relation,directed,evidence,job_id,step_id)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT DO NOTHING`,aID,aRev,aGen,bID,bRev,bGen,fp.Algorithm,e.Relation,e.Directed,raw,job.ID,st.ID);err!=nil{return err}
		}
	}
	return nil
}

// Relationships reads only current authorized endpoints and their bound
// generations. Evidence has its own stable identity and is not overwritten
// by a re-run or projected into destructive storage operations.
func(s *ViewStore) Relationships(ctx context.Context,v knowledge.Viewer,id,after,kind string,limit int)(views.RelationshipPage,error){
	out:=views.RelationshipPage{AssetID:id,Relationships:[]views.ImageRelationship{}}
	err:=WithTx(ctx,s.pool,func(tx pgx.Tx)error{
		var gen int64
		var ready,computed bool
		err:=tx.QueryRow(ctx,`SELECT a.current_revision,a.generation,
			a.lifecycle='active' AND r.lifecycle='active' AND coalesce(s.state='stored',false)
			AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=a.id AND (ai.quarantined OR ai.status<>'active'))
			AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested'),
			EXISTS(SELECT 1 FROM image_fingerprints f WHERE f.asset_id=a.id AND f.revision=a.current_revision AND f.generation=a.generation AND f.algorithm=$3)
			FROM assets a JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
			LEFT JOIN asset_storage s ON s.asset_id=a.id AND s.asset_revision=r.revision
			WHERE a.id=$1 AND a.lifecycle='active' AND ($2::text IS NULL OR a.owner_principal=$2)
			AND ($2::text IS NULL OR NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=a.id AND ai.quarantined))
			FOR SHARE OF a,r`,id,ownerArg(v),relationships.Algorithm).Scan(&out.Revision,&gen,&ready,&computed)
		if errors.Is(err,pgx.ErrNoRows){return jobs.ErrNotFound};if err!=nil{return err}
		if !ready{out.AnalysisState="unavailable";return nil}
		out.AnalysisState="not_computed";if computed{out.AnalysisState="available"}
		var cursor *string;if after!=""{cursor=&after}
		rows,err:=tx.Query(ctx,`
			WITH local_rel AS (
				SELECT e.id,e.relation,CASE WHEN NOT e.directed THEN 'symmetric' WHEN e.a_asset_id=$1 THEN 'outgoing' ELSE 'incoming' END direction,
					e.verdict,e.algorithm,CASE WHEN e.a_asset_id=$1 THEN e.b_asset_id ELSE e.a_asset_id END related,
					CASE WHEN e.a_asset_id=$1 THEN e.b_revision ELSE e.a_revision END revision,
					CASE WHEN e.a_asset_id=$1 THEN e.b_generation ELSE e.a_generation END generation,e.evidence,e.created_at
				FROM image_relationship_evidence e WHERE e.algorithm=$7 AND e.verdict NOT IN ('rejected','superseded')
				AND ((e.a_asset_id=$1 AND e.a_revision=$2 AND e.a_generation=$3) OR(e.b_asset_id=$1 AND e.b_revision=$2 AND e.b_generation=$3))
			), graph_rel AS (
				SELECT e.id,'SIMILAR_VISUAL'::text relation,
					CASE WHEN NOT e.directed THEN 'symmetric' WHEN n1.asset_id=$1 THEN 'outgoing' ELSE 'incoming' END direction,
					'candidate'::text verdict,('visual-embedding:'||gg.space_id)::text algorithm,
					oa.id related,oa.current_revision revision,oa.generation generation,
					jsonb_build_object('score_kind',e.score_kind,'raw_score',e.raw_score,'rank',e.rank,'graph_generation',gg.id) evidence,e.created_at
				FROM graph_edges e JOIN graph_generations gg ON gg.id=e.generation_id AND gg.status='active'
				JOIN graph_nodes n1 ON n1.id=e.from_node AND n1.node_type='image'
				JOIN graph_nodes n2 ON n2.id=e.to_node AND n2.node_type='image'
				JOIN assets oa ON oa.id=CASE WHEN n1.asset_id=$1 THEN n2.asset_id ELSE n1.asset_id END
				WHERE e.relation='similar_visual' AND e.status IN ('active','candidate')
				AND (n1.asset_id=$1 OR n2.asset_id=$1)
				AND EXISTS(SELECT 1 FROM graph_edge_evidence ge JOIN embedding_vectors ev ON ev.id::text=ge.ref_id
					JOIN asset_storage st ON st.asset_id=ev.asset_id AND st.asset_revision=ev.asset_revision AND st.stored_sha256=ev.source_sha256
					JOIN jobs j ON j.id=ev.job_id
					WHERE ge.edge_id=e.id AND ge.ref_kind='embedding' AND ge.relation='supporting'
					AND ev.asset_id=$1 AND ev.asset_revision=$2 AND j.asset_generation=$3 AND st.state='stored'
					AND ev.lifecycle='active' AND ev.space_id=gg.space_id AND ($4::text IS NULL OR j.principal=$4::text))
				AND EXISTS(SELECT 1 FROM graph_edge_evidence ge JOIN embedding_vectors ev ON ev.id::text=ge.ref_id
					JOIN asset_storage st ON st.asset_id=ev.asset_id AND st.asset_revision=ev.asset_revision AND st.stored_sha256=ev.source_sha256
					JOIN jobs j ON j.id=ev.job_id
					WHERE ge.edge_id=e.id AND ge.ref_kind='embedding' AND ge.relation='supporting'
					AND ev.asset_id=oa.id AND ev.asset_revision=oa.current_revision AND j.asset_generation=oa.generation AND st.state='stored'
					AND ev.lifecycle='active' AND ev.space_id=gg.space_id AND ($4::text IS NULL OR j.principal=$4::text))
			), combined AS (
				SELECT * FROM local_rel UNION ALL SELECT * FROM graph_rel
			)
			SELECT e.id::text,e.relation,e.direction,e.verdict,e.algorithm,e.related::text,e.revision,e.evidence,e.created_at
			FROM combined e JOIN assets a ON a.id=e.related AND a.current_revision=e.revision AND a.generation=e.generation
			JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
			JOIN asset_storage s ON s.asset_id=a.id AND s.asset_revision=r.revision
			WHERE a.lifecycle='active' AND r.lifecycle='active' AND s.state='stored'
			AND ($4::text IS NULL OR a.owner_principal=$4)
			AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=a.id AND (ai.quarantined OR ai.status<>'active'))
			AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested')
			AND ($5::uuid IS NULL OR e.id>$5::uuid) AND ($6='' OR e.relation=$6)
			ORDER BY e.id LIMIT $8`,id,out.Revision,gen,ownerArg(v),cursor,kind,relationships.Algorithm,limit+1)
		if err!=nil{return err};defer rows.Close()
		for rows.Next(){var e views.ImageRelationship;if err:=rows.Scan(&e.ID,&e.Relation,&e.Direction,&e.Verdict,&e.Algorithm,&e.RelatedAssetID,&e.RelatedRevision,&e.Evidence,&e.CreatedAt);err!=nil{return err};e.RelatedLink="/v1/assets/"+e.RelatedAssetID;out.Relationships=append(out.Relationships,e)}
		if len(out.Relationships)>0{out.AnalysisState="available"}
		if len(out.Relationships)>limit{out.Relationships=out.Relationships[:limit];out.NextCursor=out.Relationships[limit-1].ID}
		return rows.Err()
	})
	return out,mapErr(err)
}
