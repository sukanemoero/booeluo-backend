package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// Processing reads the current revision only, never a stale or foreign job.
// Result state is based on persisted evidence, independently of execution.
func (s *ViewStore) Processing(ctx context.Context, v knowledge.Viewer, id string) (views.ProcessingStatus,error) {
	d := views.ProcessingStatus{AssetID:id, Stages:[]views.ProcessingStage{}}
	err := WithTx(ctx,s.pool,func(tx pgx.Tx)error{
		var blocked, deleting, active bool
		var source string
		err:=tx.QueryRow(ctx,`
			SELECT a.current_revision,a.generation,a.source_type,r.lifecycle='active',coalesce(st.state,'pending'),
			       EXISTS(SELECT 1 FROM asset_integrity i WHERE i.asset_id=a.id AND i.asset_revision=a.current_revision AND (i.quarantined OR i.status<>'active')),
			       EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested'),
			       EXISTS(SELECT 1 FROM jobs j JOIN job_steps js ON js.job_id=j.id WHERE j.asset_id=a.id AND j.asset_revision=a.current_revision AND js.state NOT IN ('succeeded','failed','canceled','superseded')),
			       EXISTS(SELECT 1 FROM semantic_snapshots ss WHERE ss.asset_id=a.id AND ss.asset_revision=a.current_revision AND ss.source_sha256=st.stored_sha256)
			FROM assets a JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
			LEFT JOIN `+analysisStoredSourcesSQL+` st ON st.asset_id=a.id AND st.asset_revision=r.revision
			WHERE a.id=$1 AND a.lifecycle='active' AND ($2::text IS NULL OR a.owner_principal=$2::text)
			AND ($2::text IS NULL OR NOT EXISTS(SELECT 1 FROM asset_integrity qi WHERE qi.asset_id=a.id AND qi.asset_revision=a.current_revision AND qi.quarantined))
			FOR SHARE OF a,r`,id,ownerArg(v)).Scan(&d.Revision,&d.Generation,&source,&active,&d.StorageState,&blocked,&deleting,&d.Busy,&d.HasSnapshot)
		if err!=nil{return wrapNotFound(err,"asset")}
		d.NativeSource=source==string(jobs.SourceCoreNative)
		switch {
		case blocked: d.BlockedReason="asset integrity is not active"
		case !active || deleting: d.BlockedReason="revision is inactive or deletion is requested"
		case (source!=string(jobs.SourceStagedUpload) && !d.NativeSource) || d.StorageState!="stored": d.BlockedReason="verified stored upload required"
		case d.Busy: d.BlockedReason="another processing job is active"
		}
		rows,err:=tx.Query(ctx,`
			SELECT DISTINCT ON (st.name) st.name,j.id::text,st.id::text,st.state,j.state,
				coalesce(st.profile_id,''),st.attempt,st.max_attempts,coalesce(st.error_code,''),coalesce(st.error_message,''),
				st.updated_at,st.due_at,j.plan,j.retry_count,j.cancel_requested_at IS NOT NULL
			FROM jobs j JOIN job_steps st ON st.job_id=j.id
			WHERE j.asset_id=$1 AND j.asset_revision=$2 AND j.asset_generation=$3
				AND ($4::text IS NULL OR j.principal=$4::text)
			ORDER BY st.name,j.created_at DESC,j.id DESC,(st.state='failed') DESC,st.updated_at DESC,st.id DESC
			LIMIT 128`,id,d.Revision,d.Generation,ownerArg(v))
		if err!=nil{return err}
		for rows.Next(){
			var e views.ProcessingExecution
			if err:=rows.Scan(&e.Name,&e.JobID,&e.StepID,&e.State,&e.JobState,&e.ProfileID,&e.Attempt,&e.MaxAttempts,&e.ErrorCode,&e.ErrorMessage,&e.UpdatedAt,&e.DueAt,&e.Plan,&e.RetryCount,&e.Canceled);err!=nil{rows.Close();return err}
			e.ErrorMessage=jobs.SafeMessage(e.ErrorMessage)
			d.Stages=append(d.Stages,views.ProcessingStage{Capability:e.Name,Latest:&e,ResultState:"unknown"})
		}
		err=rows.Err();rows.Close();if err!=nil{return err}
		for i:=range d.Stages{
			st:=&d.Stages[i]
			if blocked || !active || deleting {st.ResultState="unavailable";continue}
			switch st.Capability{
			case jobs.P1IngestionStep:
				if d.StorageState=="stored"{st.ResultState="available"}
			case jobs.P2AttributesStep:
				var measured bool
				err=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM image_fingerprints WHERE asset_id=$1 AND revision=$2 AND generation=$3)`,id,d.Revision,d.Generation).Scan(&measured)
				if err!=nil{return err};if measured{st.ResultState="available"}else{st.ResultState="missing"}
			case jobs.P2SnapshotStep:
				if d.HasSnapshot{st.ResultState="available"}else{st.ResultState="missing"}
			case jobs.P2VisionStep,jobs.P2ContentRatingStep:
				var found bool
				err=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM observations o
					JOIN `+analysisStoredSourcesSQL+` ast ON ast.asset_id=o.asset_id AND ast.asset_revision=o.asset_revision AND ast.stored_sha256=o.source_sha256
					JOIN jobs j ON j.id=o.job_id JOIN job_steps js ON js.id=o.step_id AND js.job_id=j.id
					WHERE o.asset_id=$1 AND o.asset_revision=$2 AND o.lifecycle='active' AND o.source_kind='model' AND o.source_ref=$3
					AND js.name=$4 AND js.state='succeeded' AND j.asset_generation=$5 AND ast.state='stored'
					AND ($6::text IS NULL OR j.principal=$6::text))`,id,d.Revision,st.Latest.ProfileID,st.Capability,d.Generation,ownerArg(v)).Scan(&found)
				if err!=nil{return err}
				if found{st.ResultState="available";st.ResultProfile=st.Latest.ProfileID}else{st.ResultState="unknown"}
			case jobs.P2EmbedImageStep,jobs.P2EmbedSemanticStep,jobs.P2EmbedAffectiveStep,jobs.P2EmbedEnrichedStep:
				var found bool
				e:=st.Latest
				err=tx.QueryRow(ctx,`
					SELECT EXISTS(SELECT 1 FROM embedding_vectors ev
					JOIN `+analysisStoredSourcesSQL+` ast ON ast.asset_id=ev.asset_id AND ast.asset_revision=ev.asset_revision AND ast.stored_sha256=ev.source_sha256
					WHERE ev.asset_id=$1 AND ev.asset_revision=$2 AND ev.profile_id=$3 AND ev.lifecycle='active' AND ast.state='stored'
						AND (ev.semantic_snapshot_id IS NULL OR ev.semantic_snapshot_id=(SELECT ss.id FROM semantic_snapshots ss WHERE ss.asset_id=$1 AND ss.asset_revision=$2 ORDER BY ss.snapshot_version DESC LIMIT 1))
						AND (ev.artifact_id IS NULL OR EXISTS(SELECT 1 FROM artifacts ar WHERE ar.id=ev.artifact_id AND ar.lifecycle='active'))
						AND EXISTS(SELECT 1 FROM jobs j WHERE j.id=ev.job_id AND ($4::text IS NULL OR j.principal=$4::text) AND j.asset_generation=$5))`,
					id,d.Revision,e.ProfileID,ownerArg(v),d.Generation).Scan(&found)
				if err!=nil{return err}
				if found{st.ResultState="available";st.ResultProfile=e.ProfileID}else{st.ResultState="missing"}
			}
		}
		return nil
	})
	return d,mapErr(err)
}
