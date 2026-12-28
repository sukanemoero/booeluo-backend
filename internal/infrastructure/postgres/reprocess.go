package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// CreateReprocess serializes admission with the existing storage-row lock.
// Every request is bound to the current revision and generation; repair
// lineage refers to an actual failed step on its immutable source plan.
func (s *JobStore) CreateReprocess(ctx context.Context, req jobs.ReprocessRequest) (jobs.Job, bool, error) {
	return s.createReprocess(ctx,req,nil)
}

func (s *JobStore) createReprocess(ctx context.Context, req jobs.ReprocessRequest, prepared *CorePreparedReprocess) (jobs.Job, bool, error) {
	var out jobs.Job
	var created bool
	version, ok := jobs.ReprocessVersion(req.Target)
	if !ok || !jobs.ValidTraceID(req.AssetID) || req.Revision < 1 || req.Generation < 1 ||
		(req.SourceJobID == "") != (req.SourceStepID == "") {
		return out, false, jobs.ErrInvalidArgument
	}
	intent := req.IntentHash()
	reservedID:=""
	if prepared!=nil{
		var err error
		reservedID,err=prepared.validate(req)
		if err!=nil{return out,false,err}
		req.Bindings=jobs.BindingsOf(prepared.Plan)
		intent=req.CoreIntentHash(prepared.Snapshot.CoreResourceID,prepared.Snapshot.CoreRevisionID)
	}
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		// Key locking is independent of the asset, including cross-asset
		// same-key races. It is released at transaction commit.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('reprocess:' || $1 || ':' || $2, 0))`, req.Principal, req.Key); err != nil {
			return err
		}
		// A reserved Core intent cannot be converted to a legacy request.
		var reserved []byte
		err := tx.QueryRow(ctx,"SELECT intent_hash FROM core_reprocess_intents WHERE job_id=$1",jobs.CoreReprocessJobID(req.Principal,req.Key)).Scan(&reserved)
		if err!=nil&&!errors.Is(err,pgx.ErrNoRows){return err}
		if prepared!=nil {
			if errors.Is(err,pgx.ErrNoRows)||!bytes.Equal(reserved,intent[:]){return jobs.ErrConflict}
		}else if err==nil{return jobs.ErrConflict}
		j, err := scanJob(tx.QueryRow(ctx, jobSelect+" WHERE principal=$1 AND scope=$2 AND idempotency_key=$3", req.Principal, jobs.ReprocessScope, req.Key))
		if err == nil {
			var old []byte
			if err := tx.QueryRow(ctx, `SELECT intent_hash FROM reprocess_requests WHERE job_id=$1`, j.ID).Scan(&old); err != nil {
				return err
			}
			if !bytes.Equal(old, intent[:]) {
				return jobs.ErrConflict
			}
			out = j
			return nil
		}
		if !errors.Is(err, jobs.ErrNotFound) {
			return err
		}
		revision,generation,err:=lockReprocessAsset(ctx,tx,req,prepared!=nil && prepared.NativeSource!=nil)
		if err!=nil{return err}
		plan, err := jobs.PlanWithBindings(version, req.Bindings.OrDefault())
		if err != nil {
			return err
		}
		if prepared!=nil{
			// No scheduler-visible job exists until the exact receipt and
			// compiled profile/space definitions have all been verified.
			if err:=prepared.materialize(ctx,tx,req,plan);err!=nil{return err}
		}
		if req.SourceJobID != "" {
			old, err := getJob(ctx, tx, req.SourceJobID, false)
			if err != nil {
				return err
			}
			if !req.Admin && old.Principal != req.Principal {
				return jobs.ErrNotFound
			}
			if old.AssetID != req.AssetID || old.AssetRevision != revision || old.AssetGeneration != generation ||
				old.CancelRequestedAt != nil || (old.State != jobs.StateSucceeded && old.State != jobs.StateFailed) {
				return jobs.ErrRepairIneligible
			}
			step, err := scanStep(tx.QueryRow(ctx, stepSelect+" WHERE id=$1 AND job_id=$2", req.SourceStepID, old.ID))
			if err != nil {
				return err
			}
			if step.State != jobs.StateFailed || jobs.RepairTarget(step.Name) != req.Target {
				return jobs.ErrRepairIneligible
			}
			bound, err := jobs.ParseDocument(old.Plan)
			if err != nil {
				return jobs.ErrRepairIneligible
			}
			pinned, err := jobs.PlanWithBindings(version, jobs.BindingsOf(bound))
			if err != nil || !maps.Equal(jobs.ProfileBindings(pinned.Steps), jobs.ProfileBindings(plan.Steps)) {
				return jobs.ErrRepairIneligible
			}
			plan = pinned
			var count int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM reprocess_requests WHERE source_job_id=$1 AND source_step_id=$2`, old.ID, step.ID).Scan(&count); err != nil {
				return err
			}
			if count >= jobs.MaxJobRetries {
				return jobs.ErrRepairIneligible
			}
		}
		nj, err := plan.NewJob(jobs.Submission{Principal:req.Principal, Scope:jobs.ReprocessScope, IdempotencyKey:req.Key,
			AssetID:req.AssetID, AssetRevision:revision, TraceID:req.TraceID})
		if err != nil {
			return err
		}
		nj.AnyStagedOwner = req.Admin
		nj.WritebackOptOut = true
		nj.RequestHash = jobs.RequestHash("bound-reprocess.v1", string(nj.RequestHash[:]), string(intent[:]))
		out, created, err = insertJobWithID(ctx,tx,nj,generation,reservedID)
		if err != nil || !created {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO reprocess_requests(job_id,intent_hash,capability,source_job_id,source_step_id)
			VALUES($1,$2,$3,NULLIF($4,'')::uuid,NULLIF($5,'')::uuid)`,out.ID,intent[:],req.Target,req.SourceJobID,req.SourceStepID); err != nil {
			return err
		}
		if _, err := appendEvent(ctx,tx,out.ID,"analysis.reprocess_requested",map[string]any{
			"capability":req.Target,"source_job_id":req.SourceJobID,"source_step_id":req.SourceStepID,
			"asset_revision":revision,"generation":generation,"plan_version":version,
		}); err != nil {
			return err
		}
		out, err = getJob(ctx,tx,out.ID,false)
		return err
	})
	if err != nil {
		return jobs.Job{},false,mapErr(fmt.Errorf("reprocess admission: %w",err))
	}
	return out,created,nil
}

// Shared locked preflight used before redemption and again at admission.
func lockReprocessAsset(ctx context.Context,tx pgx.Tx,req jobs.ReprocessRequest,allowNative bool)(int,int64,error){
	var revision int
	var generation int64
	var active, quarantined, deleting bool
	var source string
	err := tx.QueryRow(ctx, `
		SELECT a.current_revision, a.generation, a.lifecycle='active' AND r.lifecycle='active',
		       a.source_type,
		       EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id=a.id AND (i.quarantined OR i.status<>'active')),
		       EXISTS (SELECT 1 FROM deletion_intents d WHERE d.asset_id=a.id AND d.state='requested')
		FROM assets a JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
		WHERE a.id=$1 AND ($2::boolean OR a.owner_principal=$3)
		FOR SHARE OF a,r`, req.AssetID, req.Admin, req.Principal).Scan(&revision,&generation,&active,&source,&quarantined,&deleting)
	if err != nil {
		return 0,0,wrapNotFound(err, "asset")
	}
	if !active || deleting || revision != req.Revision || generation != req.Generation {
		return 0,0,jobs.ErrInputInvalidated
	}
	if quarantined {
		return 0,0,jobs.ErrQuarantined
	}
	if source == string(jobs.SourceCoreNative) {
		if !allowNative || req.Admin || !jobs.CoreNativeProfileTarget(req.Target) {
			return 0,0,jobs.ErrPlanSourceMismatch
		}
		// Serialize admission for the same native asset even across different
		// idempotency keys. No synthetic legacy storage row is created.
		var link string
		if err:=tx.QueryRow(ctx,"SELECT asset_id::text FROM core_native_media_links WHERE asset_id=$1 AND asset_revision=$2 FOR UPDATE",req.AssetID,req.Revision).Scan(&link);err!=nil{
			return 0,0,wrapNotFound(err,"native media link")
		}
		src,gen,err:=nativeSourceForAsset(ctx,tx,req.AssetID,req.Revision)
		if err!=nil{return 0,0,err}
		if src==nil||gen!=generation{return 0,0,jobs.ErrInputInvalidated}
	} else {
		if source != string(jobs.SourceStagedUpload) {
			return 0,0,jobs.ErrPlanSourceMismatch
		}
		state, err := lockStorageRow(ctx, tx, req.AssetID, req.Revision)
		if err != nil {return 0,0,err}
		if state != "stored" {return 0,0,jobs.ErrInputInvalidated}
	}
	var busy bool
	// The aggregate job state may already be failed while a sibling
	// still runs. Inspect actual steps rather than trusting aggregate state.
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs x JOIN job_steps st ON st.job_id=x.id
		WHERE x.asset_id=$1 AND x.asset_revision=$2 AND st.state NOT IN ('succeeded','failed','canceled','superseded'))`, req.AssetID, req.Revision).Scan(&busy); err != nil {
		return 0,0,err
	}
	if busy {
		return 0,0,jobs.ErrContentRatingRefreshBusy
	}
	// Snapshot-based stages require an existing snapshot; the worker
	// rechecks the exact input and current snapshot on result commit.
	switch req.Target {
	case jobs.P2EmbedSemanticStep, jobs.P2EmbedAffectiveStep, jobs.P2EmbedSubjectStep, jobs.P2EmbedEnrichedStep:
		var present bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM semantic_snapshots WHERE asset_id=$1 AND asset_revision=$2)`, req.AssetID, revision).Scan(&present); err != nil {
			return 0,0,err
		}
		if !present {
			return 0,0,jobs.ErrRepairIneligible
		}
	}
	return revision,generation,nil
}
