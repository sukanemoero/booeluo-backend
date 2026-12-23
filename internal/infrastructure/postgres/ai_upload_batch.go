package postgres

import (
    "context"
    "encoding/json"

    "github.com/jackc/pgx/v5"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// UploadBatchPlan reads an existing owner-scoped preparation. An expired
// preparation with no accepted receipt may be removed and prepared again.
func(s *AIRegistryReleaseStore) UploadBatchPlan(ctx context.Context,principal,batch string)(jobs.Plan,bool,error){
    var raw json.RawMessage
    err:=s.pool.QueryRow(ctx,`SELECT plan FROM ai_upload_batch_pins p WHERE principal=$1 AND batch=$2 AND
       (created_at>clock_timestamp()-interval '24 hours' OR EXISTS(SELECT 1 FROM jobs j WHERE j.principal=p.principal AND j.upload_batch=p.batch))`,principal,batch).Scan(&raw)
    if err==pgx.ErrNoRows{return jobs.Plan{},false,nil}
    if err!=nil{return jobs.Plan{},false,err}
    plan,err:=jobs.ParseDocument(raw)
    return plan,err==nil,err
}

func(s *AIRegistryReleaseStore) PinUploadBatch(ctx context.Context,principal,batch string,plan jobs.Plan)(jobs.Plan,error){
    if principal==""||batch==""{return jobs.Plan{},jobs.ErrInvalidArgument}
    raw,err:=plan.Document();if err!=nil{return jobs.Plan{},err}
    var pinned json.RawMessage
    err=pgx.BeginFunc(ctx,s.pool,func(tx pgx.Tx)error{
        // Serialize owner-local preparation/cap checks across API replicas.
        if _,err:=tx.Exec(ctx,"SELECT pg_advisory_xact_lock(hashtextextended($1, 40845))",principal);err!=nil{return err}
        if _,err:=tx.Exec(ctx,`DELETE FROM ai_upload_batch_pins p WHERE p.principal=$1 AND p.created_at<=clock_timestamp()-interval '24 hours'
           AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.principal=p.principal AND j.upload_batch=p.batch)`,principal);err!=nil{return err}
        err:=tx.QueryRow(ctx,"SELECT plan FROM ai_upload_batch_pins WHERE principal=$1 AND batch=$2",principal,batch).Scan(&pinned)
        if err==nil{return nil}
        if err!=pgx.ErrNoRows{return err}
        var pending int
        if err:=tx.QueryRow(ctx,`SELECT count(*) FROM ai_upload_batch_pins p WHERE principal=$1
          AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.principal=p.principal AND j.upload_batch=p.batch)`,principal).Scan(&pending);err!=nil{return err}
        if pending>=128{return airegistry.ErrTestCapacity}
        // Existing legacy receipts cannot silently become a managed batch.
        var exists bool
        if err:=tx.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM jobs WHERE principal=$1 AND upload_batch=$2)",principal,batch).Scan(&exists);err!=nil{return err}
        if exists{return airegistry.ErrConflict}
        return tx.QueryRow(ctx,`INSERT INTO ai_upload_batch_pins(principal,batch,plan_version,release_revision,plan)
          VALUES($1,$2,$3,NULLIF($4::bigint,0),$5::jsonb) RETURNING plan`,principal,batch,plan.Version,plan.ConfigurationRevision,string(raw)).Scan(&pinned)
    })
    if err!=nil{return jobs.Plan{},err}
    out,err:=jobs.ParseDocument(pinned);if err!=nil{return jobs.Plan{},err}
    if out.Version!=plan.Version{return jobs.Plan{},airegistry.ErrConflict}
    return out,nil
}
