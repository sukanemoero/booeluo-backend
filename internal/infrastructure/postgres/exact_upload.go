package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// The claim uses committed operation state, not an expiring network lock.
// A claim whose send may have succeeded is never stolen; the existing
// reconciliation protocol must establish its outcome first.
func claimUploadIdentity(ctx context.Context,tx pgx.Tx,job jobs.Job,op storage.Operation,sr storageRow)error{
	var owner string
	var size int64
	if err:=tx.QueryRow(ctx,`SELECT a.owner_principal,r.size_bytes FROM assets a JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=$2 WHERE a.id=$1`,job.AssetID,job.AssetRevision).Scan(&owner,&size);err!=nil{return err}
	if _,err:=tx.Exec(ctx,`INSERT INTO exact_upload_claims(owner_principal,booru_instance_id,upload_sha256,upload_size,operation_id) VALUES($1,$2,$3,$4,$5)
		ON CONFLICT(owner_principal,booru_instance_id,upload_sha256,upload_size) DO NOTHING`,owner,string(sr.instance),sr.uploadSHA[:],size,op.ID);err!=nil{return err}
	var current string
	if err:=tx.QueryRow(ctx,`SELECT operation_id::text FROM exact_upload_claims WHERE owner_principal=$1 AND booru_instance_id=$2 AND upload_sha256=$3 AND upload_size=$4 FOR UPDATE`,owner,string(sr.instance),sr.uploadSHA[:],size).Scan(&current);err!=nil{return err}
	if current==op.ID{return nil}
	var safe bool
	if err:=tx.QueryRow(ctx,`SELECT o.state='verified' OR ((o.state='failed' OR (o.state='pending' AND o.send_count=0)) AND NOT EXISTS(
		SELECT 1 FROM jobs j JOIN job_steps st ON st.job_id=j.id
		WHERE j.asset_id=o.asset_id AND j.asset_revision=o.asset_revision AND st.name=$2
		AND st.state NOT IN ('succeeded','failed','canceled','superseded'))) FROM booru_upload_operations o WHERE o.id=$1`,current,jobs.P1IngestionStep).Scan(&safe);err!=nil{return err}
	if !safe{return storage.ErrExactBusy}
	_,err:=tx.Exec(ctx,`UPDATE exact_upload_claims SET operation_id=$5 WHERE owner_principal=$1 AND booru_instance_id=$2 AND upload_sha256=$3 AND upload_size=$4`,owner,string(sr.instance),sr.uploadSHA[:],size,op.ID)
	return err
}

// Candidate lookup is constrained to the uploading owner and a verified,
// untransformed, still-current original whose post identity was created
// by that owner. No other principal's content is disclosed.
const exactCandidateSQL = `
	SELECT a.id::text,a.current_revision,a.generation,p.external_post_id
	FROM asset_storage s JOIN assets a ON a.id=s.asset_id AND a.current_revision=s.asset_revision
	JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
	JOIN booru_posts p ON p.id=s.booru_post_id
	JOIN assets own ON own.id=$1
	JOIN asset_revisions input ON input.asset_id=own.id AND input.revision=$2
	WHERE a.id<>own.id AND a.owner_principal=own.owner_principal
	AND a.lifecycle='active' AND r.lifecycle='active' AND s.state='stored' AND s.provenance='created'
	AND s.booru_instance_id=$3 AND s.upload_sha256=$4 AND s.stored_sha256=$4
	AND s.upload_size=input.size_bytes AND s.stored_size=input.size_bytes AND s.transformed=false
	AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=a.id AND (ai.quarantined OR ai.status<>'active'))
	AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=a.id AND di.state='requested')
	`

func(s *StorageStore) ClaimExact(ctx context.Context,l jobs.Lease,opID string)(*storage.ExactCandidate,error){
	var out *storage.ExactCandidate
	var outcome error
	err:=WithTx(ctx,s.pool,func(tx pgx.Tx)error{
		job,st,err:=beginAttempt(ctx,tx,l);if err!=nil{return err}
		if st.State==jobs.StateCancelRequested{outcome=jobs.ErrCanceled;return finishCanceled(ctx,tx,job,st)}
		if err:=requireActiveInput(ctx,tx,job);err!=nil{return err}
		r,err:=lockOp(ctx,tx,job,opID);if err!=nil{return err}
		sr,err:=lockStorage(ctx,tx,job.AssetID,job.AssetRevision);if err!=nil{return err}
		if err:=claimUploadIdentity(ctx,tx,job,r.op,sr);err!=nil{return err}
		if r.op.SendCount!=0{return nil}
		var c storage.ExactCandidate
		err=tx.QueryRow(ctx,exactCandidateSQL+" ORDER BY a.created_at,a.id LIMIT 1",job.AssetID,job.AssetRevision,string(sr.instance),sr.uploadSHA[:]).Scan(&c.AssetID,&c.Revision,&c.Generation,&c.PostID)
		if errors.Is(err,pgx.ErrNoRows){return nil};if err!=nil{return err}
		out=&c;return nil
	})
	if err==nil&&outcome!=nil{return nil,outcome}
	return out,mapErr(err)
}

func checkExactReuse(ctx context.Context,tx pgx.Tx,job jobs.Job,op storage.Operation,sr storageRow,candidate storage.ExactCandidate,c storage.StoredContent)error{
	if c.StoredSHA256!=sr.uploadSHA || c.PostID!=candidate.PostID || c.Provenance!=storage.ProvenanceDuplicate{return jobs.ErrInvalidArgument}
	if err:=claimUploadIdentity(ctx,tx,job,op,sr);err!=nil{return err}
	var actual storage.ExactCandidate
	var size int64
	if err:=tx.QueryRow(ctx,`SELECT size_bytes FROM asset_revisions WHERE asset_id=$1 AND revision=$2`,job.AssetID,job.AssetRevision).Scan(&size);err!=nil{return err}
	if size!=c.StoredSize{return jobs.ErrInvalidArgument}
	err:=tx.QueryRow(ctx,exactCandidateSQL+" AND a.id=$5 FOR SHARE OF a,r,s",job.AssetID,job.AssetRevision,string(sr.instance),sr.uploadSHA[:],candidate.AssetID).Scan(&actual.AssetID,&actual.Revision,&actual.Generation,&actual.PostID)
	if errors.Is(err,pgx.ErrNoRows){return storage.ErrExactBusy};if err!=nil{return err}
	if actual!=candidate{return storage.ErrExactBusy}
	return nil
}

func finishExactReuse(ctx context.Context,tx pgx.Tx,job jobs.Job,c storage.ExactCandidate)error{
	// No sibling may be running: every storage-plan stage depends on
	// ingestion. Reject instead of invalidating a live attempt.
	var busy bool
	if err:=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM job_steps WHERE job_id=$1 AND state IN ('running','cancel_requested'))`,job.ID).Scan(&busy);err!=nil{return err}
	if busy{return jobs.ErrInvalidTransition}
	if _,err:=tx.Exec(ctx,`INSERT INTO exact_upload_reuses(job_id,canonical_asset_id,canonical_revision,canonical_generation)VALUES($1,$2,$3,$4)`,job.ID,c.AssetID,c.Revision,c.Generation);err!=nil{return err}
	if _,err:=tx.Exec(ctx,`UPDATE job_steps SET state='canceled',error_category='permanent',error_code=$2,error_message='not executed: exact canonical asset reused',due_at=NULL,finished_at=now(),updated_at=now() WHERE job_id=$1 AND state IN ('pending','queued','retry_wait')`,job.ID,jobs.CodeExactDuplicate);err!=nil{return err}
	if _,err:=tx.Exec(ctx,`UPDATE assets SET lifecycle='receipt',generation=generation+1,updated_at=now() WHERE id=$1`,job.AssetID);err!=nil{return err}
	if _,err:=tx.Exec(ctx,`UPDATE asset_revisions SET lifecycle='invalidated' WHERE asset_id=$1 AND revision=$2`,job.AssetID,job.AssetRevision);err!=nil{return err}
	_,err:=appendEvent(ctx,tx,job.ID,"storage.exact_reused",map[string]any{"canonical_asset_id":c.AssetID,"canonical_revision":c.Revision,"reason":jobs.CodeExactDuplicate})
	return err
}
