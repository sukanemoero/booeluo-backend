package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// CorePreparedReprocess is produced by the trusted offline adapter compiler
// after the exact job-scoped grant has been redeemed and durably persisted.
// It is not accepted directly from a user or used as an authorization token.
type CorePreparedReprocess federation.PreparedReprocess

// CreateCoreReprocess preserves the stored-asset admission invariants of
// CreateReprocess, but atomically installs the compiled immutable execution
// identities and job. The independently committed grant receipt is retained
// for reconciliation even if this transaction rolls back.
func(s *JobStore)CreateCoreReprocess(ctx context.Context,req jobs.ReprocessRequest,prepared federation.PreparedReprocess)(jobs.Job,bool,error){
	p:=CorePreparedReprocess(prepared)
	return s.createReprocess(ctx,req,&p)
}

// ReserveCoreReprocess freezes the intent before any remote delegation.
// It creates no executable job. On replay, an accepted job is returned
// without rechecking current asset or provider availability.
func(s *JobStore)ReserveCoreReprocess(ctx context.Context,req jobs.ReprocessRequest,resourceID,revisionID int64)(jobs.Job,bool,error){
	var out jobs.Job
	var replay bool
	if err:=req.ValidateCoreIntent(resourceID,revisionID);err!=nil{return out,false,err}
	id:=jobs.CoreReprocessJobID(req.Principal,req.Key)
	intent:=req.CoreIntentHash(resourceID,revisionID)
	err:=WithTx(ctx,s.pool,func(tx pgx.Tx)error{
		if _,err:=tx.Exec(ctx,`SELECT pg_advisory_xact_lock(hashtextextended('reprocess:' || $1 || ':' || $2, 0))`,req.Principal,req.Key);err!=nil{return err}
		var old []byte
		err:=tx.QueryRow(ctx,"SELECT intent_hash FROM core_reprocess_intents WHERE job_id=$1",id).Scan(&old)
		if err!=nil&&!errors.Is(err,pgx.ErrNoRows){return err}
		if err==nil&&!bytes.Equal(old,intent[:]){return jobs.ErrConflict}
		job,jerr:=scanJob(tx.QueryRow(ctx,jobSelect+" WHERE principal=$1 AND scope=$2 AND idempotency_key=$3",req.Principal,jobs.ReprocessScope,req.Key))
		if jerr==nil{
			if len(old)==0||job.ID!=id{return jobs.ErrConflict}
			out,replay=job,true
			return nil
		}
		if !errors.Is(jerr,jobs.ErrNotFound){return jerr}
		if _,_,err:=lockReprocessAsset(ctx,tx,req,true);err!=nil{return err}
		if err:=requireCoreTransfer(ctx,tx,req.AssetID);err!=nil{return err}
		if len(old)>0{return nil}
		_,err=tx.Exec(ctx,`INSERT INTO core_reprocess_intents(job_id,intent_hash,core_resource_id,core_revision_id)
			VALUES($1,$2,$3,$4)`,id,intent[:],resourceID,revisionID)
		return err
	})
	if err!=nil{return jobs.Job{},false,mapErr(fmt.Errorf("reserve Core profile apply: %w",err))}
	return out,replay,nil
}

func requireCoreTransfer(ctx context.Context,tx pgx.Tx,assetID string)error{
	var approved bool
	if err:=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM asset_transfer_approvals
		WHERE asset_id=$1 AND scope='external_model' AND revoked_at IS NULL)`,assetID).Scan(&approved);err!=nil{return err}
	if !approved{return transfer.ErrNotApproved}
	return nil
}

func(p CorePreparedReprocess)validate(req jobs.ReprocessRequest)(string,error){
	s:=p.Snapshot
	owner,err:=federation.SubjectKey(s.SubjectIssuer,s.SubjectID)
	if err!=nil||owner!=req.Principal{return "",jobs.ErrNotFound}
	// Direct reprocess only. Repair must preserve the source job's pin
	// and is a separate admission contract, not a new profile selection.
	if err:=req.ValidateCoreIntent(s.CoreResourceID,s.CoreRevisionID);err!=nil{return "",err}
	id:=jobs.CoreReprocessJobID(req.Principal,req.Key)
	if s.JobID!=id||s.Snapshot.JobID!=id||s.SnapshotID!=s.Snapshot.SnapshotID||s.Snapshot.Validate()!=nil{return "",federation.ErrInvalidSnapshot}
	kind,resource,revision,err:=s.Snapshot.RootIdentity()
	if err!=nil||kind!="profile"||resource!=s.CoreResourceID||revision!=s.CoreRevisionID{return "",federation.ErrInvalidSnapshot}
	version,ok:=jobs.ReprocessVersion(req.Target)
	if !ok||p.Plan.Version!=version||p.Plan.Validate()!=nil{return "",jobs.ErrInvalidArgument}
	return id,nil
}

func(p CorePreparedReprocess)materialize(ctx context.Context,tx pgx.Tx,req jobs.ReprocessRequest,plan jobs.Plan)error{
	source,gen,err:=nativeSourceForAsset(ctx,tx,req.AssetID,req.Revision)
	if err!=nil{return err}
	if gen!=req.Generation || (source==nil)!=(p.NativeSource==nil) ||
		source!=nil && (!source.Same(*p.NativeSource)||!jobs.CoreNativeProfileTarget(req.Target)){
		return jobs.ErrInputInvalidated
	}
	raw,err:=json.Marshal(p.Snapshot.Snapshot)
	if err!=nil{return err}
	s:=p.Snapshot
	var same bool
	err=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM core_execution_snapshots
		WHERE job_id=$1 AND snapshot_id=$2 AND core_resource_id=$3 AND core_revision_id=$4
		  AND subject_issuer=$5 AND subject_id=$6 AND snapshot_json=$7::jsonb)`,
		s.JobID,s.SnapshotID,s.CoreResourceID,s.CoreRevisionID,s.SubjectIssuer,s.SubjectID,string(raw)).Scan(&same)
	if err!=nil{return err}
	if !same{return federation.ErrSnapshotNotFound}
	want,err:=p.Plan.Document()
	if err!=nil{return err}
	actual,err:=plan.Document()
	if err!=nil{return err}
	if !bytes.Equal(actual,want){return jobs.ErrConflict}
	required:=map[string]bool{}
	for _,step:=range plan.Steps{
		if step.ProfileID!=""{required[step.ProfileID]=true}
		if step.FanOut!=nil&&step.FanOut.Child.ProfileID!=""{required[step.FanOut.Child.ProfileID]=true}
	}
	if len(required)==0||len(required)!=len(p.Bindings){return jobs.ErrInvalidArgument}
	// Transfer consent is independent of registry use permission. Neither
	// the grant nor the model selection may manufacture it.
	if err:=requireCoreTransfer(ctx,tx,req.AssetID);err!=nil{return err}
	// Stable insertion order avoids concurrent deadlocks for shared pins.
	bindings:=slices.Clone(p.Bindings)
	slices.SortFunc(bindings,func(a,b federation.MaterializedBinding)int{return strings.Compare(a.Profile.ID,b.Profile.ID)})
	for _,m:=range bindings{
		pr:=m.Profile
		if !required[pr.ID]||!strings.HasPrefix(pr.ID,"core-")||!strings.HasPrefix(pr.Connection,"core-conn-")||pr.Validate()!=nil{return jobs.ErrInvalidArgument}
		delete(required,pr.ID)
		if err:=tx.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM budget_accounts WHERE id=$1)",pr.Connection).Scan(&same);err!=nil{return err}
		if !same{return fmt.Errorf("%w: Core budget account unavailable",jobs.ErrInvalidArgument)}
		if _,err:=registerProfile(ctx,tx,pr);err!=nil{return err}
		if pr.Capability!=jobs.CapabilityEmbedding{
			if m.Space!=nil||m.Member!=nil{return jobs.ErrInvalidArgument}
			continue
		}
		if m.Space==nil||m.Member==nil||m.Space.ID!=pr.ID||m.Space.Dimension!=pr.Dimension||
			m.Member.ProfileID!=pr.ID||m.Member.SpaceID!=m.Space.ID{return jobs.ErrInvalidArgument}
		if _,err:=createVectorSpace(ctx,tx,*m.Space);err!=nil{return err}
		if _,err:=addVectorMember(ctx,tx,*m.Member);err!=nil{return err}
	}
	if len(required)!=0{return jobs.ErrInvalidArgument}
	return nil
}
