package postgres

import (
	"context"
	"errors"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

type AIRegistryTestStore struct{pool *pgxpool.Pool}
func NewAIRegistryTestStore(pool *pgxpool.Pool)*AIRegistryTestStore{return &AIRegistryTestStore{pool:pool}}
var _ airegistry.TestStore=(*AIRegistryTestStore)(nil)

// Serialize admissions and claims across API replicas, not just goroutines.
// Test capacity is distinct from production worker/budget capacity.
const aiTestLock int64=0x626f6f656c756f32
const testSelect=`SELECT t.id,t.actor,t.kind,t.resource_id,t.resource_revision,t.connection_id,t.connection_revision,
	t.credential_generation,t.mode,t.allow_external,t.discovery,t.status,coalesce(t.code,''),
	coalesce(t.models,ARRAY[]::text[]),t.created_at,t.started_at,t.finished_at,coalesce(t.lease_id::text,''),
	(EXISTS(SELECT 1 FROM ai_registry_test_dependencies dep JOIN ai_registry_drafts d ON d.kind=dep.kind AND d.id=dep.resource_id
	  WHERE dep.test_id=t.id AND (d.deleted OR d.head_revision<>dep.revision))
	 OR t.credential_generation<>coalesce((SELECT c.generation FROM ai_registry_credentials c
	  WHERE c.connection_id=t.connection_id AND c.connection_revision=t.connection_revision),0))
	 ,t.fixture_id,t.allow_billable,coalesce(t.test_profile_id,''),coalesce(t.test_profile_revision,0),
	coalesce(pr.id::text,''),coalesce(pr.budget_reservation_ref,''),coalesce(pr.estimated_usd::text,''),
	coalesce(pr.cost_usd::text,''),coalesce(pr.cost_status,''),coalesce(pr.settlement,''),coalesce(pr.reported_model,''),coalesce(pr.duration_ms,0)
	FROM ai_registry_tests t LEFT JOIN LATERAL (
	 SELECT * FROM provider_requests WHERE request_class='test.inference' AND logical_id='ai-test-'||t.id::text ORDER BY created_at DESC LIMIT 1
	) pr ON true`

func readAITest(row pgx.Row)(airegistry.TestRecord,error){
	var t airegistry.TestRecord
	err:=row.Scan(&t.ID,&t.Actor,&t.Kind,&t.Resource.ID,&t.Resource.Revision,&t.Connection.ID,&t.Connection.Revision,
		&t.CredentialGeneration,&t.Mode,&t.AllowExternal,&t.Discovery,&t.Status,&t.Code,&t.Models,
		&t.CreatedAt,&t.StartedAt,&t.FinishedAt,&t.Lease,&t.Stale,&t.FixtureID,&t.AllowBillable,&t.TestProfile.ID,&t.TestProfile.Revision,
		&t.ProviderRecordID,&t.ReservationID,&t.EstimatedUSD,&t.CostUSD,&t.CostStatus,&t.Settlement,&t.ObservedModel,&t.DurationMS)
	if errors.Is(err,pgx.ErrNoRows){return airegistry.TestRecord{},airegistry.ErrTestNotFound}
	if err!=nil{return airegistry.TestRecord{},err}
	return t,nil
}
func lockAITests(ctx context.Context,tx pgx.Tx)error{
	_,err:=tx.Exec(ctx,"SELECT pg_advisory_xact_lock($1)",aiTestLock)
	return err
}

func(s *AIRegistryTestStore) EnqueueTest(ctx context.Context,r airegistry.TestRequest)(airegistry.TestRecord,bool,error){
	if err:=r.Validate();err!=nil{return airegistry.TestRecord{},false,err}
	var out airegistry.TestRecord
	created:=false
	err:=pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.ReadCommitted},func(tx pgx.Tx)error{
		if err:=lockAITests(ctx,tx);err!=nil{return err}
		old,err:=readAITest(tx.QueryRow(ctx,testSelect+" WHERE t.actor=$1 AND t.idempotency_key=$2",r.Actor,r.Key))
		if err==nil{
			if old.Kind!=r.Kind||old.Resource!=r.Resource||old.Mode!=r.Mode||old.AllowExternal!=r.AllowExternal||old.Discovery!=r.Discovery||old.FixtureID!=r.FixtureID||old.AllowBillable!=r.AllowBillable||old.TestProfile!=r.TestProfile{return airegistry.ErrConflict}
			out=old;return nil
		}
		if !errors.Is(err,airegistry.ErrTestNotFound){return err}
		var global,principal,recent int
		err=tx.QueryRow(ctx,`SELECT
			(SELECT count(*) FROM ai_registry_tests WHERE status IN ('queued','running')),
			(SELECT count(*) FROM ai_registry_tests WHERE actor=$1 AND status IN ('queued','running')),
			(SELECT count(*) FROM ai_registry_tests WHERE actor=$1 AND created_at>now()-interval '1 minute')`,r.Actor).Scan(&global,&principal,&recent)
		if err!=nil{return err}
		if global>=64||principal>=4||recent>=20{return airegistry.ErrTestCapacity}
		// The immutable dependency chain is at most four kinds. Retain each
		// exact reference so later edits mark results stale without changing
		// the admitted test's intent.
		kind,ref:=r.Kind,r.Resource
		if r.Kind==airegistry.Models&&r.Mode=="inference"{kind,ref=airegistry.Profiles,r.TestProfile}
		var deps []airegistry.Dependency
		for i:=0;i<4;i++{
			d,err:=readDraft(tx.QueryRow(ctx,"SELECT kind,id,revision,definition,created_at FROM ai_registry_draft_versions WHERE kind=$1 AND id=$2 AND revision=$3",kind,ref.ID,ref.Revision))
			if err!=nil{return err}
			if kind==airegistry.Models&&r.Kind==airegistry.Models&&ref!=r.Resource{return airegistry.ErrIncompatible}
			deps=append(deps,airegistry.Dependency{Kind:kind,Ref:ref})
			if kind==airegistry.Connections{break}
			parent,ok:=d.Definition.Dependency(kind)
			if !ok{return airegistry.ErrInvalidDraft}
			kind,ref=parent.Kind,parent.Ref
		}
		if kind!=airegistry.Connections{return airegistry.ErrInvalidDraft}
		// Parent-first locks match draft edits and credential updates.
		for i:=len(deps)-1;i>=0;i--{
			dep:=deps[i]
			var deleted bool
			err:=tx.QueryRow(ctx,"SELECT deleted FROM ai_registry_drafts WHERE kind=$1 AND id=$2 FOR SHARE",dep.Kind,dep.Ref.ID).Scan(&deleted)
			if errors.Is(err,pgx.ErrNoRows)||deleted{return airegistry.ErrDraftNotFound}
			if err!=nil{return err}
		}
		var gen int64
		err=tx.QueryRow(ctx,"SELECT coalesce((SELECT generation FROM ai_registry_credentials WHERE connection_id=$1 AND connection_revision=$2),0)",ref.ID,ref.Revision).Scan(&gen)
		if err!=nil{return err}
		var id int64
		err=tx.QueryRow(ctx,`INSERT INTO ai_registry_tests(actor,idempotency_key,kind,resource_id,resource_revision,
			connection_id,connection_revision,credential_generation,mode,allow_external,discovery,fixture_id,allow_billable,test_profile_id,test_profile_revision)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NULLIF($14,''),NULLIF($15::bigint,0)) RETURNING id`,
			r.Actor,r.Key,r.Kind,r.Resource.ID,r.Resource.Revision,ref.ID,ref.Revision,gen,r.Mode,r.AllowExternal,r.Discovery,r.FixtureID,r.AllowBillable,r.TestProfile.ID,r.TestProfile.Revision).Scan(&id)
		if err!=nil{return err}
		for _,dep:=range deps{
			if _,err:=tx.Exec(ctx,"INSERT INTO ai_registry_test_dependencies(test_id,kind,resource_id,revision) VALUES($1,$2,$3,$4)",id,dep.Kind,dep.Ref.ID,dep.Ref.Revision);err!=nil{return err}
		}
		out,err=readAITest(tx.QueryRow(ctx,testSelect+" WHERE t.id=$1",id))
		created=err==nil
		return err
	})
	if err!=nil{return airegistry.TestRecord{},false,mapErr(err)}
	return out,created,nil
}

func(s *AIRegistryTestStore) GetTest(ctx context.Context,id int64)(airegistry.TestRecord,error){
	if id<=0{return airegistry.TestRecord{},airegistry.ErrInvalidDraft}
	return readAITest(s.pool.QueryRow(ctx,testSelect+" WHERE t.id=$1",id))
}

func(s *AIRegistryTestStore) ListTests(ctx context.Context,before int64,limit int)(airegistry.TestPage,error){
	if before<0||limit<1||limit>100{return airegistry.TestPage{},airegistry.ErrInvalidDraft}
	rows,err:=s.pool.Query(ctx,testSelect+" WHERE ($1::bigint=0 OR t.id<$1) ORDER BY t.id DESC LIMIT $2",before,limit+1)
	if err!=nil{return airegistry.TestPage{},err}
	defer rows.Close()
	out:=airegistry.TestPage{Items:make([]airegistry.TestRecord,0,limit)}
	for rows.Next(){
		t,err:=readAITest(rows);if err!=nil{return airegistry.TestPage{},err}
		if len(out.Items)==limit{out.NextBefore=out.Items[limit-1].ID;break}
		out.Items=append(out.Items,t)
	}
	if err:=rows.Err();err!=nil{return airegistry.TestPage{},err}
	return out,nil
}

func(s *AIRegistryTestStore) CancelTest(ctx context.Context,id int64)(airegistry.TestRecord,error){
	if id<=0{return airegistry.TestRecord{},airegistry.ErrInvalidDraft}
	_,err:=s.pool.Exec(ctx,"UPDATE ai_registry_tests SET status='canceled',code='canceled',lease_id=NULL,lease_until=NULL,finished_at=now() WHERE id=$1 AND status IN ('queued','running')",id)
	if err!=nil{return airegistry.TestRecord{},err}
	return s.GetTest(ctx,id)
}

func(s *AIRegistryTestStore) ClaimTest(ctx context.Context)(airegistry.TestRecord,bool,error){
	var out airegistry.TestRecord
	found:=false
	err:=pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.ReadCommitted},func(tx pgx.Tx)error{
		if err:=lockAITests(ctx,tx);err!=nil{return err}
		// Never requeue a claimed operation after process failure. Even a
		// metadata probe may already have reached the provider.
		if _,err:=tx.Exec(ctx,"UPDATE ai_registry_tests SET status='inconclusive',code='interrupted',lease_id=NULL,lease_until=NULL,finished_at=now() WHERE status='running' AND lease_until<=now()");err!=nil{return err}
		var running int
		if err:=tx.QueryRow(ctx,"SELECT count(*) FROM ai_registry_tests WHERE status='running'").Scan(&running);err!=nil{return err}
		if running>=2{return nil}
		var id int64
		err:=tx.QueryRow(ctx,"SELECT id FROM ai_registry_tests WHERE status='queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED").Scan(&id)
		if errors.Is(err,pgx.ErrNoRows){return nil}
		if err!=nil{return err}
		if _,err:=tx.Exec(ctx,"UPDATE ai_registry_tests SET status='running',started_at=now(),lease_id=gen_random_uuid(),lease_until=now()+interval '120 seconds' WHERE id=$1",id);err!=nil{return err}
		out,err=readAITest(tx.QueryRow(ctx,testSelect+" WHERE t.id=$1",id))
		found=err==nil
		return err
	})
	if err!=nil{return airegistry.TestRecord{},false,mapErr(err)}
	return out,found,nil
}

func(s *AIRegistryTestStore) CheckTestRunning(ctx context.Context,id int64,lease string)error{
	var ok bool
	err:=s.pool.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM ai_registry_tests WHERE id=$1 AND status='running' AND lease_id::text=$2 AND lease_until>now())",id,lease).Scan(&ok)
	if err!=nil{return err}
	if !ok{return airegistry.ErrTestNotRunning}
	return nil
}

var testResultCode=regexp.MustCompile("^[a-z0-9_]{1,64}$")
var testModelName=regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")

func(s *AIRegistryTestStore) FinishTest(ctx context.Context,id int64,lease string,result airegistry.TestResult)error{
	if (result.Status!="passed"&&result.Status!="failed"&&result.Status!="inconclusive")||
		!testResultCode.MatchString(result.Code)||len(result.Models)>100{return airegistry.ErrInvalidDraft}
	for _,m:=range result.Models{if !testModelName.MatchString(m){return airegistry.ErrInvalidDraft}}
	tag,err:=s.pool.Exec(ctx,"UPDATE ai_registry_tests SET status=$3,code=$4,models=$5,finished_at=now(),lease_id=NULL,lease_until=NULL WHERE id=$1 AND lease_id::text=$2 AND status='running' AND lease_until>now() AND (discovery OR $5::text[] IS NULL)",id,lease,result.Status,result.Code,result.Models)
	if err!=nil{return err}
	if tag.RowsAffected()!=1{return airegistry.ErrTestNotRunning}
	return nil
}

// Retain terminal metadata for 30 days (idempotency replay shares this
// window). No billable tests or ambiguous budget reservations are pruned
// by this repository.
func(s *AIRegistryTestStore) PruneTests(ctx context.Context)error{
	_,err:=s.pool.Exec(ctx,"DELETE FROM ai_registry_tests WHERE id IN (SELECT id FROM ai_registry_tests WHERE finished_at<now()-interval '30 days' ORDER BY id LIMIT 100)")
	return err
}
