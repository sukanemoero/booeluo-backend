package postgres

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func TestIntegrationAIRegistryTestQueue(t *testing.T){
	pool:=migratedPool(t)
	ctx:=testCtx(t)
	if _,err:=pool.Exec(ctx,"INSERT INTO budget_accounts(id,cap_usd,smoke_cap_usd,max_attempts) VALUES('test-probe',0,0,1)");err!=nil{t.Fatal(err)}
	drafts:=NewAIRegistryDraftStore(pool)
	mutation:=airegistry.Mutation{Actor:"admin",RequestID:"test"}
	def:=airegistry.Definition{Connection:&airegistry.ConnectionDraft{Dialect:"openai_compatible",Target:"custom",BaseURL:"https://example.test/v1",Auth:"api_key",Billing:"estimated",BudgetAccount:"test-probe"}}
	if _,err:=drafts.SaveDraft(ctx,airegistry.Connections,"test-probe",0,def,mutation);err!=nil{t.Fatal(err)}
	s:=NewAIRegistryTestStore(pool)
	r:=airegistry.TestRequest{Actor:"admin",Key:"example",Kind:airegistry.Connections,Resource:airegistry.Ref{ID:"test-probe",Revision:1},Mode:"validate"}
	first,created,err:=s.EnqueueTest(ctx,r)
	if err!=nil||!created||first.Status!="queued"{t.Fatalf("enqueue: %+v %v %v",first,created,err)}
	replay,created,err:=s.EnqueueTest(ctx,r)
	if err!=nil||created||replay.ID!=first.ID{t.Fatalf("replay: %+v %v %v",replay,created,err)}
	conflict:=r;conflict.Mode="probe";conflict.AllowExternal=true
	if _,_,err:=s.EnqueueTest(ctx,conflict);!errors.Is(err,airegistry.ErrConflict){t.Fatalf("conflict: %v",err)}
	if _,err:=drafts.SaveDraft(ctx,airegistry.Connections,"test-probe",1,def,mutation);err!=nil{t.Fatal(err)}
	claim,found,err:=s.ClaimTest(ctx)
	if err!=nil||!found||claim.Resource.Revision!=1||!claim.Stale{t.Fatalf("claim: %+v %v %v",claim,found,err)}
	if _,err:=s.CancelTest(ctx,claim.ID);err!=nil{t.Fatal(err)}
	if err:=s.CheckTestRunning(ctx,claim.ID,claim.Lease);!errors.Is(err,airegistry.ErrTestNotRunning){t.Fatalf("canceled dispatch: %v",err)}
	if err:=s.FinishTest(ctx,claim.ID,claim.Lease,airegistry.TestResult{Status:"passed",Code:"validated"});!errors.Is(err,airegistry.ErrTestNotRunning){t.Fatalf("canceled completion: %v",err)}
}
