package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

type coreTestLedger struct { *fakeLedger; account string }
func (l coreTestLedger) CapacityAccount() string { return l.account }
func (l coreTestLedger) Status(ctx context.Context)(budget.Status,error){
	s,err:=l.fakeLedger.Status(ctx)
	s.Account,s.MaxConcurrentPaid=l.account,1
	return s,err
}
type coreTestTransport func(*http.Request)(*http.Response,error)
func(f coreTestTransport)RoundTrip(r *http.Request)(*http.Response,error){return f(r)}

func TestCoreBudgetDispatchRequiresBothTransferAndNativePermit(t *testing.T){
	ctx:=context.Background()
	snap:=directMaterializationFixture()
	snap.Snapshot.Revisions[2].Settings=json.RawMessage(`{"model_code":"google/demo","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":2,"routing":{"only":["google-ai-studio"]},"pricing":{"input_per_1m_usd":0.2,"image_per_1m_usd":0.45,"currency":"USD","provenance":"synthetic-review"}}`)
	hits:=0
	client:=&http.Client{Transport:coreTestTransport(func(r *http.Request)(*http.Response,error){
		hits++
		if r.Method!="POST"||!strings.HasSuffix(r.URL.Path,"/embeddings"){t.Fatalf("unexpected request %s %s",r.Method,r.URL)}
		return &http.Response{StatusCode:200,Header:http.Header{"Content-Type":[]string{"application/json"}},Body:io.NopCloser(strings.NewReader(`{"id":"synthetic","model":"google/demo","data":[{"index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":10,"cost":0.0001}}`))},nil
	})}
	b,err:=ResolveSnapshotBinding(snap,"embedding",map[string]federation.SecretMaterial{"security:demo":{Version:3,Value:secrets.New("synthetic")}},client,nil)
	if err!=nil{t.Fatal(err)}
	policy,err:=aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS:true})
	if err!=nil{t.Fatal(err)}
	if err:=BindCoreBudget(ctx,b,policy,Deps{});err==nil{t.Fatal("missing budget authority accepted")}
	ledger:=coreTestLedger{fakeLedger:newFakeLedger("1.00"),account:"core-conn-1"}
	rec:=&fakeRecorder{}
	deps:=Deps{Ledger:func(id string)(budget.Ledger,error){if id!=ledger.account{return nil,errors.New("wrong account")};return ledger,nil},Recorder:rec}
	if err:=BindCoreBudget(ctx,b,policy,deps);err!=nil{t.Fatal(err)}
	if b.Guard.Billing!=budget.BillingReported{t.Fatal("OpenRouter reported cost contract lost")}
	ad,_,err:=BuildCoreEmbeddingAdapter(b,2)
	if err!=nil{t.Fatal(err)}
	input:=provider.EmbedRequest{Items:[]provider.EmbedItem{{Text:"synthetic fixture"}}}
	if _,err:=ad.Embed(ctx,input);err==nil||hits!=0{t.Fatal("unguarded request sent")}
	approvals:=transfer.Static{"asset":false}
	spec:=providerstep.CallSpec{Capability:jobs.CapabilityEmbedding,RequestClass:"embedding.text",Profile:b.Profile,EstimatedUSD:"0.001",
		Purpose:"synthetic fixture",Price:"synthetic-review",Bounds:"dimensions=2",Transfer:approvals,AssetIDs:[]string{"asset"}}
	call:=func(c context.Context)(provider.CallInfo,json.RawMessage,error){
		_,err:=ad.Embed(c,input)
		return provider.CallInfo{HTTPStatus:200,Usage:provider.Usage{Cost:"0.0001"}},nil,err
	}
	if _,err:=b.Guard.Run(ctx,spec,call);err==nil||hits!=0{t.Fatal("unapproved transfer sent")}
	approvals["asset"]=true
	if _,err:=b.Guard.Run(ctx,spec,call);err!=nil||hits!=1{t.Fatalf("approved reserved request failed: %v; hits=%d",err,hits)}
	if _,err:=b.Guard.Run(ctx,spec,func(c context.Context)(provider.CallInfo,json.RawMessage,error){
		if _,err:=ad.Embed(c,input);err!=nil{return provider.CallInfo{},nil,err}
		if _,err:=ad.Embed(c,input);err==nil{t.Fatal("single-use permit reused")}
		return provider.CallInfo{HTTPStatus:200,Usage:provider.Usage{Cost:"0.0001"}},nil,nil
	});err!=nil||hits!=2{t.Fatalf("permit test failed: %v; hits=%d",err,hits)}
}

func TestCoreBudgetRejectsUnimplementedDailyAndMissingPrices(t *testing.T){
	b:=&ResolvedBinding{Role:"embedding",Profile:jobs.Profile{Capability:jobs.CapabilityEmbedding}}
	if err:=validateCorePrice(b,map[string]any{});err==nil{t.Fatal("missing price accepted")}
}
