package aiwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"math/big"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// A deterministic, non-private geometric fixture. No file paths, external
// image URLs, library assets or caller-provided content can enter this path.
func managedTestImage(other bool)(provider.Image,error){
	const size=128
	im:=image.NewRGBA(image.Rect(0,0,size,size))
	for y:=0;y<size;y++{for x:=0;x<size;x++{
		c:=color.RGBA{R:235,G:235,B:235,A:255}
		if x>=32&&x<96&&y>=32&&y<96{c=color.RGBA{R:20,G:80,B:200,A:255};if other{c=color.RGBA{R:210,G:70,B:30,A:255}}}
		im.SetRGBA(x,y,c)
	}}
	var b bytes.Buffer
	if err:=png.Encode(&b,im);err!=nil{return provider.Image{},err}
	raw:=b.Bytes()
	return provider.Image{MediaType:provider.MediaPNG,Data:raw,SHA256:sha256.Sum256(raw),Width:size,Height:size},nil
}

type fixtureCall struct{ estimate,upstream,price string; routing json.RawMessage; call budget.Call }
func managedFixtureCall(rt *Runtime,binding string)(fixtureCall,error){
	im,err:=managedTestImage(false);if err!=nil{return fixtureCall{},err}
	makeCall:=func(estimate string,r providers.Routing,price string,call budget.Call)(fixtureCall,error){
		raw,err:=json.Marshal(r);return fixtureCall{estimate:estimate,upstream:r.Upstream(),price:price,routing:raw,call:call},err
	}
	summary:=func(name string,n int)json.RawMessage{b,_:=json.Marshal(map[string]int{name:n});return b}
	switch binding{
	case "vision":
		b:=rt.Vision
		return makeCall(b.Adapter.Estimate(im.Width,im.Height),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Recognize(ctx,provider.VisionRequest{Image:im});return r.Info,summary("tags",len(r.Tags)),e
		})
	case "content_rating":
		b:=rt.ContentRating
		return makeCall(b.Adapter.Estimate(im.Width,im.Height),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Classify(ctx,im);return r.Info,nil,e
		})
	case "regions":
		b:=rt.Regions
		return makeCall(b.Adapter.Estimate(im.Width,im.Height),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Detect(ctx,regions.DetectRequest{Image:&im,Input:content.Transform{SourceWidth:im.Width,SourceHeight:im.Height,ExifOrientation:1,OutputWidth:im.Width,OutputHeight:im.Height},MaxDetections:4});return r.Info,summary("regions",len(r.Detections)),e
		})
	case "compare":
		b:=rt.Compare
		other,e:=managedTestImage(true);if e!=nil{return fixtureCall{},e}
		return makeCall(b.Adapter.Estimate(im.Width,im.Height,other.Width,other.Height),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Compare(ctx,comparison.Request{A:im,B:other});return r.Info,nil,e
		})
	case "embedding","semantic","affective","subject","region_embedding","enriched":
		b:=rt.Embedding
		if b==nil&&len(rt.Representations)==1{b=&rt.Representations[0].EmbeddingBinding}
		if b==nil{return fixtureCall{},airegistry.ErrIncompatible}
		item:=provider.EmbedItem{Text:"A blue square on a light background."}
		if binding=="embedding"||binding=="region_embedding"{item.Text="";item.Image=&im}else if binding=="enriched"{item.Image=&im}
		items:=[]provider.EmbedItem{item}
		return makeCall(b.Adapter.Estimate(items),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Embed(ctx,provider.EmbedRequest{Items:items});return r.Info,summary("dimension",r.Dimension),e
		})
	case "rerank":
		b:=rt.Rerank
		req:=provider.RerankRequest{Query:provider.RerankQuery{Text:"blue square",Origin:provider.QueryText},Candidates:[]provider.RerankCandidate{{ID:"a",Text:"A blue square"},{ID:"b",Text:"A red circle"}},TopN:1}
		return makeCall(b.Adapter.Estimate(req),b.Config.Routing,b.Config.Prices.Snapshot,func(ctx context.Context)(provider.CallInfo,json.RawMessage,error){
			r,e:=b.Adapter.Rerank(ctx,req);return r.Info,summary("ranked",len(r.Ranked)),e
		})
	}
	return fixtureCall{},airegistry.ErrIncompatible
}

// RunManagedInferenceTest executes exactly one guarded inference against
// an exact saved draft. Only its immutable provider profile identity is
// registered for the existing request-log foreign key. No release, job,
// asset, vector, result evidence or writeback is created.
func RunManagedInferenceTest(ctx context.Context,pool *pgxpool.Pool,policy aiendpoint.Policy,d ManagedDefinition,t airegistry.TestRecord,key secrets.Secret,check providers.ManagedSendCheck,deps Deps)airegistry.TestResult{
	result:=func(status,code string)airegistry.TestResult{return airegistry.TestResult{Status:status,Code:code}}
	if check==nil||!t.AllowExternal||t.Mode!="inference"{return result("failed","transfer_not_approved")}
	compiled,err:=CompileManagedProfile(d,policy);if err!=nil{return result("failed","configuration_invalid")}
	profile:=compiled.Profile
	p:=d.Profile.Definition.Profile
	if t.FixtureID!=p.Binding+"-standard-v1"{return result("failed","fixture_incompatible")}
	def:=*d.Connection.Definition.Connection
	endpoint,err:=policy.Approve(def.BaseURL);if err!=nil{return result("failed","endpoint_not_allowed")}
	free:=def.Billing=="free"||budget.IsFree(profile.Model)
	if free&&!endpoint.AllowsFreeBilling(){return result("failed","billing_not_allowed")}
	if !free&&(!t.AllowBillable||p.Prices==nil){return result("failed","billable_not_approved")}
	ref:=airegistry.Ref{ID:d.Connection.ID,Revision:d.Connection.Revision}
	if ref!=t.Connection{return result("failed","configuration_invalid")}
	ledger,err:=deps.Ledger(def.BudgetAccount);if err!=nil{return result("failed","budget_unavailable")}
	gate,err:=budget.NewGate(ledger,budget.PhaseCampaign,deps.Log);if err!=nil{return result("failed","budget_unavailable")}
	guard:=func(ctx context.Context)error{
		if err:=check(ctx);err!=nil{return err}
		if !budget.ConsumeDispatchPermit(ctx,def.BudgetAccount,ref.ID,profile.ID,profile.Model,free){return providers.ErrManagedDispatch}
		return nil
	}
	conn:=providers.ManagedConnection{Ref:ref,Definition:def,Capabilities:providers.ManagedCapabilities(p.Binding)}
	cl,err:=providers.NewManagedClient(conn,policy,key,1,false,guard);if err!=nil{return result("failed","configuration_unavailable")}
	defer cl.CloseIdleConnections()
	live:=&Conn{Spec:providers.ConnectionSpec{Connection:cl.Connection(),Auth:providers.AuthMode(def.Auth),Billing:providers.Billing(def.Billing),BudgetAccount:def.BudgetAccount},Client:cl,Gate:gate,Recorder:deps.Recorder,Loopback:IsLoopbackURL(def.BaseURL)}
	rt,err:=bindManagedProfile(d,policy,live);if err!=nil{return result("failed","configuration_invalid")}
	call,err:=managedFixtureCall(rt,p.Binding);if err!=nil{return result("failed","fixture_incompatible")}
	est,ok:=new(big.Rat).SetString(call.estimate)
	if !ok||est.Sign()<0||(!free&&(est.Sign()==0||est.Cmp(big.NewRat(1,10))>0)){return result("failed","test_estimate_out_of_bounds")}
	if err:=check(ctx);err!=nil{return result("failed","dispatch_blocked")}
	if _,err:=postgres.NewProfileStore(pool).Register(ctx,profile);err!=nil{return result("failed","profile_registration_failed")}
	logical:="ai-test-"+strconv.FormatInt(t.ID,10)
	settled,err:=gate.Execute(ctx,deps.Recorder,budget.Spec{Record:budget.RequestRecord{
		Capability:profile.Capability,RequestClass:"test.inference",Connection:ref.ID,Dialect:def.Dialect,ProfileID:profile.ID,Model:profile.Model,Routing:call.routing,LogicalID:logical,
		EstimatedUSD:call.estimate,InputDigest:sha256.Sum256([]byte(t.FixtureID)),InputSummary:json.RawMessage(`{"synthetic_fixture":true,"max_calls":1}`)},
		Upstream:call.upstream,Purpose:"managed inference test",FixtureRef:t.FixtureID,PriceSnapshot:call.price,Billing:budget.Billing(def.Billing)},call.call)
	if settled.SettleErr!=nil||settled.Status==budget.SettleUnknown{return result("inconclusive","outcome_uncertain")}
	if err!=nil{return result("failed","inference_failed")}
	return result("passed","inference_contract_passed")
}
