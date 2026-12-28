package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

type diagnosticCoreStub struct{ graph federation.RuntimeContext }
func(s diagnosticCoreStub)ReadRuntimeContext(context.Context,int64,int64,secrets.Secret)(federation.RuntimeContext,error){return s.graph,nil}
type diagnosticMetadataStub struct{ exists bool }
func(s diagnosticMetadataStub)ReadMetadata(context.Context,string)(securityclient.SecretMetadata,error){
	var m securityclient.SecretMetadata
	if !s.exists{return m,federation.ErrSecretVersionMissing}
	// Exact version is required; current version alone is not evidence.
	if err:=json.Unmarshal([]byte(`{"current_version":4,"versions":[{"version":3,"destroyed":false,"deleted":false},{"version":4,"destroyed":false,"deleted":false}]}`),&m);err!=nil{return m,err}
	return m,nil
}
type diagnosticStoreStub struct{ budget string }
func(s diagnosticStoreStub)BudgetPresence(context.Context,int64)(string,error){return s.budget,nil}
func(s diagnosticStoreStub)Observe(context.Context,string,federation.RuntimeContext)(federation.RuntimeObservation,error){return federation.RuntimeObservation{State:"not_observed"},nil}

func TestDiagnosticsAreRevisionScopedAndDoNotCreateInference(t *testing.T){
	snap:=directMaterializationFixture()
	g:=federation.RuntimeContext{SchemaVersion:1,ResourceID:snap.CoreResourceID,RevisionID:snap.CoreRevisionID,Kind:"profile",
		Revisions:snap.Snapshot.Revisions,EffectiveBindings:snap.Snapshot.EffectiveBindings}
	for i:=range g.Revisions{
		r:=&g.Revisions[i]
		if r.Kind=="model"{
			var settings map[string]any
			if err:=json.Unmarshal(r.Settings,&settings);err!=nil{t.Fatal(err)}
			settings["pricing"]=map[string]any{"input_per_1m_usd":0.1,"output_per_1m_usd":0.2,"image_per_1m_usd":0.3,"provenance":"fixture"}
			r.Settings,_=json.Marshal(settings)
		}
	}
	policy,err:=aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS:true})
	if err!=nil{t.Fatal(err)}
	d:=NewCoreDiagnostics(diagnosticCoreStub{g},diagnosticMetadataStub{true},diagnosticStoreStub{"configured"},policy)
	result,err:=d.Check(context.Background(),"fixture",3,30,secrets.New("synthetic"),false)
	if err!=nil||result.Adapter!="compatible"||result.Credential!="metadata_available"||result.TransportProbe!="not_probed"||result.Observation.State!="not_observed"{
		t.Fatalf("unexpected diagnostic %+v %v",result,err)
	}
	raw,_:=json.Marshal(result)
	for _,forbidden:=range []string{"security:demo","openrouter.example.invalid","synthetic","qwen/demo"}{
		if strings.Contains(string(raw),forbidden){t.Fatal("diagnostic leaked private setting")}
	}
	if _,err=d.Check(context.Background(),"fixture",3,31,secrets.New("synthetic"),false);!errors.Is(err,federation.ErrInvalidSnapshot){t.Fatalf("wrong revision: %v",err)}
	if _,err=d.Check(context.Background(),"fixture",3,30,secrets.New("synthetic"),true);!errors.Is(err,federation.ErrForbidden){t.Fatalf("profile probe: %v",err)}
	d.metadata=diagnosticMetadataStub{false}
	result,err=d.Check(context.Background(),"fixture",3,30,secrets.New("synthetic"),false)
	if err!=nil||result.Credential!="missing"{t.Fatalf("missing credential: %+v %v",result,err)}
}

func TestDiagnosticTransportRequiresExactOperatorDestination(t *testing.T){
	// Local synthetic socket only. No HTTP bytes or credentials are sent.
	listener,err:=net.Listen("tcp","127.0.0.1:0")
	if err!=nil{t.Fatal(err)}
	defer listener.Close()
	endpoint:="http://"+listener.Addr().String()
	policy,err:=aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS:true,
		ApprovedPrivate:[]aiendpoint.Rule{{BaseURL:endpoint,PrivateIPs:[]netip.Addr{netip.MustParseAddr("127.0.0.1")},AllowUnauthenticated:true}}})
	if err!=nil{t.Fatal(err)}
	d:=NewCoreDiagnostics(nil,nil,nil,policy)
	if got:=d.probe(context.Background(),map[string]any{"endpoint":"https://example.invalid"});got!="not_operator_approved"{t.Fatal(got)}
	if got:=d.probe(context.Background(),map[string]any{"endpoint":endpoint,"tls_policy_ref":"fixture"});got!="custom_tls_not_probed"{t.Fatal(got)}
	if got:=d.probe(context.Background(),map[string]any{"endpoint":endpoint});got!="tcp_reachable"{t.Fatal(got)}
	if got:=d.probe(context.Background(),map[string]any{"endpoint":endpoint});got!="rate_limited"{t.Fatal(got)}
}
