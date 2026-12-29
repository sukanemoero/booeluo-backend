package aiwire

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

type runtimeContextReader interface{
	ReadRuntimeContext(context.Context,int64,int64,secrets.Secret)(federation.RuntimeContext,error)
}
type runtimeMetadataReader interface{
	ReadMetadata(context.Context,string)(securityclient.SecretMetadata,error)
}
type runtimeStatusStore interface{
	BudgetPresence(context.Context,int64)(string,error)
	Observe(context.Context,string,federation.RuntimeContext)(federation.RuntimeObservation,error)
}
type CoreDiagnostics struct{
	core runtimeContextReader
	metadata runtimeMetadataReader
	store runtimeStatusStore
	policy aiendpoint.DynamicPolicy
	mu sync.Mutex
	nextProbe time.Time
}
func NewCoreDiagnostics(core runtimeContextReader,metadata runtimeMetadataReader,store runtimeStatusStore,policy aiendpoint.DynamicPolicy)*CoreDiagnostics{
	return &CoreDiagnostics{core:core,metadata:metadata,store:store,policy:policy}
}

// Static graph validation and read-only authority checks. No provider adapter
// built here has a send-capable client. An explicit Connection probe only
// opens an operator-listed socket, using default system TLS without secrets.
func(d *CoreDiagnostics)Check(ctx context.Context,owner string,resource,revision int64,token secrets.Secret,probe bool)(federation.RuntimeStatus,error){
	var out federation.RuntimeStatus
	ctx,cancel:=context.WithTimeout(ctx,8*time.Second);defer cancel()
	g,err:=d.core.ReadRuntimeContext(ctx,resource,revision,token)
	if err!=nil{return out,err}
	if g.Validate(resource,revision)!=nil{return out,federation.ErrInvalidSnapshot}
	if probe&&g.Kind!="connection"{return out,federation.ErrForbidden}
	out=federation.RuntimeStatus{ResourceID:resource,RevisionID:revision,Kind:g.Kind,Registry:"valid",Adapter:"compatible",
		Destination:"allowed",Credential:"not_required",Budget:"configured",TransportProbe:"not_probed",Observation:federation.RuntimeObservation{State:"unavailable"}}
	// Aggregate conservative states across all pinned dependencies; do not
	// leak which hidden dependency or credential caused a failure.
	credRank:=map[string]int{"not_required":0,"metadata_available":1,"unavailable":2,"unpinned":3,"missing":4}
	budgetRank:=map[string]int{"configured":0,"no_paid_capacity":1,"unavailable":2,"attempts_exhausted":3,"missing":4}
	var connectionSettings map[string]any
	for _,r:=range g.Revisions{
		if r.Kind!="connection"{continue}
		out.ConnectionCount++
		var settings map[string]any
		if json.Unmarshal(r.Settings,&settings)!=nil{return federation.RuntimeStatus{},federation.ErrInvalidSnapshot}
		connectionSettings=settings
		_,dialectErr:=coreDialect(settings)
		authOK := true
		if a, exists := settings["auth"]; exists {
			switch a {
			case "bearer":
			case "none":
				authOK = settings["protocol"] == "http-json"
			case "api_key_header":
				hn, _ := settings["auth_header_name"].(string)
				authOK = settings["protocol"] == "https-json" && settings["dialect"] != "ollama_native" && federation.ValidateAuthHeaderName(hn) == nil
			default:
				authOK = false
			}
		}
		if federation.ValidateRegistryConnection(r)!=nil||settings["enabled"]==false||
			dialectErr!=nil||!authOK{
			out.Adapter="unsupported"
		}
		endpoint,_:=settings["endpoint"].(string)
		scope,_:=settings["endpoint_policy"].(string)
		approved,policyErr:=d.policy.ApproveScoped(endpoint,scope)
		ref,_:=settings["credential_ref"].(string)
		if policyErr!=nil||ref!=""&&!approved.TLS()||ref==""&&!approved.AllowsUnauthenticated(){out.Destination="blocked"}
		credential:="not_required"
		if ref!=""{
			name,refErr:=federation.ParseCredentialRef(ref)
			version:=r.CredentialVersion
			if v,ok:=settings["credential_version"].(float64);ok&&v>0{version=int(v)}
			switch{
			case refErr!=nil:credential="missing"
			case version<1:credential="unpinned"
			case d.metadata==nil:credential="unavailable"
			default:
				meta,e:=d.metadata.ReadMetadata(ctx,name)
				switch{
				case errors.Is(e,federation.ErrSecretVersionMissing):credential="missing"
				case e!=nil:credential="unavailable"
				default:
					credential="missing"
					for _,v:=range meta.Versions{if v.Version==version&&!v.Destroyed&&!v.Deleted{credential="metadata_available";break}}
				}
			}
		}
		if credRank[credential]>credRank[out.Credential]{out.Credential=credential}
		b,e:=d.store.BudgetPresence(ctx,r.ResourceID)
		if e!=nil{b="unavailable"}
		if _,ok:=budgetRank[b];!ok{b="unavailable"}
		if budgetRank[b]>budgetRank[out.Budget]{out.Budget=b}
	}
	// For a Profile/Strategy reuse the real adapter materialization and
	// deployment policy. Standalone Model has no workflow role yet.
	if g.Kind=="model"&&out.Adapter=="compatible"{out.Adapter="role_not_selected"}
	if len(g.EffectiveBindings)>0{
		roles:=map[string]bool{}
		for _,binding:=range g.EffectiveBindings{
			if roles[binding.Role]{out.Adapter="unsupported";continue};roles[binding.Role]=true
			b,e:=resolveRegistryBinding(g,binding.Role,nil,nil,nil,true)
			if e!=nil{out.Adapter="unsupported";continue}
			if _,e=validateCoreBudgetPolicy(b,d.policy,b.CredentialRef!="");e!=nil{out.Adapter="unsupported"}
		}
	}
	if obs,e:=d.store.Observe(ctx,owner,g);e==nil{out.Observation=obs}
	if probe{out.TransportProbe=d.probe(ctx,connectionSettings)}
	out.CheckedAt=time.Now().UTC()
	return out,nil
}

func(d *CoreDiagnostics)probe(ctx context.Context,settings map[string]any)string{
	if settings["enabled"]==false{return "blocked"}
	raw,_:=settings["endpoint"].(string)
	scope,_:=settings["endpoint_policy"].(string)
	if _,err:=d.policy.ApproveScoped(raw,scope);err!=nil{return "blocked"}
	endpoint,err:=d.policy.ApproveProbe(raw)
	if err!=nil{return "not_operator_approved"}
	// Explicitly no credential or mTLS/CA bytes; this is a system trust
	// transport check, not verification of the configured client material.
	if settings["tls_policy_ref"]!=nil||settings["tls_ca_ref"]!=nil||settings["tls_client_cert_ref"]!=nil||settings["tls_client_key_ref"]!=nil{
		return "custom_tls_not_probed"
	}
	d.mu.Lock()
	now:=time.Now()
	if now.Before(d.nextProbe){d.mu.Unlock();return "rate_limited"}
	d.nextProbe=now.Add(5*time.Second)
	d.mu.Unlock()
	u,err:=url.Parse(endpoint.BaseURL())
	if err!=nil{return "blocked"}
	port:=u.Port()
	if port==""{if endpoint.TLS(){port="443"}else{port="80"}}
	if !endpoint.TLS()&&strings.TrimSpace(stringValue(settings["credential_ref"]))!=""{return "blocked"}
	pctx,cancel:=context.WithTimeout(ctx,3*time.Second);defer cancel()
	conn,err:=endpoint.DialContext(3*time.Second)(pctx,"tcp",net.JoinHostPort(u.Hostname(),port))
	if err!=nil{return "unreachable"}
	defer conn.Close()
	if !endpoint.TLS(){return "tcp_reachable"}
	t:=tls.Client(conn,&tls.Config{ServerName:u.Hostname(),MinVersion:tls.VersionTLS12})
	if err:=t.HandshakeContext(pctx);err!=nil{return "system_tls_failed"}
	return "system_tls_reachable"
}
func stringValue(v any)string{s,_:=v.(string);return s}

