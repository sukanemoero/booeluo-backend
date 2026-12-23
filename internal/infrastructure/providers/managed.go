package providers

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

var ErrManagedDispatch = errors.New("managed_provider_dispatch_blocked")

// ManagedConnection is built by a trusted configuration service from one
// exact draft/registered connection definition. It cannot override paths,
// headers, file references, TLS verification or proxies.
type ManagedConnection struct {
	Ref airegistry.Ref
	Definition airegistry.ConnectionDraft
	Capabilities []Capability
}

func (m ManagedConnection) connection(policy aiendpoint.Policy) (Connection,aiendpoint.Endpoint,error) {
	d:=m.Definition
	if !m.Ref.Valid()||!airegistry.ValidID(airegistry.Connections,m.Ref.ID)||
		(airegistry.Definition{Connection:&d}).Validate(airegistry.Connections)!=nil {
		return Connection{},aiendpoint.Endpoint{},airegistry.ErrInvalidDraft
	}
	endpoint,err:=policy.Approve(d.BaseURL)
	if err!=nil||(d.Auth=="none"&&!endpoint.AllowsUnauthenticated())||(d.Auth=="api_key"&&!endpoint.TLS()){
		return Connection{},aiendpoint.Endpoint{},aiendpoint.ErrNotAllowed
	}
	c:=Connection{Name:m.Ref.ID,Dialect:Dialect(d.Dialect),Target:d.Target,BaseURL:endpoint.BaseURL(),
		AllowLoopbackHTTP:!endpoint.TLS(),Capabilities:append([]Capability{},m.Capabilities...),
		ConnectTimeout:time.Duration(d.ConnectTimeoutMS)*time.Millisecond,RequestTimeout:time.Duration(d.RequestTimeoutMS)*time.Millisecond,
		MaxRequestBytes:d.MaxRequestBytes,MaxResponseBytes:d.MaxResponseBytes}
	c=c.withDefaults()
	if err:=c.validate(false);err!=nil{return Connection{},aiendpoint.Endpoint{},airegistry.ErrInvalidDraft}
	return c,endpoint,nil
}

// ManagedPlanClient provides the existing capability adapters with a
// static validation client, with no transport allocation or secret read.
func NewManagedPlanClient(m ManagedConnection,policy aiendpoint.Policy)(*Client,error){
	c,_,err:=m.connection(policy)
	if err!=nil{return nil,err}
	return validationClient(c),nil
}

// ManagedSendCheck runs immediately before an outbound request. It must
// enforce the current kill switch, destination/credential generation and
// the calling operation's transfer/admission authorization. Billable
// inference additionally requires the existing budget gate around the call.
type ManagedSendCheck func(context.Context) error

type managedTransport struct {
	transport *http.Transport
	check ManagedSendCheck
	paths map[string]bool
	probeOnly bool
}

func (t *managedTransport) RoundTrip(r *http.Request)(*http.Response,error){
	if !t.paths[r.Method+" "+r.URL.String()]||(t.probeOnly&&r.Method!=http.MethodGet){
		return nil,ErrManagedDispatch
	}
	if err:=t.check(r.Context());err!=nil{return nil,ErrManagedDispatch}
	return t.transport.RoundTrip(r)
}

func (t *managedTransport) CloseIdleConnections(){t.transport.CloseIdleConnections()}

// NewManagedClient allocates one bounded connection transport. It is not
// called by Save or registration. probeOnly refuses all inference POSTs;
// callers must not enable inference until their budget/transfer guards
// are wired. The send check is mandatory even for unauthenticated local
// endpoints. Its decision is at the dispatch boundary, not a guarantee
// that an already admitted network request can be recalled.
func NewManagedClient(m ManagedConnection,policy aiendpoint.Policy,key secrets.Secret,maxConnections int,probeOnly bool,check ManagedSendCheck)(*Client,error){
	c,e,err:=m.connection(policy)
	if err!=nil{return nil,err}
	if check==nil||maxConnections<1||maxConnections>16{return nil,ErrManagedDispatch}
	if (m.Definition.Auth=="api_key"&&key.Empty())||(m.Definition.Auth=="none"&&!key.Empty()){
		return nil,airegistry.ErrCredentialMissing
	}
	if !key.Empty(){
		value:=key.Reveal()
		if len(value)>secrets.MaxLineBytes{return nil,airegistry.ErrCredentialInvalid}
		for i:=0;i<len(value);i++{if value[i]<0x21||value[i]>0x7e{return nil,airegistry.ErrCredentialInvalid}}
	}
	tr:=&http.Transport{
		DialContext:e.DialContext(c.ConnectTimeout),
		TLSClientConfig:&tls.Config{MinVersion:tls.VersionTLS12},
		TLSHandshakeTimeout:c.ConnectTimeout,
		ResponseHeaderTimeout:c.RequestTimeout,
		MaxConnsPerHost:maxConnections,
		MaxIdleConns:maxConnections,
		MaxIdleConnsPerHost:maxConnections,
		IdleConnTimeout:90*time.Second,
		ForceAttemptHTTP2:true,
		MaxResponseHeaderBytes:64<<10,
	}
	paths:=map[string]bool{}
	for _,rel:=range []string{c.Paths.Chat,c.Paths.Embeddings,c.Paths.Rerank,"models"}{
		u,err:=c.endpoint(rel)
		if err!=nil{return nil,airegistry.ErrInvalidDraft}
		method:=http.MethodPost
		if rel=="models"{method=http.MethodGet}
		paths[method+" "+u]=true
	}
	httpClient:=&http.Client{Transport:&managedTransport{transport:tr,check:check,paths:paths,probeOnly:probeOnly},
		Timeout:c.RequestTimeout,CheckRedirect:func(*http.Request,[]*http.Request)error{return errRedirect}}
	return &Client{conn:c,http:httpClient,key:key,now:time.Now,managed:true},nil
}

// CloseIdleConnections permits a bounded runtime pool to evict an idle
// connection. In-flight ownership is the pool's responsibility.
func(c *Client) CloseIdleConnections(){
	if c!=nil&&c.http!=nil{c.http.CloseIdleConnections()}
}

type ModelProbe struct {
	Status string
	Code string
	Models []string
}

var managedModelID=regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")

// ProbeModels uses only the fixed, bounded, non-inference GET /models
// contract of supported dialects. Unsupported metadata is inconclusive,
// never a reason to send a surprise paid inference request. Returned
// models are candidates, not verified capabilities.
func(c *Client) ProbeModels(ctx context.Context)ModelProbe{
	if c==nil||!c.managed||c.planOnly{return ModelProbe{Status:"failed",Code:"configuration_unavailable"}}
	u,err:=c.conn.endpoint("models")
	if err!=nil{return ModelProbe{Status:"failed",Code:"endpoint_invalid"}}
	req,err:=http.NewRequestWithContext(ctx,http.MethodGet,u,nil)
	if err!=nil{return ModelProbe{Status:"failed",Code:"endpoint_invalid"}}
	req.Header.Set("Accept","application/json")
	if !c.key.Empty(){req.Header.Set("Authorization","Bearer "+c.key.Reveal())}
	resp,err:=c.http.Do(req)
	if err!=nil{
		switch{
		case errors.Is(err,ErrManagedDispatch):return ModelProbe{Status:"failed",Code:"dispatch_blocked"}
		case errors.Is(err,errRedirect):return ModelProbe{Status:"failed",Code:"redirect_refused"}
		case ctx.Err()!=nil:return ModelProbe{Status:"inconclusive",Code:"timeout_or_canceled"}
		default:return ModelProbe{Status:"failed",Code:"provider_unreachable"}
		}
	}
	defer resp.Body.Close()
	switch resp.StatusCode{
	case http.StatusOK:
	case http.StatusUnauthorized,http.StatusForbidden:return ModelProbe{Status:"failed",Code:"authentication_failed"}
	case http.StatusNotFound,http.StatusMethodNotAllowed,http.StatusNotImplemented:return ModelProbe{Status:"inconclusive",Code:"probe_unsupported"}
	case http.StatusTooManyRequests:return ModelProbe{Status:"inconclusive",Code:"provider_rate_limited"}
	default:return ModelProbe{Status:"failed",Code:"provider_error"}
	}
	const limit=1<<20
	raw,err:=io.ReadAll(io.LimitReader(resp.Body,limit+1))
	if err!=nil||len(raw)>limit{return ModelProbe{Status:"inconclusive",Code:"probe_response_unavailable"}}
	var result struct{Data *[]struct{ID string `json:"id"`} `json:"data"`}
	if err:=json.Unmarshal(raw,&result);err!=nil||result.Data==nil{return ModelProbe{Status:"inconclusive",Code:"probe_contract_unsupported"}}
	seen:=map[string]bool{}
	models:=make([]string,0,min(len(*result.Data),100))
	for _,m:=range *result.Data{
		if !managedModelID.MatchString(m.ID){return ModelProbe{Status:"inconclusive",Code:"probe_contract_unsupported"}}
		if seen[m.ID]{continue}
		if len(models)==100{return ModelProbe{Status:"inconclusive",Code:"probe_catalog_too_large"}}
		seen[m.ID]=true
		models=append(models,m.ID)
	}
	return ModelProbe{Status:"passed",Code:"metadata_available",Models:models}
}
