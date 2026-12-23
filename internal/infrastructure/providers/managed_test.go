package providers

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

func TestManagedProbeAndDispatchGuard(t *testing.T){
	var calls atomic.Int32
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		calls.Add(1)
		if r.Method!="GET"||r.URL.Path!="/v1/models"{t.Error("unexpected request")}
		w.Header().Set("Content-Type","application/json")
		_,_=w.Write([]byte(`{"data":[{"id":"fixture-model"}]}`))
	}))
	defer server.Close()
	u,_:=url.Parse(server.URL)
	host,_,err:=net.SplitHostPort(u.Host)
	if err!=nil{t.Fatal(err)}
	p,err:=aiendpoint.New([]aiendpoint.Rule{{BaseURL:server.URL+"/v1",PrivateIPs:[]netip.Addr{netip.MustParseAddr(host)},AllowUnauthenticated:true}})
	if err!=nil{t.Fatal(err)}
	m:=ManagedConnection{Ref:airegistry.Ref{ID:"test",Revision:1},Definition:airegistry.ConnectionDraft{Dialect:"openai_compatible",Target:"custom",BaseURL:server.URL+"/v1",Auth:"none",Billing:"free",BudgetAccount:"test"}}
	var blocked atomic.Bool
	check:=func(context.Context)error{if blocked.Load(){return errors.New("revoked")};return nil}
	c,err:=NewManagedClient(m,p,secrets.Secret{},1,true,check)
	if err!=nil{t.Fatal(err)}
	defer c.CloseIdleConnections()
	if out:=c.ProbeModels(context.Background());out.Status!="passed"||len(out.Models)!=1||out.Models[0]!="fixture-model"{t.Fatalf("probe %+v",out)}
	blocked.Store(true)
	if out:=c.ProbeModels(context.Background());out.Code!="dispatch_blocked"{t.Fatalf("blocked probe %+v",out)}
	blocked.Store(false)
	if _,err:=c.postJSON(context.Background(),c.conn.Paths.Chat,map[string]string{"model":"fixture-model"});err==nil{t.Fatal("probe-only client sent inference")}
	if calls.Load()!=1{t.Fatalf("provider calls=%d want 1",calls.Load())}
}
