package api

import (
	"context"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type credentialTestStore struct {
	airegistry.CredentialManager
	calls int
}

func(s *credentialTestStore) SetCredential(_ context.Context,ref airegistry.Ref,expected int64,key secrets.Secret,m airegistry.Mutation)(airegistry.CredentialStatus,error){
	s.calls++
	if key.Reveal()!="synthetic-fixture-key"||m.Actor!="admin"||expected!=0{return airegistry.CredentialStatus{},airegistry.ErrCredentialInvalid}
	return airegistry.CredentialStatus{Connection:ref,Generation:1,Configured:true},nil
}

func TestAICredentialWriteOnly(t *testing.T){
	h:=newHarness(t,nil)
	store:=&credentialTestStore{}
	h.srv.st.AICredentials=store
	url:="/v1/ai/connections/example/credential"
	body:=`{"revision":1,"expected_generation":0,"api_key":"synthetic-fixture-key"}`
	for _,tc:=range []struct{token,body string;status int}{
		{"",body,401},{clientToken,body,403},
		{adminToken,`{"revision":1,"expected_generation":0,"api_key":"one","API_KEY":"two"}`,400},
		{adminToken,`{"revision":1,"api_key":"synthetic-fixture-key"}`,400},
		{adminToken,body,200},
	}{
		rec:=h.do("PUT",url,tc.token,tc.body,nil)
		if rec.Code!=tc.status{t.Fatalf("code=%d want=%d",rec.Code,tc.status)}
		if strings.Contains(rec.Body.String(),"synthetic-fixture-key"){t.Fatal("credential reflected")}
	}
	if store.calls!=1{t.Fatalf("unexpected write count %d",store.calls)}
}
