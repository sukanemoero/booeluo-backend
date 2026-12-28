package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)
func TestCoreRuntimeDiagnosticsMatchingHumanScopes(t *testing.T){
	const issuer="https://security.invalid/realms/booeluo"
	h:=newHarness(t,func(o *Options){
		o.AuthMode=federation.AuthModeIntegrated
		o.Principals=nil
		o.TokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
			v:=federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"backend-api"}
			switch raw{case "reader":v.Scopes=[]string{"backend.jobs.read"};case "writer":v.Scopes=[]string{"backend.jobs.write"};default:return federation.VerifiedToken{},federation.ErrInvalidToken}
			return v,nil
		}}
		o.CoreTokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
			v:=federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"core-api",Scopes:[]string{"core.registry.use"}}
			switch raw{case "use":case "view":v.Scopes=[]string{"core.registry.read"};case "other":v.Subject="bob";default:return federation.VerifiedToken{},federation.ErrInvalidToken}
			return v,nil
		}}
	})
	calls:=0
	h.srv.st.CoreRuntimeStatus=func(_ context.Context,owner string,res,rev int64,token secrets.Secret,probe bool)(federation.RuntimeStatus,error){
		calls++
		expected,_:=federation.SubjectKey(issuer,"alice")
		if owner!=expected||res!=7||rev!=9||token.Reveal()!="use"{t.Fatal("wrong authority")}
		return federation.RuntimeStatus{ResourceID:res,RevisionID:rev,Kind:"connection",TransportProbe:"not_probed"},nil
	}
	root:="/v1/core/resources/7/revisions/9/"
	for _,tc:=range []struct{method,path,backend,core,body string;status int}{
		{"GET",root+"runtime-status","reader","view","",403},
		{"GET",root+"runtime-status","reader","other","",403},
		{"GET",root+"runtime-status","reader","","",401},
		{"POST",root+"runtime-probe","reader","use","",403},
		{"POST",root+"runtime-probe","writer","use",`{"endpoint":"attacker"}`,400},
		{"GET",root+"runtime-status?url=attacker","reader","use","",400},
	}{
		r:=h.do(tc.method,tc.path,tc.backend,tc.body,map[string]string{"X-Core-Delegation-Token":tc.core})
		if r.Code!=tc.status{t.Fatalf("%+v: %d %s",tc,r.Code,r.Body)}
		if calls!=0{t.Fatal("rejected diagnostic reached authority")}
	}
	for _,tc:=range []struct{method,path,token string}{{"GET",root+"runtime-status","reader"},{"POST",root+"runtime-probe","writer"}}{
		r:=h.do(tc.method,tc.path,tc.token,"",map[string]string{"X-Core-Delegation-Token":"use"})
		if r.Code!=http.StatusOK{t.Fatalf("allowed: %d %s",r.Code,r.Body)}
	}
	if calls!=2{t.Fatalf("calls=%d",calls)}
}
