package api

import (
    "context"
    "net/http"
    "testing"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func TestNativeSimilarityRequiresBothCoreScopesAndMatchingReader(t *testing.T){
    const issuer="https://security.invalid/realms/booeluo"
    h:=newHarness(t,func(o *Options){
        o.AuthMode=federation.AuthModeIntegrated
        o.Principals=nil
        o.TokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
            if raw!="reader"{return federation.VerifiedToken{},federation.ErrInvalidToken}
            return federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"backend-api",Scopes:[]string{"backend.jobs.read"}},nil
        }}
        o.CoreTokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
            v:=federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"core-api",Scopes:[]string{"core.library.read","core.registry.use"}}
            switch raw{case "both":case "library":v.Scopes=[]string{"core.library.read"};case "use":v.Scopes=[]string{"core.registry.use"};case "foreign":v.Subject="bob";default:return federation.VerifiedToken{},federation.ErrInvalidToken}
            return v,nil
        }}
    })
    calls:=0
    h.srv.st.NativeSimilarity=func(_ context.Context,owner string,id int64,req federation.NativeSimilarityRequest,token secrets.Secret)(federation.NativeSimilarityResult,error){
        calls++
        expected,_:=federation.SubjectKey(issuer,"alice")
        if owner!=expected||id!=7||req.ResourceID!=12||req.RevisionID!=45||req.Role!="semantic"||token.Reveal()!="both"{t.Fatal("wrong authority")}
        return federation.NativeSimilarityResult{OriginPostID:id,ResourceID:req.ResourceID,RevisionID:req.RevisionID,Role:req.Role,Complete:true,Hits:[]federation.NativeSimilarityHit{}},nil
    }
    path:="/v1/core/posts/7/similar"
    body:=`{"core_resource_id":12,"core_revision_id":45,"role":"semantic","top_k":20}`
    for _,token:=range []string{"library","use","foreign"}{
        r:=h.do("POST",path,"reader",body,map[string]string{"X-Core-Delegation-Token":token})
        if r.Code!=http.StatusForbidden||calls!=0{t.Fatalf("token %s: %d %s",token,r.Code,r.Body)}
    }
    r:=h.do("POST",path,"reader",body,map[string]string{"X-Core-Delegation-Token":"both"})
    if r.Code!=http.StatusOK||calls!=1{t.Fatalf("read-only allowed: %d %s",r.Code,r.Body)}
}
