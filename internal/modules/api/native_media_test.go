package api

import (
    "context"
    "encoding/json"
    "net/http"
    "strings"
    "testing"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type nativeSourceStub struct{
    source federation.NativeMediaSource
    calls int
}
func(s *nativeSourceStub)ReadNativeMediaSource(_ context.Context,id int64,token secrets.Secret)(federation.NativeMediaSource,error){
    s.calls++
    if id!=s.source.PostID||token.Reveal()!="read-core"{return federation.NativeMediaSource{},federation.ErrRevisionOrResourceNotFound}
    return s.source,nil
}

type nativeLinksStub struct{ calls int; linked bool }
func(s *nativeLinksStub)ResolveNativeMedia(_ context.Context,owner string,src federation.NativeMediaSource,create bool)(federation.NativeMediaLink,bool,error){
    s.calls++
    expected,_:=federation.SubjectKey("https://security.invalid/realms/booeluo","alice")
    if owner!=expected{ return federation.NativeMediaLink{},false,federation.ErrForbidden }
    if !s.linked&&!create{return federation.NativeMediaLink{},false,federation.ErrNativeMediaUnlinked}
    created:=!s.linked
    s.linked=true
    return federation.NativeMediaLink{AssetID:"22222222-2222-4222-8222-222222222222",AssetRevision:1,Generation:1,Source:src,State:"linked",Reason:"native_worker_read_pending"},created,nil
}

func TestNativeMediaLinkRequiresMatchingHumanAuthorities(t *testing.T){
    const issuer="https://security.invalid/realms/booeluo"
    h:=newHarness(t,func(o *Options){
        o.AuthMode=federation.AuthModeIntegrated
        o.Principals=nil
        o.TokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
            v:=federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"backend-api"}
            switch raw{
            case "write-backend":v.Scopes=[]string{"backend.jobs.write"}
            case "read-backend":v.Scopes=[]string{"backend.jobs.read"}
            default:return federation.VerifiedToken{},federation.ErrInvalidToken
            }
            return v,nil
        }}
        o.CoreTokenVerifier=stubTokenVerifier{fn:func(_ context.Context,raw string)(federation.VerifiedToken,error){
            v:=federation.VerifiedToken{Issuer:issuer,Subject:"alice",Audience:"core-api",Scopes:[]string{"core.library.read"}}
            switch raw{
            case "read-core":
            case "other":v.Subject="bob"
            case "no-read":v.Scopes=[]string{"core.registry.use"}
            default:return federation.VerifiedToken{},federation.ErrInvalidToken
            }
            return v,nil
        }}
    })
    source:=&nativeSourceStub{source:federation.NativeMediaSource{SchemaVersion:1,PostID:42,
        IngestionID:"11111111-1111-4111-8111-111111111111",MediaRevision:1,
        SHA256:strings.Repeat("a",64),MD5:strings.Repeat("b",32),FileSize:123,ContentType:"image/png",
        VerifiedAt:time.Date(2026,12,28,0,0,0,0,time.UTC)}}
    links:=&nativeLinksStub{}
    h.srv.st.NativeMediaSource=source
    h.srv.st.NativeMediaLinks=links
    path:="/v1/core/posts/42/asset-link"
    for _,tc:=range []struct{method,backend,core,path,body string;status int}{
        {"POST","read-backend","read-core",path,"",403},
        {"POST","write-backend","other",path,"",403},
        {"POST","write-backend","no-read",path,"",403},
        {"POST","write-backend","",path,"",401},
        {"POST","write-backend","read-core",path,`{"sha256":"caller"}`,400},
        {"GET","read-backend","read-core",path+"?post_id=43","",400},
    }{
        res:=h.do(tc.method,tc.path,tc.backend,tc.body,map[string]string{"X-Core-Delegation-Token":tc.core})
        if res.Code!=tc.status{t.Fatalf("%+v: status %d body %s",tc,res.Code,res.Body)}
        if source.calls!=0||links.calls!=0{t.Fatal("rejected request reached native source/store")}
    }
    headers:=map[string]string{"X-Core-Delegation-Token":"read-core"}
    r:=h.do("GET",path,"read-backend","",headers)
    var v federation.NativeMediaLink
    if r.Code!=200||json.Unmarshal(r.Body.Bytes(),&v)!=nil||v.State!="unlinked"||v.AssetID!=""||v.AnalysisReady{t.Fatalf("unlinked: %d %s",r.Code,r.Body)}
    r=h.do("POST",path,"write-backend","",headers)
    if r.Code!=201{t.Fatalf("new link: %d %s",r.Code,r.Body)}
    r=h.do("POST",path,"write-backend","",headers)
    if r.Code!=200{t.Fatalf("replay: %d %s",r.Code,r.Body)}
    v=federation.NativeMediaLink{}
    r=h.do("GET",path,"read-backend","",headers)
    if r.Code!=200||json.Unmarshal(r.Body.Bytes(),&v)!=nil||v.State!="linked"||v.AssetID==""||v.AnalysisReady{t.Fatalf("linked: %d %s",r.Code,r.Body)}
}
