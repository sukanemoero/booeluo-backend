package coreclient

import (
    "context"
    "encoding/json"
    "errors"
    "net/http"
    "net/http/httptest"
    "strings"
    "sync/atomic"
    "testing"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func TestNativeMediaSourceExactBoundedDescriptor(t *testing.T){
    src:=federation.NativeMediaSource{SchemaVersion:1,PostID:42,IngestionID:"11111111-1111-4111-8111-111111111111",MediaRevision:1,
        SHA256:strings.Repeat("a",64),MD5:strings.Repeat("b",32),FileSize:123,ContentType:"image/png",VerifiedAt:time.Date(2026,12,28,0,0,0,0,time.UTC)}
    raw,_:=json.Marshal(src)
    var mode atomic.Value
    mode.Store("valid")
    var redirected atomic.Int32
    srv:=httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
        if r.URL.Path=="/redirected"{redirected.Add(1);w.WriteHeader(500);return}
        if r.Method!="GET"||r.URL.Path!="/core/v1/posts/42/analysis-source"||r.Header.Get("Authorization")!="Bearer fixture"{t.Error("unexpected request");w.WriteHeader(500);return}
        w.Header().Set("Content-Type","application/json")
        switch mode.Load().(string){
        case "missing":w.WriteHeader(404)
        case "redirect":http.Redirect(w,r,"/redirected",302)
        case "large":_,_=w.Write([]byte(strings.Repeat(" ",maxNativeSourceBytes+1)+string(raw)))
        case "wrong_post":_,_=w.Write([]byte(strings.Replace(string(raw),`"post_id":42`,`"post_id":43`,1)))
        case "extra":_,_=w.Write([]byte(strings.TrimSuffix(string(raw),"}")+`,"original":"not-a-manifest"}`))
        case "trailing":_,_=w.Write([]byte(string(raw)+"{}"))
        default:_,_=w.Write(raw)
        }
    }))
    defer srv.Close()
    c:=&Client{baseURL:srv.URL,client:srv.Client()}
    got,err:=c.ReadNativeMediaSource(context.Background(),42,secrets.New("fixture"))
    if err!=nil||!got.Same(src){t.Fatalf("valid descriptor: %+v %v",got,err)}
    for _,v:=range []string{"redirect","large","wrong_post","extra","trailing","missing"}{
        mode.Store(v)
        _,err:=c.ReadNativeMediaSource(context.Background(),42,secrets.New("fixture"))
        want:=federation.ErrCoreUnavailable
        if v=="missing"{want=federation.ErrRevisionOrResourceNotFound}
        if !errors.Is(err,want){t.Fatalf("%s: %v",v,err)}
    }
    if redirected.Load()!=0{t.Fatal("followed redirect with human credential")}
}
