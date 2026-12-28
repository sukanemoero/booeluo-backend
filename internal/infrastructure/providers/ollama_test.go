package providers

import (
    "context"
    "encoding/base64"
    "net/http"
    "net/http/httptest"
    "testing"

    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestOllamaNativePayloadAndResult(t *testing.T){
    m:=&mock{t:t,handle:func(w http.ResponseWriter,r *http.Request,body map[string]any){
        switch r.URL.Path{
        case "/api/chat":writeJSON(w,200,map[string]any{"model":"fixture:local","done":true,"done_reason":"stop","message":map[string]any{"role":"assistant","content":goodVision,"thinking":"not returned as content"},"prompt_eval_count":100,"eval_count":50})
        case "/api/embed":writeJSON(w,200,map[string]any{"model":"fixture:embedding","embeddings":[][]float32{{1,0},{0,1}},"prompt_eval_count":6})
        default:t.Errorf("unexpected path %s",r.URL.Path);w.WriteHeader(404)
        }
    }}
    srv:=httptest.NewServer(m);defer srv.Close()
    cl,err:=NewClient(Connection{Name:"ollama",Target:"ollama",Dialect:DialectOllamaNative,BaseURL:srv.URL,AllowLoopbackHTTP:true})
    if err!=nil{t.Fatal(err)}
    top:=0.8
    vis,err:=NewVision(cl,VisionConfig{Model:"fixture:local",MaxTokens:512,Temperature:0.2,TopP:&top})
    if err!=nil{t.Fatal(err)}
    image:=testImage(100,100)
    result,err:=vis.Recognize(context.Background(),provider.VisionRequest{Image:image})
    if err!=nil||result.Caption==""||result.Info.Usage.PromptTokens!=100||result.Info.Usage.TotalTokens!=150||result.Info.Usage.Cost!=""{t.Fatalf("vision: %+v %v",result,err)}
    body,headers,path:=m.last()
    if path!="/api/chat"||headers.Get("Authorization")!=""||body["stream"]!=false||body["think"]!=false||body["response_format"]!=nil||body["provider"]!=nil{t.Fatalf("native chat request: %v",body)}
    opts:=body["options"].(map[string]any)
    if opts["num_predict"]!=float64(512)||opts["temperature"]!=0.2||opts["top_p"]!=0.8{t.Fatalf("options: %v",opts)}
    if _,ok:=body["format"].(map[string]any);!ok{t.Fatal("schema missing")}
    user:=body["messages"].([]any)[1].(map[string]any)
    if user["images"].([]any)[0]!=base64.StdEncoding.EncodeToString(image.Data){t.Fatal("not native base64 image")}
    emb,err:=NewEmbeddings(cl,EmbeddingConfig{Model:"fixture:embedding",Dimensions:2});if err!=nil{t.Fatal(err)}
    vectors,err:=emb.Embed(context.Background(),provider.EmbedRequest{Items:[]provider.EmbedItem{{Text:"a"},{Text:"b"}}})
    if err!=nil||len(vectors.Vectors)!=2||vectors.Dimension!=2||vectors.Info.Usage.PromptTokens!=6{t.Fatalf("embedding: %+v %v",vectors,err)}
    body,_,path=m.last()
    if path!="/api/embed"||body["truncate"]!=false||body["dimensions"]!=float64(2)||body["encoding_format"]!=nil||body["input"].([]any)[1]!="b"{t.Fatalf("native embed request: %v",body)}
    _,err=emb.Embed(context.Background(),provider.EmbedRequest{Items:[]provider.EmbedItem{{Image:&image}}})
    wantClass(t,err,jobs.ClassUnsupportedCapability,"modality_unsupported")
    if _,err=NewRerank(cl,RerankConfig{Model:"fixture"});err==nil{t.Fatal("native rerank accepted")}
    m.mu.Lock();n:=len(m.bodies);m.mu.Unlock()
    if n!=2{t.Fatalf("unsupported capability sent a request: %d",n)}
}

func TestOllamaNativeDoesNotAcceptIncompleteStream(t *testing.T){
    cl:=Connection{Target:"ollama",Dialect:DialectOllamaNative}.withDefaults()
    for _,raw:=range []string{
        `{"model":"fixture","done":false,"message":{"role":"assistant","content":"{}"}}`,
        `{"model":"fixture","done":true,"message":{"role":"assistant","content":"{}","tool_calls":[{}]}}`,
        `{"model":"fixture","done":true,"message":{"role":"assistant","content":"{}"}}{}`,
    }{
        if _,err:=ollamaResponse(cl,cl.Paths.Chat,[]byte(raw),provider.CallInfo{HTTPStatus:200});err==nil{t.Fatal("invalid response accepted")}
    }
}
