package providers

import (
    "bytes"
    "encoding/json"
    "io"
    "strings"

    "github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Translate only the internal, bounded structured chat and text embedding
// request contracts. There is no generic API pass-through, URL fetch, tool
// invocation, or fallback to an OpenAI endpoint. The existing Client still
// owns the single network attempt, body limits, TLS and dispatch fencing.
func ollamaRequest(c Connection,rel string,raw any)(any,error){
    b,ok:=raw.(map[string]any)
    if !ok{return nil,invalidInput("ollama_request_invalid","invalid native Ollama request",nil)}
    model,ok:=b["model"].(string)
    if !ok||model==""{return nil,invalidInput("ollama_request_invalid","missing Ollama model",nil)}
    switch rel{
    case c.Paths.Chat:
        for k:=range b{
            switch k{case "model","messages","response_format","max_tokens","temperature","top_p","stream":
            default:return nil,unsupported("ollama_parameter_unsupported","unsupported native Ollama chat parameter")}
        }
        messages,ok:=b["messages"].([]any)
        if !ok||len(messages)!=2||b["stream"]!=false{return nil,invalidInput("ollama_request_invalid","invalid structured Ollama messages",nil)}
        out:=make([]map[string]any,0,len(messages))
        for i,v:=range messages{
            m,ok:=v.(map[string]any)
            if !ok{return nil,invalidInput("ollama_request_invalid","invalid Ollama message",nil)}
            role,_:=m["role"].(string)
            if i==0{
                text,ok:=m["content"].(string)
                if role!="system"||!ok{return nil,invalidInput("ollama_request_invalid","invalid system message",nil)}
                out=append(out,map[string]any{"role":role,"content":text});continue
            }
            parts,ok:=m["content"].([]any)
            if role!="user"||!ok||len(parts)<1{return nil,invalidInput("ollama_request_invalid","invalid user message",nil)}
            var text []string
            var images []string
            for _,v:=range parts{
                part,ok:=v.(map[string]any)
                if !ok{return nil,invalidInput("ollama_request_invalid","invalid message part",nil)}
                switch part["type"]{
                case "text":
                    t,ok:=part["text"].(string);if !ok{return nil,invalidInput("ollama_request_invalid","invalid text part",nil)}
                    text=append(text,t)
                case "image_url":
                    image,ok:=part["image_url"].(map[string]any)
                    if !ok{return nil,invalidInput("ollama_request_invalid","invalid image part",nil)}
                    u,_:=image["url"].(string)
                    mime,data,ok:=strings.Cut(u,",")
                    if !ok||data==""||(mime!="data:image/png;base64"&&mime!="data:image/jpeg;base64"&&mime!="data:image/webp;base64"){
                        return nil,invalidInput("ollama_request_invalid","Ollama images must be verified inline data",nil)
                    }
                    images=append(images,data)
                default:return nil,unsupported("ollama_modality_unsupported","unsupported native Ollama message part")
                }
            }
            mOut:=map[string]any{"role":role,"content":strings.Join(text,"\n")}
            if len(images)>0{mOut["images"]=images}
            out=append(out,mOut)
        }
        rf,_:=b["response_format"].(map[string]any)
        js,_:=rf["json_schema"].(map[string]any)
        schema,ok:=js["schema"].(map[string]any)
        if !ok||rf["type"]!="json_schema"||js["strict"]!=true{return nil,invalidInput("ollama_request_invalid","strict JSON schema is required",nil)}
        tokens,ok:=b["max_tokens"].(int)
        if !ok||tokens<1{return nil,invalidInput("ollama_request_invalid","invalid Ollama output bound",nil)}
        options:=map[string]any{"num_predict":tokens,"temperature":b["temperature"]}
        if top,exists:=b["top_p"];exists{options["top_p"]=top}
        return map[string]any{"model":model,"messages":out,"format":schema,"options":options,"stream":false,"think":false},nil
    case c.Paths.Embeddings:
        for k:=range b{
            switch k{case "model","input","encoding_format","dimensions":
            default:return nil,unsupported("ollama_parameter_unsupported","unsupported native Ollama embedding parameter")}
        }
        input,ok:=b["input"].([]string)
        if !ok||len(input)==0||b["encoding_format"]!="float"{return nil,unsupported("ollama_modality_unsupported","native Ollama embeddings accept text only")}
        out:=map[string]any{"model":model,"input":input,"truncate":false}
        if d,exists:=b["dimensions"];exists{out["dimensions"]=d}
        return out,nil
    default:return nil,unsupported("ollama_capability_unsupported","native Ollama supports chat and text embedding only")
    }
}

func ollamaResponse(c Connection,rel string,raw []byte,info provider.CallInfo)([]byte,error){
    var v struct{
        Model string `json:"model"`
        Error string `json:"error"`
        Done bool `json:"done"`
        DoneReason string `json:"done_reason"`
        Message struct{
            Role string `json:"role"`
            Content *string `json:"content"`
            ToolCalls []json.RawMessage `json:"tool_calls"`
        } `json:"message"`
        Embeddings []json.RawMessage `json:"embeddings"`
        PromptEvalCount *int64 `json:"prompt_eval_count"`
        EvalCount *int64 `json:"eval_count"`
    }
    dec:=json.NewDecoder(bytes.NewReader(raw))
    bad:=func()([]byte,error){return nil,invalidOutput("invalid_response","native Ollama returned an invalid response",info,nil)}
    if dec.Decode(&v)!=nil||dec.Decode(new(any))!=io.EOF||v.Error!=""||!safeIDRe.MatchString(v.Model){return bad()}
    usage:=map[string]any{}
    if v.PromptEvalCount!=nil{
        if *v.PromptEvalCount<0||*v.PromptEvalCount>1<<40{return bad()}
        usage["prompt_tokens"]=*v.PromptEvalCount
    }
    if v.EvalCount!=nil{
        if *v.EvalCount<0||*v.EvalCount>1<<40{return bad()}
        usage["completion_tokens"]=*v.EvalCount
        if v.PromptEvalCount!=nil{usage["total_tokens"]=*v.PromptEvalCount+*v.EvalCount}
    }
    out:=map[string]any{"model":v.Model}
    if len(usage)>0{out["usage"]=usage}
    switch rel{
    case c.Paths.Chat:
        if !v.Done||v.Message.Role!="assistant"||v.Message.Content==nil||len(v.Message.ToolCalls)!=0{return bad()}
        out["choices"]=[]any{map[string]any{"finish_reason":v.DoneReason,"message":map[string]any{"content":*v.Message.Content}}}
    case c.Paths.Embeddings:
        if v.Embeddings==nil{return bad()}
        data:=make([]any,len(v.Embeddings))
        for i,e:=range v.Embeddings{data[i]=map[string]any{"index":i,"embedding":e}}
        out["data"]=data
    default:return bad()
    }
    b,err:=json.Marshal(out);if err!=nil{return bad()}
    return b,nil
}
