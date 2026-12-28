package coreclient

import (
    "bytes"
    "context"
    "encoding/json"
    "io"
    "mime"
    "net/http"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func(c *Client)ReadNativeMediaSources(ctx context.Context,ids []int64,token secrets.Secret)(map[int64]federation.NativeMediaSource,error){
    if token.Empty()||len(ids)<1||len(ids)>64{return nil,federation.ErrInvalidSnapshot}
    wanted:=map[int64]bool{}
    for _,id:=range ids{if id<1||wanted[id]{return nil,federation.ErrInvalidSnapshot};wanted[id]=true}
    raw,err:=json.Marshal(struct{IDs []int64 `json:"post_ids"`}{ids})
    if err!=nil{return nil,err}
    req,err:=http.NewRequestWithContext(ctx,http.MethodPost,c.baseURL+"/core/v1/analysis-sources",bytes.NewReader(raw))
    if err!=nil{return nil,federation.ErrCoreUnavailable}
    req.Header.Set("Authorization","Bearer "+token.Reveal())
    req.Header.Set("Accept","application/json")
    req.Header.Set("Content-Type","application/json")
    client:=*c.client
    client.CheckRedirect=func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}
    resp,err:=client.Do(req)
    if err!=nil{return nil,federation.ErrCoreUnavailable}
    defer resp.Body.Close()
    switch resp.StatusCode {
    case 401:return nil,federation.ErrUnauthorized
    case 403:return nil,federation.ErrForbidden
    case 200:
    default:return nil,federation.ErrCoreUnavailable
    }
    mt,_,err:=mime.ParseMediaType(resp.Header.Get("Content-Type"))
    if err!=nil||mt!="application/json"{return nil,federation.ErrCoreUnavailable}
    const max=64*maxNativeSourceBytes+1024
    b,err:=io.ReadAll(io.LimitReader(resp.Body,max+1))
    if err!=nil||len(b)>max{return nil,federation.ErrCoreUnavailable}
    var response struct{
        SchemaVersion int `json:"schema_version"`
        Items []federation.NativeMediaSource `json:"items"`
    }
    d:=json.NewDecoder(bytes.NewReader(b));d.DisallowUnknownFields()
    if d.Decode(&response)!=nil||response.SchemaVersion!=1||response.Items==nil||len(response.Items)>len(ids){return nil,federation.ErrCoreUnavailable}
    if _,err=d.Token();err!=io.EOF{return nil,federation.ErrCoreUnavailable}
    out:=map[int64]federation.NativeMediaSource{}
    for _,src:=range response.Items{
        if _,exists:=out[src.PostID];exists||!wanted[src.PostID]||src.Validate()!=nil{return nil,federation.ErrCoreUnavailable}
        out[src.PostID]=src
    }
    return out,nil
}
