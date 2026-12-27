package coreclient

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "mime"
    "net/http"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

const maxNativeSourceBytes = 4096

// ReadNativeMediaSource fetches only the bounded manifest from Core.
// The caller must verify that the human's token and Backend principal
// match before calling. The raw token is never persisted.
func(c *Client)ReadNativeMediaSource(ctx context.Context,postID int64,token secrets.Secret)(federation.NativeMediaSource,error){
    var source federation.NativeMediaSource
    if postID<1 || token.Empty(){return source,federation.ErrUnauthorized}
    endpoint:=fmt.Sprintf("%s/core/v1/posts/%d/analysis-source",c.baseURL,postID)
    req,err:=http.NewRequestWithContext(ctx,http.MethodGet,endpoint,nil)
    if err!=nil{return source,federation.ErrCoreUnavailable}
    req.Header.Set("Authorization","Bearer "+token.Reveal())
    req.Header.Set("Accept","application/json")
    // Never forward the human token to a redirected host or path.
    client:=*c.client
    client.CheckRedirect=func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}
    resp,err:=client.Do(req)
    if err!=nil{return source,federation.ErrCoreUnavailable}
    defer resp.Body.Close()
    switch resp.StatusCode{
    case http.StatusUnauthorized:return source,federation.ErrUnauthorized
    case http.StatusForbidden:return source,federation.ErrForbidden
    case http.StatusNotFound:return source,federation.ErrRevisionOrResourceNotFound
    case http.StatusConflict:return source,federation.ErrRevisionChanged
    case http.StatusOK:
    default:return source,federation.ErrCoreUnavailable
    }
    mt,_,err:=mime.ParseMediaType(resp.Header.Get("Content-Type"))
    if err!=nil || mt!="application/json"{return source,federation.ErrCoreUnavailable}
    raw,err:=io.ReadAll(io.LimitReader(resp.Body,maxNativeSourceBytes+1))
    if err!=nil||len(raw)>maxNativeSourceBytes{return source,federation.ErrCoreUnavailable}
    d:=json.NewDecoder(bytes.NewReader(raw));d.DisallowUnknownFields()
    if err:=d.Decode(&source);err!=nil{return federation.NativeMediaSource{},federation.ErrCoreUnavailable}
    if _,err:=d.Token();err!=io.EOF||source.PostID!=postID||source.Validate()!=nil{return federation.NativeMediaSource{},federation.ErrCoreUnavailable}
    return source,nil
}
