package coreclient

import (
    "bytes"
    "context"
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "io"
    "mime"
    "net/http"
    "strconv"

    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"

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

// BindNativeExecutionMedia binds only the exact source already verified by
// Core to a redeemed job. It uses the fresh human Core token in-memory and
// the configured mTLS peer; the successful receipt must echo every pin.
func(c *Client)BindNativeExecutionMedia(ctx context.Context,snap federation.StoredSnapshot,source federation.NativeMediaSource,token secrets.Secret)error{
    if !jobs.ValidTraceID(snap.JobID)||snap.SnapshotID!=snap.Snapshot.SnapshotID||source.Validate()!=nil||token.Empty(){
        return federation.ErrInvalidSnapshot
    }
    payload,err:=json.Marshal(struct{
        SnapshotID string `json:"snapshot_id"`
        Source federation.NativeMediaSource `json:"source"`
    }{snap.SnapshotID,source})
    if err!=nil{return err}
    req,err:=http.NewRequestWithContext(ctx,http.MethodPost,c.baseURL+"/core/v1/execution-media/"+snap.JobID,bytes.NewReader(payload))
    if err!=nil{return federation.ErrCoreUnavailable}
    req.Header.Set("Content-Type","application/json")
    req.Header.Set("Accept","application/json")
    req.Header.Set("Authorization","Bearer "+token.Reveal())
    client:=*c.client
    client.CheckRedirect=func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}
    resp,err:=client.Do(req)
    if err!=nil{return federation.ErrCoreUnavailable}
    defer resp.Body.Close()
    if err:=nativeResponseStatus(resp.StatusCode);err!=nil{return err}
    mt,_,err:=mime.ParseMediaType(resp.Header.Get("Content-Type"))
    if err!=nil||mt!="application/json"{return federation.ErrCoreUnavailable}
    raw,err:=io.ReadAll(io.LimitReader(resp.Body,maxNativeSourceBytes+1))
    if err!=nil||len(raw)>maxNativeSourceBytes{return federation.ErrCoreUnavailable}
    var out struct{
        JobID string `json:"job_id"`
        SnapshotID string `json:"snapshot_id"`
        Source federation.NativeMediaSource `json:"source"`
        Authorized bool `json:"native_source_authorized"`
    }
    d:=json.NewDecoder(bytes.NewReader(raw));d.DisallowUnknownFields()
    if err:=d.Decode(&out);err!=nil{return federation.ErrCoreUnavailable}
    if _,err:=d.Token();err!=io.EOF||!out.Authorized||out.JobID!=snap.JobID||out.SnapshotID!=snap.SnapshotID||
        out.Source.Validate()!=nil||!out.Source.Same(source){return federation.ErrInvalidSnapshot}
    return nil
}

func nativeResponseStatus(status int)error{
    switch status{
    case http.StatusOK:return nil
    case http.StatusUnauthorized:return federation.ErrUnauthorized
    case http.StatusForbidden:return federation.ErrForbidden
    case http.StatusNotFound:return federation.ErrRevisionOrResourceNotFound
    case http.StatusConflict:return federation.ErrRevisionChanged
    default:return federation.ErrCoreUnavailable
    }
}

// OpenNativeJobOriginal is workload-authenticated, never a general-purpose
// human original read. Verify the exact pinned descriptor independently of
// the Core response headers before any decoder or provider sees the bytes.
func(c *Client)OpenNativeJobOriginal(ctx context.Context,jobID string,source federation.NativeMediaSource,maxBytes int64)([]byte,error){
    if !jobs.ValidTraceID(jobID)||source.Validate()!=nil{return nil,jobs.ErrInvalidArgument}
    if maxBytes<1||maxBytes>federation.MaxNativeMediaBytes{maxBytes=federation.MaxNativeMediaBytes}
    if source.FileSize>maxBytes{return nil,jobs.ErrInputTooLarge}
    req,err:=http.NewRequestWithContext(ctx,http.MethodGet,c.baseURL+"/core/v1/execution-media/"+jobID+"/original",nil)
    if err!=nil{return nil,federation.ErrCoreUnavailable}
    req.Header.Set("Accept",source.ContentType)
    client:=*c.client
    client.CheckRedirect=func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}
    resp,err:=client.Do(req)
    if err!=nil{return nil,federation.ErrCoreUnavailable}
    defer resp.Body.Close()
    if err:=nativeResponseStatus(resp.StatusCode);err!=nil{return nil,err}
    mt,_,err:=mime.ParseMediaType(resp.Header.Get("Content-Type"))
    if err!=nil||mt!=source.ContentType||resp.Header.Get("X-Booeluo-SHA256")!=source.SHA256||
        resp.Header.Get("X-Booeluo-Post-Id")!=strconv.FormatInt(source.PostID,10)||
        resp.Header.Get("X-Booeluo-Ingestion-Id")!=source.IngestionID{return nil,jobs.ErrInputMismatch}
    raw,err:=io.ReadAll(io.LimitReader(resp.Body,source.FileSize+1))
    if err!=nil{return nil,federation.ErrCoreUnavailable}
    sum:=sha256.Sum256(raw)
    if int64(len(raw))!=source.FileSize||hex.EncodeToString(sum[:])!=source.SHA256{return nil,jobs.ErrInputMismatch}
    return raw,nil
}
