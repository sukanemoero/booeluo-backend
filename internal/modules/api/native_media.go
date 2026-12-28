package api

import (
    "errors"
    "context"
    "github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
    "github.com/sukanemoero/booeluo-backend/internal/core/transfer"
    "net/http"
    "slices"
    "strconv"
    "strings"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Native media linking is explicit and owner-scoped. No client-controlled
// content hashes, URLs, local paths, transfer flags or job fields are accepted.
func(s *Server)nativeMediaLink(w http.ResponseWriter,r *http.Request,p *principal){
    w.Header().Set("Cache-Control","no-store")
    if s.opts.AuthMode!=federation.AuthModeIntegrated || s.opts.CoreTokenVerifier==nil ||
        s.st.NativeMediaSource==nil || s.st.NativeMediaLinks==nil{s.writeError(w,r,errNotEnabled);return}
    create:=r.Method==http.MethodPost
    if create&&!slices.Contains(p.scopes,"backend.jobs.write") ||
        !create&&!slices.Contains(p.scopes,"backend.jobs.read")&&!slices.Contains(p.scopes,"backend.jobs.write"){
        s.writeError(w,r,errForbidden);return
    }
    rawID:=r.PathValue("post_id")
    id,err:=strconv.ParseInt(rawID,10,64)
    if err!=nil||id<1||strconv.FormatInt(id,10)!=rawID||r.URL.RawQuery!=""||r.ContentLength!=0||len(r.TransferEncoding)>0{
        s.writeError(w,r,badRequest("invalid_native_link","an exact positive Core post ID and an empty request are required"));return
    }
    values:=r.Header.Values("X-Core-Delegation-Token")
    if len(values)!=1||strings.TrimSpace(values[0])==""{s.writeError(w,r,errUnauthorized);return}
    raw:=strings.TrimSpace(values[0])
    claims,err:=s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(),raw)
    if err!=nil{s.profileApplyError(w,r,err);return}
    owner,err:=claims.PrincipalKey()
    if err!=nil||owner!=p.name||!claims.HasScope("core.library.read"){s.writeError(w,r,errForbidden);return}
    source,err:=s.st.NativeMediaSource.ReadNativeMediaSource(r.Context(),id,secrets.New(raw))
    if err!=nil{
        switch{
        case errors.Is(err,federation.ErrRevisionOrResourceNotFound):s.writeError(w,r,errNotFound)
        case errors.Is(err,federation.ErrRevisionChanged):s.conflict(w,r)
        default:s.profileApplyError(w,r,err)
        }
        return
    }
    if source.PostID!=id||source.Validate()!=nil{s.writeError(w,r,errUnavailable);return}
    link,created,err:=s.st.NativeMediaLinks.ResolveNativeMedia(r.Context(),owner,source,create)
    if err!=nil{
        if !create && errors.Is(err,federation.ErrNativeMediaUnlinked){
            s.writeJSON(w,r,http.StatusOK,federation.NativeMediaLink{Source:source,State:"unlinked",AnalysisReady:false,Reason:"native_worker_read_pending"})
            return
        }
        switch{
        case errors.Is(err,jobs.ErrNotFound):s.writeError(w,r,errNotFound)
        case errors.Is(err,jobs.ErrConflict),errors.Is(err,jobs.ErrInputInvalidated):s.conflict(w,r)
        default:s.storeError(w,r,"native media link",err)
        }
        return
    }
    // This response is reachable only after Core revalidates the exact
    // current human owner and source. Keep native result reads scoped here.
    out:=struct{
        federation.NativeMediaLink
        TransferApproved *bool `json:"transfer_approved,omitempty"`
        Snapshot *snapshotView `json:"snapshot,omitempty"`
    }{NativeMediaLink:link}
    if s.nativeMediaExecutionEnabled(r.Context()){
        out.AnalysisReady=true
        out.Reason="native_execution_ready"
    }
    if checker,ok:=s.st.Transfers.(transfer.Checker);ok{
        approved,err:=checker.ExternalTransferApproved(r.Context(),link.AssetID)
        if err!=nil{s.storeError(w,r,"native transfer approval",err);return}
        out.TransferApproved=&approved
    }
    if reader,ok:=s.st.NativeMediaLinks.(interface{NativeSnapshot(context.Context,string,federation.NativeMediaLink)(knowledge.SnapshotView,error)});ok{
        snap,err:=reader.NativeSnapshot(r.Context(),owner,link)
        if err==nil{v:=viewSnapshot(snap);out.Snapshot=&v}else if !errors.Is(err,jobs.ErrNotFound){s.storeError(w,r,"native snapshot",err);return}
    }
    status:=http.StatusOK
    if created{status=http.StatusCreated}
    s.writeJSON(w,r,status,out)
}
