package api

import (
    "errors"
    "net/http"
    "slices"
    "strconv"
    "strings"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)
func(s *Server)nativeSimilar(w http.ResponseWriter,r *http.Request,p *principal){
    w.Header().Set("Cache-Control","no-store")
    if s.opts.AuthMode!=federation.AuthModeIntegrated||s.opts.CoreTokenVerifier==nil||s.st.NativeSimilarity==nil{s.writeError(w,r,errNotEnabled);return}
    if !slices.Contains(p.scopes,"backend.jobs.read")&&!slices.Contains(p.scopes,"backend.jobs.write"){s.writeError(w,r,errForbidden);return}
    rawID:=r.PathValue("post_id");id,err:=strconv.ParseInt(rawID,10,64)
    if err!=nil||id<1||strconv.FormatInt(id,10)!=rawID||r.URL.RawQuery!=""{s.writeError(w,r,badRequest("invalid_native_search","exact post ID and no query parameters required"));return}
    var req federation.NativeSimilarityRequest
    if e:=s.decodeJSON(w,r,&req);e!=nil{s.writeError(w,r,e);return}
    if req.Validate()!=nil{s.writeError(w,r,badRequest("invalid_native_search","exact active Profile IDs, semantic, affective or embedding role and top_k 1..20 required"));return}
    values:=r.Header.Values("X-Core-Delegation-Token")
    if len(values)!=1||strings.TrimSpace(values[0])==""{s.writeError(w,r,errUnauthorized);return}
    raw:=strings.TrimSpace(values[0])
    claims,err:=s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(),raw)
    if err!=nil{s.profileApplyError(w,r,err);return}
    owner,err:=claims.PrincipalKey()
    if err!=nil||owner!=p.name||!claims.HasScope("core.registry.use")||!claims.HasScope("core.library.read"){s.writeError(w,r,errForbidden);return}
    out,err:=s.st.NativeSimilarity(r.Context(),owner,id,req,secrets.New(raw))
    if err!=nil{
        switch{
        case errors.Is(err,federation.ErrNativeVectorMissing):s.writeError(w,r,newError(http.StatusUnprocessableEntity,"native_vector_missing","no current vector for the selected Profile revision and role"))
        case errors.Is(err,federation.ErrRevisionOrResourceNotFound),errors.Is(err,jobs.ErrNotFound):s.writeError(w,r,errNotFound)
        default:s.profileApplyError(w,r,err)
        }
        return
    }
    if out.OriginPostID!=id||out.ResourceID!=req.ResourceID||out.RevisionID!=req.RevisionID||out.Role!=req.Role||len(out.Hits)>req.TopK{s.profileApplyError(w,r,federation.ErrInvalidSnapshot);return}
    s.writeJSON(w,r,http.StatusOK,out)
}
