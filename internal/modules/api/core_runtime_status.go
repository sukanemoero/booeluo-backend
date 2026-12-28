package api

import (
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func(s *Server)coreRuntimeStatus(w http.ResponseWriter,r *http.Request,p *principal){
	w.Header().Set("Cache-Control","no-store")
	if s.opts.AuthMode!=federation.AuthModeIntegrated||s.opts.CoreTokenVerifier==nil||s.st.CoreRuntimeStatus==nil{s.writeError(w,r,errNotEnabled);return}
	probe:=r.Method==http.MethodPost
	if !slices.Contains(p.scopes,"backend.jobs.write")&&(probe||!slices.Contains(p.scopes,"backend.jobs.read")){s.writeError(w,r,errForbidden);return}
	parse:=func(key string)int64{
		raw:=r.PathValue(key);n,err:=strconv.ParseInt(raw,10,64)
		if err!=nil||n<1||strconv.FormatInt(n,10)!=raw{return 0};return n
	}
	resource,revision:=parse("resource_id"),parse("revision_id")
	if resource<1||revision<1||r.URL.RawQuery!=""||r.ContentLength!=0||len(r.TransferEncoding)>0{
		s.writeError(w,r,badRequest("invalid_runtime_status","exact resource and revision IDs and an empty request are required"));return
	}
	headers:=r.Header.Values("X-Core-Delegation-Token")
	if len(headers)!=1||strings.TrimSpace(headers[0])==""{s.writeError(w,r,errUnauthorized);return}
	raw:=strings.TrimSpace(headers[0])
	claims,err:=s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(),raw)
	if err!=nil{s.profileApplyError(w,r,err);return}
	subject,err:=claims.PrincipalKey()
	if err!=nil||subject!=p.name||!claims.HasScope("core.registry.use"){s.writeError(w,r,errForbidden);return}
	out,err:=s.st.CoreRuntimeStatus(r.Context(),p.name,resource,revision,secrets.New(raw),probe)
	if err!=nil{s.profileApplyError(w,r,err);return}
	if out.ResourceID!=resource||out.RevisionID!=revision{s.profileApplyError(w,r,federation.ErrInvalidSnapshot);return}
	s.writeJSON(w,r,http.StatusOK,out)
}
