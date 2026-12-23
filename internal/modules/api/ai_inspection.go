package api

import (
	"net/http"
	"strconv"
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func(s *Server) inspectDraft(w http.ResponseWriter,r *http.Request,k airegistry.Kind,history bool){
	if !s.aiDraftsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{if history{e=onlyParams(q,"before","limit")}else{e=onlyParams(q,"limit")}}
	if e!=nil{s.writeError(w,r,e);return}
	limit:=min(s.opts.DefaultPageSize,100)
	if q.Has("limit"){v,err:=strconv.Atoi(q.Get("limit"));if err!=nil||v<1||v>100||v>s.opts.MaxPageSize{s.writeError(w,r,errInvalidArgument);return};limit=v}
	var before int64
	if q.Has("before"){v,err:=strconv.ParseInt(q.Get("before"),10,64);if err!=nil||v<=0{s.writeError(w,r,errInvalidArgument);return};before=v}
	port,ok:=s.st.AIDrafts.(airegistry.Inspector);if !ok{s.writeError(w,r,errAIDraftsDisabled);return}
	var out any
	var err error
	if history{out,err=port.ListRevisions(r.Context(),k,r.PathValue("id"),before,limit)}else{out,err=port.Dependencies(r.Context(),k,r.PathValue("id"),limit)}
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}
func(s *Server)listAIRevisions(w http.ResponseWriter,r *http.Request,_ *principal,k airegistry.Kind){s.inspectDraft(w,r,k,true)}
func(s *Server)getAIDependencies(w http.ResponseWriter,r *http.Request,_ *principal,k airegistry.Kind){s.inspectDraft(w,r,k,false)}
