package api

import (
	"context"
	"net/http"
	"strconv"
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)
func(s *Server)managedReadiness(w http.ResponseWriter,r *http.Request,p *principal){
	if !s.aiConfigurationParams(w,r,true){return}
	w.Header().Set("Cache-Control","no-store")
	s.systemAI(w,r,p)
}
func(s *Server)managedClientCounts(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationParams(w,r,true){return}
	pub,ok:=s.st.AIConfigurations.(airegistry.Publisher);if !ok{s.writeError(w,r,errAIDraftsDisabled);return}
	out,err:=pub.ActiveConfiguration(r.Context());if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store")
	s.writeJSON(w,r,http.StatusOK,struct{ObservedRevision int64 `json:"active_revision"`;Items []airegistry.RoleObservation `json:"items"`}{out.Configuration.Revision,out.Observations})
}
func(s *Server)managedUsage(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r);if e==nil{e=onlyParams(q,"after","limit")};if e!=nil{s.writeError(w,r,e);return}
	limit:=min(100,s.opts.DefaultPageSize)
	if q.Has("limit"){v,err:=strconv.Atoi(q.Get("limit"));if err!=nil||v<1||v>100||v>s.opts.MaxPageSize{s.writeError(w,r,errInvalidArgument);return};limit=v}
	port,ok:=s.opts.AI.(interface{BudgetUsage(context.Context,string,int)([]views.AIBudget,string,error)});if !ok{s.writeError(w,r,errAIDraftsDisabled);return}
	items,next,err:=port.BudgetUsage(r.Context(),q.Get("after"),limit);if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store")
	s.writeJSON(w,r,http.StatusOK,struct{Items []views.AIBudget `json:"items"`;NextAfter string `json:"next_after,omitempty"`}{items,next})
}
