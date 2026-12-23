package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func aiConfigurationRoutes()[]routeSpec{
	return []routeSpec{
		{http.MethodGet,"/v1/ai/bindings",authAdmin,false,(*Server).getAIConfiguration},
		{http.MethodGet,"/v1/ai/defaults",authAdmin,false,(*Server).getAIConfiguration},
		{http.MethodPatch,"/v1/ai/bindings",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.saveAIConfiguration(w,r,p,false)}},
		{http.MethodPatch,"/v1/ai/defaults",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.saveAIConfiguration(w,r,p,true)}},
		{http.MethodPost,"/v1/ai/configurations/validate",authAdmin,false,(*Server).validateAIConfiguration},
		{http.MethodPost,"/v1/ai/resolve",authAdmin,false,(*Server).previewAIConfiguration},
		{http.MethodGet,"/v1/ai/configurations/history",authAdmin,false,(*Server).listAIConfigurations},
        {http.MethodGet,"/v1/ai/configurations/active",authAdmin,false,(*Server).activeAIConfiguration},
        {http.MethodGet,"/v1/ai/readiness",authAdmin,false,(*Server).managedReadiness},
        {http.MethodGet,"/v1/ai/runtime",authAdmin,false,(*Server).activeAIConfiguration},
        {http.MethodGet,"/v1/ai/runtime/clients",authAdmin,false,(*Server).managedClientCounts},
        {http.MethodGet,"/v1/ai/usage",authAdmin,false,(*Server).managedUsage},
        {http.MethodPost,"/v1/ai/configurations/activate",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.publishAIConfiguration(w,r,p,false)}},
        {http.MethodPost,"/v1/ai/configurations/rollback",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.publishAIConfiguration(w,r,p,true)}},
	}
}

func(s *Server) aiConfigurationsOn(w http.ResponseWriter,r *http.Request)bool{
	if s.st.AIConfigurations==nil{s.writeError(w,r,errAIDraftsDisabled);return false}
	return true
}

func(s *Server) aiConfigurationParams(w http.ResponseWriter,r *http.Request,empty bool)bool{
	if !s.aiConfigurationsOn(w,r){return false}
	if empty{if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return false}}
	q,e:=parseQuery(r);if e==nil{e=onlyParams(q)}
	if e!=nil{s.writeError(w,r,e);return false}
	return true
}

type strictConfigurationBody[T any] struct{Value T}

func(b *strictConfigurationBody[T])UnmarshalJSON(raw []byte)error{
	raw=bytes.TrimSpace(raw)
	if len(raw)==0||raw[0]!='{'{return fmt.Errorf("configuration request must be an object")}
	check:=json.NewDecoder(bytes.NewReader(raw))
	if err:=uniqueDraftJSON(check,0);err!=nil{return err}
	if _,err:=check.Token();err!=io.EOF{return fmt.Errorf("trailing JSON")}
	dec:=json.NewDecoder(bytes.NewReader(raw));dec.DisallowUnknownFields()
	return dec.Decode(&b.Value)
}

func(s *Server)getAIConfiguration(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationParams(w,r,true){return}
	out,err:=s.st.AIConfigurations.DraftConfiguration(r.Context())
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server)saveAIConfiguration(w http.ResponseWriter,r *http.Request,p *principal,defaultsOnly bool){
	if !s.aiConfigurationParams(w,r,false){return}
	var body strictConfigurationBody[struct{
		Expected *int64 `json:"expected_revision"`
		Profiles []airegistry.ConfigurationProfile `json:"profiles"`
		Strategies []airegistry.Ref `json:"strategies"`
		Bindings []airegistry.ConfigurationBinding `json:"bindings"`
	}]
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	b:=body.Value
	if b.Expected==nil{s.writeError(w,r,errInvalidArgument);return}
	out,err:=s.st.AIConfigurations.SaveConfiguration(r.Context(),airegistry.ConfigurationEdit{ExpectedRevision:*b.Expected,Profiles:b.Profiles,Strategies:b.Strategies,Bindings:b.Bindings},defaultsOnly,p.name)
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server)validateAIConfiguration(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationParams(w,r,false){return}
	var body strictConfigurationBody[struct{Revision int64 `json:"draft_revision"`}]
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	out,err:=s.st.AIConfigurations.ValidateConfiguration(r.Context(),body.Value.Revision)
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server)previewAIConfiguration(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationParams(w,r,false){return}
	var body strictConfigurationBody[airegistry.ConfigurationPreview]
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	out,err:=s.st.AIConfigurations.PreviewConfiguration(r.Context(),body.Value)
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server)listAIConfigurations(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiConfigurationsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r);if e==nil{e=onlyParams(q,"before","limit")};if e!=nil{s.writeError(w,r,e);return}
	var before int64
	if q.Has("before"){v,err:=strconv.ParseInt(q.Get("before"),10,64);if err!=nil||v<=0{s.writeError(w,r,errInvalidArgument);return};before=v}
	limit:=min(s.opts.DefaultPageSize,20)
	if q.Has("limit"){v,err:=strconv.Atoi(q.Get("limit"));if err!=nil||v<1||v>20||v>s.opts.MaxPageSize{s.writeError(w,r,errInvalidArgument);return};limit=v}
	out,err:=s.st.AIConfigurations.ListConfigurations(r.Context(),before,limit)
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}
