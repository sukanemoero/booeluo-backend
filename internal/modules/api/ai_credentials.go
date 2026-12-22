package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

var aiCredentialRoutes = []routeSpec{
	{http.MethodGet, "/v1/ai/connections/{id}/credential", authAdmin, false, (*Server).aiCredentialStatus},
	{http.MethodPut, "/v1/ai/connections/{id}/credential", authAdmin, false, (*Server).aiCredentialSet},
	{http.MethodDelete, "/v1/ai/connections/{id}/credential", authAdmin, false, (*Server).aiCredentialRevoke},
}

func (s *Server) aiCredentialsOn(w http.ResponseWriter,r *http.Request) bool {
	if s.st.AICredentials==nil {
		s.writeError(w,r,newError(http.StatusServiceUnavailable,"not_enabled","AI credential management is not enabled"))
		return false
	}
	return true
}

type aiCredentialBody struct {
	Revision int64 `json:"revision"`
	ExpectedGeneration *int64 `json:"expected_generation"`
	APIKey secrets.Secret `json:"api_key"`
}

func (b *aiCredentialBody) UnmarshalJSON(raw []byte) error {
	raw=bytes.TrimSpace(raw)
	if len(raw)==0||raw[0]!='{'{return fmt.Errorf("credential request must be an object")}
	check:=json.NewDecoder(bytes.NewReader(raw))
	if err:=uniqueDraftJSON(check,0);err!=nil{return err}
	if _,err:=check.Token();err!=io.EOF{return fmt.Errorf("trailing JSON")}
	type plain aiCredentialBody
	dec:=json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(b))
}

func(s *Server) aiCredentialSet(w http.ResponseWriter,r *http.Request,p *principal){
	if !s.aiCredentialsOn(w,r){return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q)}
	if e!=nil{s.writeError(w,r,e);return}
	var body aiCredentialBody
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	ref:=airegistry.Ref{ID:r.PathValue("id"),Revision:body.Revision}
	if !ref.Valid()||!airegistry.ValidID(airegistry.Connections,ref.ID)||body.ExpectedGeneration==nil||*body.ExpectedGeneration<0||body.APIKey.Empty(){
		s.writeError(w,r,errInvalidArgument);return
	}
	out,err:=s.st.AICredentials.SetCredential(r.Context(),ref,*body.ExpectedGeneration,body.APIKey,airegistry.Mutation{Actor:p.name,RequestID:requestID(r.Context())})
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server) aiCredentialStatus(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiCredentialsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"revision")}
	if e!=nil{s.writeError(w,r,e);return}
	rev,err:=strconv.ParseInt(q.Get("revision"),10,64)
	if err!=nil||rev<=0{s.writeError(w,r,errInvalidArgument);return}
	out,err:=s.st.AICredentials.CredentialStatus(r.Context(),airegistry.Ref{ID:r.PathValue("id"),Revision:rev})
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server) aiCredentialRevoke(w http.ResponseWriter,r *http.Request,p *principal){
	if !s.aiCredentialsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"revision","expected_generation")}
	if e!=nil{s.writeError(w,r,e);return}
	rev,revErr:=strconv.ParseInt(q.Get("revision"),10,64)
	gen,genErr:=strconv.ParseInt(q.Get("expected_generation"),10,64)
	if revErr!=nil||genErr!=nil||rev<=0||gen<=0{s.writeError(w,r,errInvalidArgument);return}
	out,err:=s.st.AICredentials.RevokeCredential(r.Context(),airegistry.Ref{ID:r.PathValue("id"),Revision:rev},gen,airegistry.Mutation{Actor:p.name,RequestID:requestID(r.Context())})
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,http.StatusOK,out)
}
