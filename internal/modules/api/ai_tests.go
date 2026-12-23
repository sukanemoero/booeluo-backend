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

func aiTestRoutes() []routeSpec {
	out:=[]routeSpec{
		{http.MethodGet,"/v1/ai/tests",authAdmin,false,(*Server).listAITests},
		{http.MethodGet,"/v1/ai/tests/{id}",authAdmin,false,(*Server).getAITest},
		{http.MethodPost,"/v1/ai/tests/{id}/cancel",authAdmin,false,(*Server).cancelAITest},
		{http.MethodPost,"/v1/ai/connections/{id}/discover",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.enqueueAITest(w,r,p,airegistry.Connections,true)}},
	}
	for _,kind:=range []airegistry.Kind{airegistry.Connections,airegistry.Models,airegistry.Profiles,airegistry.Strategies}{
		out=append(out,routeSpec{http.MethodPost,"/v1/ai/"+string(kind)+"/{id}/test",authAdmin,false,func(s *Server,w http.ResponseWriter,r *http.Request,p *principal){s.enqueueAITest(w,r,p,kind,false)}})
	}
	return out
}

func(s *Server) aiTestsOn(w http.ResponseWriter,r *http.Request)bool{
	if s.st.AITests==nil{s.writeError(w,r,errAIDraftsDisabled);return false}
	return true
}

type aiTestBody struct{
	ExpectedRevision int64 `json:"expected_revision"`
	Mode string `json:"mode"`
	AllowExternal bool `json:"allow_external,omitempty"`
	FixtureID string `json:"fixture_id,omitempty"`
	AllowBillable bool `json:"allow_billable,omitempty"`
	TestProfile airegistry.Ref `json:"test_profile,omitempty"`
}

func(b *aiTestBody) UnmarshalJSON(raw []byte)error{
	raw=bytes.TrimSpace(raw)
	if len(raw)==0||raw[0]!='{'{return fmt.Errorf("test request must be an object")}
	check:=json.NewDecoder(bytes.NewReader(raw))
	if err:=uniqueDraftJSON(check,0);err!=nil{return err}
	if _,err:=check.Token();err!=io.EOF{return fmt.Errorf("trailing JSON")}
	type plain aiTestBody
	dec:=json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(b))
}

func(s *Server) enqueueAITest(w http.ResponseWriter,r *http.Request,p *principal,kind airegistry.Kind,discovery bool){
	if !s.aiTestsOn(w,r){return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q)}
	if e!=nil{s.writeError(w,r,e);return}
	var body aiTestBody
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	keys:=r.Header.Values("Idempotency-Key")
	if len(keys)!=1{s.writeError(w,r,errInvalidArgument);return}
	if discovery&&body.Mode!="probe"{s.writeError(w,r,errInvalidArgument);return}
	req:=airegistry.TestRequest{Actor:p.name,Key:keys[0],Kind:kind,Resource:airegistry.Ref{ID:r.PathValue("id"),Revision:body.ExpectedRevision},Mode:body.Mode,AllowExternal:body.AllowExternal,Discovery:discovery,FixtureID:body.FixtureID,AllowBillable:body.AllowBillable,TestProfile:body.TestProfile}
	result,created,err:=s.st.AITests.EnqueueTest(r.Context(),req)
	if err!=nil{s.aiDraftError(w,r,err);return}
	status:=http.StatusAccepted
	if !created{status=http.StatusOK}
	w.Header().Set("Cache-Control","no-store")
	w.Header().Set("Location","/v1/ai/tests/"+strconv.FormatInt(result.ID,10))
	s.writeJSON(w,r,status,result)
}

func(s *Server) listAITests(w http.ResponseWriter,r *http.Request,_ *principal){
	if !s.aiTestsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"before","limit")}
	if e!=nil{s.writeError(w,r,e);return}
	var before int64
	if q.Has("before"){
		v,err:=strconv.ParseInt(q.Get("before"),10,64)
		if err!=nil||v<=0{s.writeError(w,r,errInvalidArgument);return}
		before=v
	}
	limit:=min(s.opts.DefaultPageSize,100)
	if q.Has("limit"){
		v,err:=strconv.Atoi(q.Get("limit"))
		if err!=nil||v<1||v>100||v>s.opts.MaxPageSize{s.writeError(w,r,errInvalidArgument);return}
		limit=v
	}
	out,err:=s.st.AITests.ListTests(r.Context(),before,limit)
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store")
	s.writeJSON(w,r,http.StatusOK,out)
}

func(s *Server) getAITest(w http.ResponseWriter,r *http.Request,_ *principal){s.aiTestAction(w,r,false)}
func(s *Server) cancelAITest(w http.ResponseWriter,r *http.Request,_ *principal){s.aiTestAction(w,r,true)}

func(s *Server) aiTestAction(w http.ResponseWriter,r *http.Request,cancel bool){
	if !s.aiTestsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q)}
	if e!=nil{s.writeError(w,r,e);return}
	id,err:=strconv.ParseInt(r.PathValue("id"),10,64)
	if err!=nil||id<=0{s.writeError(w,r,errInvalidArgument);return}
	var out airegistry.TestRecord
	if cancel{out,err=s.st.AITests.CancelTest(r.Context(),id)}else{out,err=s.st.AITests.GetTest(r.Context(),id)}
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store")
	s.writeJSON(w,r,http.StatusOK,out)
}
