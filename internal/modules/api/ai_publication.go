package api

import (
    "net/http"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func(s *Server) activeAIConfiguration(w http.ResponseWriter,r *http.Request,_ *principal){
    if !s.aiConfigurationParams(w,r,true){return}
    pub,ok:=s.st.AIConfigurations.(airegistry.Publisher)
    if !ok{s.writeError(w,r,errAIDraftsDisabled);return}
    out,err:=pub.ActiveConfiguration(r.Context());if err!=nil{s.aiDraftError(w,r,err);return}
    w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}
func(s *Server) publishAIConfiguration(w http.ResponseWriter,r *http.Request,p *principal,rollback bool){
    if !s.aiConfigurationParams(w,r,false){return}
    pub,ok:=s.st.AIConfigurations.(airegistry.Publisher)
    if !ok{s.writeError(w,r,errAIDraftsDisabled);return}
    var body strictConfigurationBody[struct{
        Source int64 `json:"source_revision"`
        Expected *int64 `json:"expected_active_revision"`
    }]
    if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
    if body.Value.Source<=0||body.Value.Expected==nil||*body.Value.Expected<0{s.writeError(w,r,errInvalidArgument);return}
    out,err:=pub.PublishConfiguration(r.Context(),airegistry.PublicationRequest{SourceRevision:body.Value.Source,ExpectedActiveRevision:*body.Value.Expected},rollback,p.name)
    if err!=nil{s.aiDraftError(w,r,err);return}
    w.Header().Set("Cache-Control","no-store");s.writeJSON(w,r,http.StatusOK,out)
}
