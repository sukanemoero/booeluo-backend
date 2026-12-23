package api

import(
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

type relationshipReader interface{
	Relationships(context.Context,knowledge.Viewer,string,string,string,int)(views.RelationshipPage,error)
}
func(s *Server)getRelationships(w http.ResponseWriter,r *http.Request,p *principal){
	id,ok:=s.validID(w,r);if !ok{return}
	port,ok:=s.st.AssetDetails.(relationshipReader);if !ok{s.writeError(w,r,errNotEnabled);return}
	q,e:=parseQuery(r);if e==nil{e=onlyParams(q,"after","limit","type")}
	if e!=nil{s.writeError(w,r,e);return}
	limit,e:=intParam(q,"limit",s.opts.DefaultPageSize,1,min(100,s.opts.MaxPageSize));if e!=nil{s.writeError(w,r,e);return}
	after:=strings.ToLower(q.Get("after"));if q.Has("after")&&!uuidRe.MatchString(after){s.writeError(w,r,badRequest("invalid_parameter","invalid relationship cursor"));return}
	kind:=q.Get("type")
	switch kind{case "","PIXEL_EQUIVALENT","METADATA_VARIANT_OF","FORMAT_VARIANT_OF","RESOLUTION_VARIANT_OF","COMPRESSION_VARIANT_OF","CROP_OF","SIMILAR_VISUAL":default:s.writeError(w,r,badRequest("invalid_parameter","unsupported relationship type"));return}
	page,err:=port.Relationships(r.Context(),viewer(p),id,after,kind,limit)
	if errors.Is(err,jobs.ErrNotFound){s.writeError(w,r,errNotFound);return}
	if err!=nil{s.storeError(w,r,"image relationships",err);return}
	s.writeJSON(w,r,http.StatusOK,page)
}
