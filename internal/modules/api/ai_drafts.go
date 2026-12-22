package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

var errAIDraftsDisabled = newError(http.StatusServiceUnavailable, "not_enabled", "AI draft management is not enabled")

func aiDraftRoutes() []routeSpec {
	var routes []routeSpec
	for _, kind := range []airegistry.Kind{airegistry.Connections, airegistry.Models, airegistry.Profiles, airegistry.Strategies} {
		path := "/v1/ai/" + string(kind)
		for _, spec := range []struct {
			method, path string
			handler func(*Server, http.ResponseWriter, *http.Request, *principal, airegistry.Kind)
		}{
			{http.MethodGet, path, (*Server).listAIDrafts},
			{http.MethodPost, path, (*Server).saveAIDraft},
			{http.MethodGet, path+"/{id}", (*Server).getAIDraft},
			{http.MethodPatch, path+"/{id}", (*Server).saveAIDraft},
			{http.MethodDelete, path+"/{id}", (*Server).deleteAIDraft},
			{http.MethodGet,path+"/{id}/revisions",(*Server).listAIRevisions},
			{http.MethodGet,path+"/{id}/dependencies",(*Server).getAIDependencies},
		} {
			routes = append(routes, routeSpec{spec.method,spec.path,authAdmin,false,
				func(s *Server,w http.ResponseWriter,r *http.Request,p *principal) {
					spec.handler(s,w,r,p,kind)
				}})
		}
	}
	return routes
}

func (s *Server) aiDraftsOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.AIDrafts == nil {
		s.writeError(w,r,errAIDraftsDisabled)
		return false
	}
	return true
}

// No raw draft, endpoint or database error text enters the access log or
// response. The request ID is sufficient to correlate safe failure classes.
func (s *Server) aiDraftError(w http.ResponseWriter, r *http.Request, err error) {
	var e *apiError
	switch {
	case errors.Is(err,airegistry.ErrTestCapacity):
		e = newError(http.StatusTooManyRequests,"test_capacity_exhausted","test queue or rate limit reached")
	case errors.Is(err,airegistry.ErrTestMode):
		e = newError(http.StatusUnprocessableEntity,"test_mode_unsupported","test mode is not supported")
	case errors.Is(err,airegistry.ErrRuntimeUnavailable):
		e=newError(http.StatusConflict,"managed_runtime_unavailable","required managed runtime roles are not ready or have incompatible peers")
	case errors.Is(err,airegistry.ErrAIConfigDisabled):
		e = newError(http.StatusConflict,"ai_disabled","AI network dispatch is disabled")
	case errors.Is(err,airegistry.ErrDraftNotFound),errors.Is(err,airegistry.ErrTestNotFound),errors.Is(err,jobs.ErrNotFound):
		e = errNotFound
	case errors.Is(err,airegistry.ErrConflict), errors.Is(err,jobs.ErrConflict):
		e = newError(http.StatusConflict,"configuration_conflict","draft revision changed")
	case errors.Is(err,airegistry.ErrInUse):
		e = newError(http.StatusConflict,"resource_in_use","draft has retained dependencies")
	case errors.Is(err,airegistry.ErrNotConfigured):
		e = newError(http.StatusConflict,"profile_not_configured","no eligible profile in this configuration")
	case errors.Is(err,airegistry.ErrNotAllowed):
		e = newError(http.StatusForbidden,"profile_not_allowed","profile is not allowed by current policy")
	case errors.Is(err,airegistry.ErrIncompleteView):
		e = errUnavailable
	case errors.Is(err,airegistry.ErrIncompatible):
		e = newError(http.StatusConflict,"profile_incompatible","referenced draft has an incompatible binding")
	case errors.Is(err,aiendpoint.ErrNotAllowed):
		e = newError(http.StatusForbidden,"endpoint_not_allowed","destination or authentication is not approved")
	case errors.Is(err,airegistry.ErrCredentialMissing), errors.Is(err,airegistry.ErrCredentialRevoked):
		e = newError(http.StatusConflict,"credential_missing","credential is missing or revoked")
	case errors.Is(err,airegistry.ErrCredentialAuthority):
		e = newError(http.StatusServiceUnavailable,"credential_authority_unavailable","credential authority is unavailable")
	case errors.Is(err,airegistry.ErrCredentialInvalid), errors.Is(err,airegistry.ErrInvalidDraft), errors.Is(err,airegistry.ErrInvalidSelection), errors.Is(err,jobs.ErrInvalidArgument):
		e = errInvalidArgument
	case errors.Is(err,jobs.ErrRetryable):
		e = errUnavailable
	case errors.Is(err,context.Canceled), errors.Is(err,context.DeadlineExceeded):
		e = errTimeout
	default:
		e = errInternal
	}
	if e == errInternal {
		s.log.Error("AI draft operation failed","request_id",requestID(r.Context()),"code",e.code)
	}
	s.writeError(w,r,e)
}

// Strict JSON, including duplicate keys (case-insensitive because Go's
// struct decoder is case-insensitive), bounded nesting and trailing data.
type aiDraftBody struct {
	ID string `json:"id,omitempty"`
	ExpectedRevision int64 `json:"expected_revision,omitempty"`
	Definition airegistry.Definition `json:"definition"`
}

func uniqueDraftJSON(dec *json.Decoder, depth int) error {
	if depth > 16 {return fmt.Errorf("JSON depth")}
	t,err:=dec.Token()
	if err!=nil{return err}
	switch t {
	case json.Delim('{'):
		seen:=map[string]bool{}
		for dec.More(){
			key,err:=dec.Token()
			if err!=nil{return err}
			k,ok:=key.(string)
			if !ok||seen[strings.ToLower(k)]{return fmt.Errorf("duplicate JSON key")}
			seen[strings.ToLower(k)]=true
			if err:=uniqueDraftJSON(dec,depth+1);err!=nil{return err}
		}
		end,err:=dec.Token()
		if err!=nil||end!=json.Delim('}'){return fmt.Errorf("invalid JSON object")}
	case json.Delim('['):
		for dec.More(){if err:=uniqueDraftJSON(dec,depth+1);err!=nil{return err}}
		end,err:=dec.Token()
		if err!=nil||end!=json.Delim(']'){return fmt.Errorf("invalid JSON array")}
	}
	return nil
}

func (b *aiDraftBody) UnmarshalJSON(raw []byte) error {
	raw=bytes.TrimSpace(raw)
	if len(raw)==0||raw[0]!='{'{return fmt.Errorf("draft must be an object")}
	check:=json.NewDecoder(bytes.NewReader(raw))
	if err:=uniqueDraftJSON(check,0);err!=nil{return err}
	if _,err:=check.Token();err!=io.EOF{return fmt.Errorf("trailing JSON")}
	type plain aiDraftBody
	dec:=json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(b))
}

func (s *Server) saveAIDraft(w http.ResponseWriter,r *http.Request,p *principal,kind airegistry.Kind) {
	if !s.aiDraftsOn(w,r){return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q)}
	if e!=nil{s.writeError(w,r,e);return}
	var body aiDraftBody
	if e:=s.decodeJSON(w,r,&body);e!=nil{s.writeError(w,r,e);return}
	id,status:=body.ID,http.StatusCreated
	if r.Method==http.MethodPatch {
		id,status=r.PathValue("id"),http.StatusOK
		if body.ID!=""||body.ExpectedRevision<=0{s.writeError(w,r,errInvalidArgument);return}
	}else if body.ExpectedRevision!=0{s.writeError(w,r,errInvalidArgument);return}
	if !airegistry.ValidID(kind,id)||body.Definition.Validate(kind)!=nil{s.writeError(w,r,errInvalidArgument);return}
	got,err:=s.st.AIDrafts.SaveDraft(r.Context(),kind,id,body.ExpectedRevision,body.Definition,airegistry.Mutation{Actor:p.name,RequestID:requestID(r.Context())})
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,status,got)
}

func (s *Server) listAIDrafts(w http.ResponseWriter,r *http.Request,_ *principal,kind airegistry.Kind) {
	if !s.aiDraftsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"after","limit")}
	if e!=nil{s.writeError(w,r,e);return}
	limit:=s.opts.DefaultPageSize
	if q.Has("limit"){
		n,err:=strconv.Atoi(q.Get("limit"))
		if err!=nil||n<1||n>s.opts.MaxPageSize||n>100{s.writeError(w,r,errInvalidArgument);return}
		limit=n
	}
	if limit>100{limit=100}
	page,err:=s.st.AIDrafts.ListDrafts(r.Context(),kind,q.Get("after"),limit)
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,http.StatusOK,page)
}

func (s *Server) getAIDraft(w http.ResponseWriter,r *http.Request,_ *principal,kind airegistry.Kind) {
	if !s.aiDraftsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"revision")}
	if e!=nil{s.writeError(w,r,e);return}
	var rev int64
	if q.Has("revision"){
		n,err:=strconv.ParseInt(q.Get("revision"),10,64)
		if err!=nil||n<=0{s.writeError(w,r,errInvalidArgument);return}
		rev=n
	}
	got,err:=s.st.AIDrafts.GetDraft(r.Context(),kind,r.PathValue("id"),rev)
	if err!=nil{s.aiDraftError(w,r,err);return}
	s.writeJSON(w,r,http.StatusOK,got)
}

func (s *Server) deleteAIDraft(w http.ResponseWriter,r *http.Request,p *principal,kind airegistry.Kind) {
	if !s.aiDraftsOn(w,r){return}
	if e:=s.requireEmptyBody(w,r);e!=nil{s.writeError(w,r,e);return}
	q,e:=parseQuery(r)
	if e==nil{e=onlyParams(q,"expected_revision")}
	if e!=nil{s.writeError(w,r,e);return}
	rev,err:=strconv.ParseInt(q.Get("expected_revision"),10,64)
	if err!=nil||rev<=0{s.writeError(w,r,errInvalidArgument);return}
	err=s.st.AIDrafts.DeleteDraft(r.Context(),kind,r.PathValue("id"),rev,airegistry.Mutation{Actor:p.name,RequestID:requestID(r.Context())})
	if err!=nil{s.aiDraftError(w,r,err);return}
	w.Header().Set("Cache-Control","no-store")
	w.WriteHeader(http.StatusNoContent)
}
