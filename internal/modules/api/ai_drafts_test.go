package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

type draftTestStore struct {
	airegistry.DraftStore
	calls int
}

func (s *draftTestStore) SaveDraft(_ context.Context, kind airegistry.Kind, id string, expected int64, def airegistry.Definition, mutation airegistry.Mutation) (airegistry.Draft,error) {
	s.calls++
	if mutation.Actor!="admin"||mutation.RequestID==""{return airegistry.Draft{},airegistry.ErrInvalidDraft}
	return airegistry.Draft{Kind:kind,ID:id,Revision:expected+1,Definition:def},nil
}

func TestAIDraftSaveAuthorizationAndStrictJSON(t *testing.T) {
	h:=newHarness(t,nil)
	valid:=`{"id":"example","definition":{"connection":{"dialect":"openai_compatible","target":"custom","base_url":"https://example.test/v1","auth":"api_key","billing":"estimated","budget_account_id":"test"}}}`
	target:="/v1/ai/connections"
	if rec:=h.do("POST",target,adminToken,valid,nil);rec.Code!=http.StatusServiceUnavailable{t.Fatalf("disabled: %d",rec.Code)}
	store:=&draftTestStore{}
	h.srv.st.AIDrafts=store
	for _,tc:=range []struct{token,body string; want int}{
		{"",valid,401},
		{clientToken,valid,403},
		{adminToken,`{"id":"a","ID":"b","definition":{}}`,400},
		{adminToken,`{"id":"a","definition":{"connection":{"auth":"none","auth":"api_key"}}}`,400},
		{adminToken,`{"id":"a","definition":{"connection":{"api_key":"secret"}}}`,400},
		{adminToken,valid,201},
	}{
		rec:=h.do("POST",target,tc.token,tc.body,nil)
		if rec.Code!=tc.want{t.Fatalf("status=%d want=%d body=%s",rec.Code,tc.want,rec.Body)}
	}
	if store.calls!=1{t.Fatalf("dispatched %d writes, want 1",store.calls)}
}
