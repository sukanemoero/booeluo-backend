package retrieval

import (
	"context"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// ctxStore fails like the database does once the request context is gone.
type ctxStore struct {
	Store
	saved *knowledge.RerankRun
}

func (s *ctxStore) RerankMaterial(context.Context, knowledge.Viewer, string) ([]knowledge.RerankMaterial, error) {
	return []knowledge.RerankMaterial{
		{CandidateID: "11111111-1111-4111-8111-111111111111", Caption: "a girl in a hood", Ref: content.RevisionRef{AssetID: "a", Revision: 1}},
		{CandidateID: "22222222-2222-4222-8222-222222222222", Caption: "a winter field", Ref: content.RevisionRef{AssetID: "b", Revision: 1}},
	}, nil
}

func (s *ctxStore) SaveRerankRun(ctx context.Context, _ string, _ [32]byte, run knowledge.RerankRun, _ int) (knowledge.RerankRun, error) {
	if err := ctx.Err(); err != nil {
		return knowledge.RerankRun{}, err
	}
	s.saved = &run
	return run, nil
}

// hungReranker never answers: it returns only when its context ends, the
// way the free text reranker behaved in the live c1-smoke.
type hungReranker struct{}

func (hungReranker) Capabilities(context.Context, string) (rerank.Capabilities, error) {
	return rerank.Capabilities{TextToText: true}, nil
}

func (hungReranker) Rerank(ctx context.Context, _ rerank.Request) (rerank.Response, error) {
	<-ctx.Done()
	return rerank.Response{}, ctx.Err()
}

// Regression (live c1-smoke, request ebef9e32): a hung optional reranker
// used the whole 20s request deadline, the rerank run could not be stored
// and the text search answered 503. The search must instead store and
// return the fallback while the request still has time left.
func TestSearchSurvivesHungOptionalReranker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rerankSaveReserve+1500*time.Millisecond)
	defer cancel()
	st := &ctxStore{}
	s := New(st, nil, hungReranker{})
	set := knowledge.CandidateSet{ID: "33333333-3333-4333-8333-333333333333", Principal: "client", QueryKind: "text"}
	opts := &knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "or-nemotron-rerank-v1"}
	res, err := s.withRerank(ctx, knowledge.Viewer{Principal: "client"}, set, opts, "an anime illustration of a girl")
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if st.saved == nil || res.Rerank == nil {
		t.Fatal("rerank run was not stored")
	}
	if res.Rerank.Status != knowledge.RerankFallback || res.Rerank.ErrorCode != "timeout" {
		t.Fatalf("status %s code %s, want fallback timeout", res.Rerank.Status, res.Rerank.ErrorCode)
	}
	if ctx.Err() != nil {
		t.Fatal("request deadline was used up by the reranker")
	}
}
