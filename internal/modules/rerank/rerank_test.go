package rerank_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank/mock"
)

const (
	c1 = "00000000-0000-4000-8000-000000000001"
	c2 = "00000000-0000-4000-8000-000000000002"
	c3 = "00000000-0000-4000-8000-000000000003"
	ob = "00000000-0000-4000-8000-0000000000aa"
)

func cands() []rerank.Input {
	ref := &content.RevisionRef{AssetID: c1, Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	return []rerank.Input{
		{CandidateID: c1, Text: "a red cat", Image: ref},
		{CandidateID: c2, Text: "blue sky over sea", Image: ref},
		{CandidateID: c3, Text: "red cat on a red sofa", Image: ref},
	}
}

func textPlan() rerank.Plan {
	return rerank.Plan{ProfileID: "rr-mock", Query: rerank.Query{Strategy: knowledge.StrategyTextQuery, Text: "red cat"},
		Candidates: cands()}
}

func TestRunTextQueryMapsScoresToCandidateIDs(t *testing.T) {
	m := &mock.Reranker{Caps: rerank.Capabilities{TextToText: true}}
	out, err := rerank.Run(context.Background(), m, textPlan())
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != knowledge.RerankSucceeded || out.Capability != rerank.TextToText || len(out.Scores) != 3 {
		t.Fatalf("outcome %+v", out)
	}
	if out.Scores[0].CandidateID != c3 || out.Scores[1].CandidateID != c1 || out.Scores[2].CandidateID != c2 {
		t.Fatalf("order %+v", out.Scores)
	}
	for i, s := range out.Scores {
		if s.Rank != i {
			t.Fatalf("rank %+v", s)
		}
	}
	if len(m.Requests) != 1 || m.Requests[0].Documents[0].Image != nil {
		t.Fatalf("text-only request must not carry images: %+v", m.Requests)
	}
}

func TestRunCapabilityChecks(t *testing.T) {
	// Text->text support does not establish text->image.
	m := &mock.Reranker{Caps: rerank.Capabilities{TextToText: true}}
	p := textPlan()
	p.WithImages = true
	out, err := rerank.Run(context.Background(), m, p)
	if err != nil || out.Status != knowledge.RerankFallback || out.ErrorCode != "capability_unavailable" ||
		out.ErrorClass != jobs.ClassUnsupportedCapability || out.Capability != rerank.TextToMixed {
		t.Fatalf("outcome %+v err %v", out, err)
	}
	if len(m.Requests) != 0 {
		t.Fatal("a request was sent without the capability")
	}
	// Mixed documents require text_to_mixed; image-only text_to_image.
	m.Caps = rerank.Capabilities{TextToImage: true}
	for i := range p.Candidates {
		p.Candidates[i].Text = ""
	}
	out, err = rerank.Run(context.Background(), m, p)
	if err != nil || out.Status != knowledge.RerankSucceeded || out.Capability != rerank.TextToImage {
		t.Fatalf("outcome %+v err %v", out, err)
	}
	// Required rerank without capability fails loudly.
	p.Required = true
	m.Caps = rerank.Capabilities{TextToText: true}
	out, err = rerank.Run(context.Background(), m, p)
	if !errors.Is(err, knowledge.ErrRerankFailed) || out.Status != knowledge.RerankFailed {
		t.Fatalf("required: %+v %v", out, err)
	}
}

func TestRunFallbackIsReportedNeverSilent(t *testing.T) {
	cases := map[string]struct {
		m    *mock.Reranker
		code string
		cls  jobs.FailureClass
	}{
		"transport": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Err: errors.New("dial")}, "rerank_error", jobs.ClassTransient},
		"classified": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true},
			Err: &rerank.Error{Code: "rate_limited", Class: jobs.ClassTransient}}, "rate_limited", jobs.ClassTransient},
		"bad code": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true},
			Err: &rerank.Error{Code: "Bad Code!", Class: jobs.ClassTransient}}, "rerank_error", jobs.ClassTransient},
		"caps": {&mock.Reranker{CapsErr: &rerank.Error{Code: "auth_failed", Class: jobs.ClassBlockedAuthPaymentConfig}},
			"auth_failed", jobs.ClassBlockedAuthPaymentConfig},
		"dup index": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Respond: func(rerank.Request) rerank.Response {
			return rerank.Response{Results: []rerank.Result{{Index: 0, Score: 1}, {Index: 0, Score: 0.5}}}
		}}, "invalid_response", jobs.ClassDataIntegrity},
		"out of range": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Respond: func(rerank.Request) rerank.Response {
			return rerank.Response{Results: []rerank.Result{{Index: 3, Score: 1}}}
		}}, "invalid_response", jobs.ClassDataIntegrity},
		"nan": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Respond: func(rerank.Request) rerank.Response {
			return rerank.Response{Results: []rerank.Result{{Index: 1, Score: math.NaN()}}}
		}}, "invalid_response", jobs.ClassDataIntegrity},
		"empty": {&mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Respond: func(rerank.Request) rerank.Response {
			return rerank.Response{}
		}}, "invalid_response", jobs.ClassDataIntegrity},
	}
	for name, tc := range cases {
		out, err := rerank.Run(context.Background(), tc.m, textPlan())
		if err != nil || out.Status != knowledge.RerankFallback || out.ErrorCode != tc.code || out.ErrorClass != tc.cls || len(out.Scores) != 0 {
			t.Errorf("%s: %+v %v", name, out, err)
		}
	}
	out, err := rerank.Run(context.Background(), nil, textPlan())
	if err != nil || out.Status != knowledge.RerankFallback || out.ErrorCode != "reranker_not_configured" {
		t.Errorf("nil port: %+v %v", out, err)
	}
}

func TestRunTopNBoundsResponse(t *testing.T) {
	m := &mock.Reranker{Caps: rerank.Capabilities{TextToText: true}, Respond: func(rerank.Request) rerank.Response {
		return rerank.Response{Results: []rerank.Result{{Index: 0, Score: 1}, {Index: 1, Score: 1}, {Index: 2, Score: 1}}}
	}}
	p := textPlan()
	p.TopN = 2
	out, _ := rerank.Run(context.Background(), m, p)
	if out.Status != knowledge.RerankFallback || out.ErrorCode != "invalid_response" {
		t.Fatalf("more results than top_n accepted: %+v", out)
	}
	m.Respond = nil
	out, _ = rerank.Run(context.Background(), m, p)
	if out.Status != knowledge.RerankSucceeded || len(out.Scores) != 2 || m.Requests[len(m.Requests)-1].TopN != 2 {
		t.Fatalf("%+v", out)
	}
	// Ties keep the original candidate order.
	m.Respond = func(rerank.Request) rerank.Response {
		return rerank.Response{Results: []rerank.Result{{Index: 2, Score: 1}, {Index: 0, Score: 1}}}
	}
	out, _ = rerank.Run(context.Background(), m, p)
	if out.Scores[0].CandidateID != c1 || out.Scores[1].CandidateID != c3 {
		t.Fatalf("tie order %+v", out.Scores)
	}
}

func TestQueryValidation(t *testing.T) {
	bad := []rerank.Query{
		{Strategy: knowledge.StrategyTextQuery, Text: ""},
		{Strategy: knowledge.StrategyTextQuery, Text: "x", CaptionObservationID: ob},
		{Strategy: knowledge.StrategyCaptionAssisted, Text: "a caption"},
		{Strategy: "image_query", Text: "x"},
		{Strategy: knowledge.StrategyTextQuery, Text: "bad\x00"},
	}
	for _, q := range bad {
		if err := q.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%+v accepted", q)
		}
	}
	ok := rerank.Query{Strategy: knowledge.StrategyCaptionAssisted, Text: "a caption", CaptionObservationID: ob}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	p := textPlan()
	p.Candidates[1].CandidateID = c1
	if _, err := rerank.Run(context.Background(), &mock.Reranker{}, p); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatal("duplicate candidate IDs accepted")
	}
}
