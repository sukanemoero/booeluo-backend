package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

const (
	setID  = "22222222-2222-4222-8222-222222222222"
	candA  = "33333333-3333-4333-8333-333333333331"
	candB  = "33333333-3333-4333-8333-333333333332"
	runID  = "44444444-4444-4444-8444-444444444444"
	nodeID = "55555555-5555-4555-8555-555555555555"
)

// fakeKnowledge records the last viewer and returns scripted results.
type fakeKnowledge struct {
	viewer    knowledge.Viewer
	text      knowledge.TextSearch
	err       error
	rerank    *knowledge.RerankRun
	set       knowledge.CandidateSet
	hidden    int
	proj      knowledge.Projection
	decisions []bool
}

func (f *fakeKnowledge) result() knowledge.SearchResult {
	return knowledge.SearchResult{Set: f.set, Rerank: f.rerank}
}

func (f *fakeKnowledge) SearchText(_ context.Context, v knowledge.Viewer, req knowledge.TextSearch) (knowledge.SearchResult, error) {
	f.viewer, f.text = v, req
	return f.result(), f.err
}

func (f *fakeKnowledge) SearchImage(_ context.Context, v knowledge.Viewer, _ knowledge.ImageSearch) (knowledge.SearchResult, error) {
	f.viewer = v
	return f.result(), f.err
}

func (f *fakeKnowledge) SearchHybrid(_ context.Context, v knowledge.Viewer, _ knowledge.HybridSearch) (knowledge.SearchResult, error) {
	f.viewer = v
	return f.result(), f.err
}

func (f *fakeKnowledge) CandidateSet(_ context.Context, v knowledge.Viewer, id string) (knowledge.CandidateSet, int, error) {
	f.viewer = v
	if id != setID {
		return knowledge.CandidateSet{}, 0, fmt.Errorf("%w: set", jobs.ErrNotFound)
	}
	return f.set, f.hidden, f.err
}

func (f *fakeKnowledge) Rerank(_ context.Context, v knowledge.Viewer, _ string, _ knowledge.RerankOptions) (knowledge.RerankRun, error) {
	f.viewer = v
	if f.rerank == nil {
		return knowledge.RerankRun{}, f.err
	}
	return *f.rerank, f.err
}

func (f *fakeKnowledge) Observations(context.Context, knowledge.Viewer, string, int, int) ([]knowledge.ObservationView, error) {
	return []knowledge.ObservationView{{ID: candA, Kind: "tag", Value: []byte(`{"tag":"cat"}`), ScoreKind: "none"}}, f.err
}

func (f *fakeKnowledge) AddHumanObservation(_ context.Context, v knowledge.Viewer, _ string, _ int, _ knowledge.HumanObservation) (string, knowledge.RebuildResult, error) {
	f.viewer = v
	return candA, knowledge.RebuildResult{Changed: true, Snapshot: knowledge.SnapshotView{Content: []byte(`{}`)}}, f.err
}

func (f *fakeKnowledge) CurrentSnapshot(context.Context, knowledge.Viewer, string, int) (knowledge.SnapshotView, error) {
	return knowledge.SnapshotView{ID: candA, Content: []byte(`{"tags":[]}`)}, f.err
}

func (f *fakeKnowledge) RebuildSnapshot(context.Context, knowledge.Viewer, string, int) (knowledge.RebuildResult, error) {
	return knowledge.RebuildResult{Snapshot: knowledge.SnapshotView{Content: []byte(`{}`)}}, f.err
}

func (f *fakeKnowledge) BuildSimilarity(context.Context, string, int) (string, int, error) {
	return runID, 3, f.err
}

func (f *fakeKnowledge) Neighborhood(_ context.Context, v knowledge.Viewer, q knowledge.NeighborhoodQuery) (knowledge.Subgraph, error) {
	f.viewer = v
	if err := q.Validate(); err != nil {
		return knowledge.Subgraph{}, err
	}
	return knowledge.Subgraph{Center: q.NodeID, Hops: q.Hops, Nodes: []knowledge.Node{{ID: q.NodeID, Type: "image"}}}, f.err
}

func (f *fakeKnowledge) Project(_ context.Context, v knowledge.Viewer, _ knowledge.ProjectionRequest) (knowledge.Projection, error) {
	f.viewer = v
	return f.proj, f.err
}

func (f *fakeKnowledge) Projection(_ context.Context, v knowledge.Viewer, _ string) (knowledge.Projection, error) {
	f.viewer = v
	return f.proj, f.err
}

func (f *fakeKnowledge) ReviewItem(_ context.Context, _ knowledge.Viewer, id string) (knowledge.ReviewItem, error) {
	if id != candA {
		return knowledge.ReviewItem{}, jobs.ErrNotFound
	}
	return knowledge.ReviewItem{ID: id, Kind: "entity_merge", Payload: []byte(`{}`), State: "open", EvidenceVersion: "e1"}, f.err
}

func (f *fakeKnowledge) ReviewItems(ctx context.Context, v knowledge.Viewer, _ knowledge.ReviewQuery) ([]knowledge.ReviewItem, error) {
	it, err := f.ReviewItem(ctx, v, candA)
	return []knowledge.ReviewItem{it}, err
}

func (f *fakeKnowledge) DecideReview(_ context.Context, v knowledge.Viewer, id string, d knowledge.ReviewDecision) (knowledge.ReviewItem, *knowledge.EntityChange, error) {
	f.viewer = v
	f.decisions = append(f.decisions, d.Approve)
	if d.ExpectedEvidenceVersion != "" && d.ExpectedEvidenceVersion != "e1" {
		return knowledge.ReviewItem{}, nil, knowledge.ErrReviewEvidenceChanged
	}
	now := time.Now()
	state := "rejected"
	if d.Approve {
		state = "approved"
	}
	return knowledge.ReviewItem{ID: id, Kind: "entity_merge", Payload: []byte(`{}`), State: state, DecidedBy: v.Principal, DecidedAt: &now,
			EvidenceVersion: "e1"},
		&knowledge.EntityChange{Action: "merge"}, f.err
}

func (f *fakeKnowledge) MergeEntities(context.Context, knowledge.Viewer, string, string, string) (knowledge.EntityChange, error) {
	return knowledge.EntityChange{Action: "merge"}, f.err
}

func (f *fakeKnowledge) SplitEntity(context.Context, knowledge.Viewer, string, knowledge.SplitRequest) (knowledge.EntityChange, error) {
	return knowledge.EntityChange{Action: "split"}, f.err
}

func newKnowledgeHarness(t *testing.T, k KnowledgeService) *harness {
	t.Helper()
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	opts := testOptions()
	opts.MaxBodyBytes = 4096
	opts.Now = h.clock.Now
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store,
		Heartbeats: h.store, Knowledge: k}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h
}

func sampleSet() knowledge.CandidateSet {
	return knowledge.CandidateSet{ID: setID, QueryKind: "text", TopK: 2, Candidates: []knowledge.Candidate{
		{ID: candA, Ordinal: 0, AssetID: assetID, Revision: 1, Components: []knowledge.Component{{Origin: "text", Distance: 0.1}}},
		{ID: candB, Ordinal: 1, AssetID: assetID, Revision: 1, Components: []knowledge.Component{{Origin: "text", Distance: 0.2}}},
	}}
}

func TestKnowledgeRoutesNotEnabled(t *testing.T) {
	h := newHarness(t, nil)
	rec := h.do("POST", "/v1/search/text", clientToken, `{}`, nil)
	if rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != "not_enabled" {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestKnowledgeAuthorization(t *testing.T) {
	f := &fakeKnowledge{set: sampleSet()}
	h := newKnowledgeHarness(t, f)
	if rec := h.do("POST", "/v1/search/text", "", `{}`, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	admin := []struct{ method, path, body string }{
		{"POST", "/v1/assets/" + assetID + "/observations", `{"kind":"tag","value":{"tag":"x","action":"reject"}}`},
		{"POST", "/v1/assets/" + assetID + "/snapshot/rebuild", ""},
		{"POST", "/v1/graph/similarity/rebuild", `{"space_id":"s","k":3}`},
		{"POST", "/v1/atlas/projections", `{"space_id":"s"}`},
		{"GET", "/v1/review/items", ""},
		{"GET", "/v1/review/items/" + candA, ""},
		{"POST", "/v1/review/items/" + candA + "/approve", ""},
		{"POST", "/v1/review/items/" + candA + "/reject", ""},
		{"POST", "/v1/review/entities/merge", `{"from":"` + candA + `","into":"` + candB + `"}`},
		{"POST", "/v1/review/entities/" + candA + "/split", `{"display_name":"x"}`},
	}
	for _, r := range admin {
		if rec := h.do(r.method, r.path, clientToken, r.body, nil); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s as client: %d", r.method, r.path, rec.Code)
		}
		if rec := h.do(r.method, r.path, adminToken, r.body, nil); rec.Code/100 != 2 {
			t.Errorf("%s %s as admin: %d %s", r.method, r.path, rec.Code, rec.Body)
		}
	}
	// Client routes pass the caller as a non-admin viewer.
	rec := h.do("GET", "/v1/graph/nodes/"+nodeID+"/neighborhood?hops=2&max_nodes=10", clientToken, "", nil)
	if rec.Code != 200 || f.viewer.Principal != "client" || f.viewer.Admin {
		t.Fatalf("neighborhood %d viewer %+v", rec.Code, f.viewer)
	}
	if rec := h.do("GET", "/v1/graph/nodes/"+nodeID+"/neighborhood?hops=3", clientToken, "", nil); rec.Code != 400 {
		t.Fatalf("hops bound: %d", rec.Code)
	}
	if rec := h.do("GET", "/v1/graph/nodes/"+nodeID+"/neighborhood?bogus=1", clientToken, "", nil); rec.Code != 400 {
		t.Fatalf("unknown parameter: %d", rec.Code)
	}
}

func TestSearchResponseAndRerankStates(t *testing.T) {
	f := &fakeKnowledge{set: sampleSet()}
	h := newKnowledgeHarness(t, f)
	body := `{"space_id":"s1","query_profile_id":"q1","text":"red cat","top_k":2,"rerank":{"strategy":"text_query","profile_id":"rr"}}`

	// Optional rerank fell back: 200, degraded, retrieval order kept.
	f.rerank = &knowledge.RerankRun{ID: runID, SetID: setID, Strategy: knowledge.StrategyTextQuery, Status: knowledge.RerankFallback,
		ErrorCode: "rate_limited", ErrorClass: "transient", ScoreDirection: "higher_is_better", TopN: 2}
	f.set.Reranks = []knowledge.RerankRun{*f.rerank}
	rec := h.do("POST", "/v1/search/text", clientToken, body, nil)
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	var out searchView
	decode(t, rec, &out)
	if out.Rerank == nil || !out.Rerank.Degraded || out.Rerank.Status != "fallback" || out.Rerank.ErrorCode != "rate_limited" ||
		out.Set.RankingSource != "retrieval" || strings.Join(out.Set.Ranking, ",") != candA+","+candB {
		t.Fatalf("fallback view %+v", out)
	}
	if f.text.Rerank == nil || f.text.Rerank.Strategy != knowledge.StrategyTextQuery || f.text.Text != "red cat" {
		t.Fatalf("request mapping %+v", f.text)
	}
	// Successful rerank reorders the presented ranking; distances stay.
	f.rerank = &knowledge.RerankRun{ID: runID, SetID: setID, Status: knowledge.RerankSucceeded, ScoreDirection: "higher_is_better",
		Scores: []knowledge.RerankScore{{CandidateID: candB, Rank: 0, Score: 2}, {CandidateID: candA, Rank: 1, Score: 1}}}
	f.set.Reranks = []knowledge.RerankRun{*f.rerank}
	rec = h.do("POST", "/v1/search/text", clientToken, body, nil)
	decode(t, rec, &out)
	if out.Set.RankingSource != "rerank:"+runID || out.Set.Ranking[0] != candB || out.Set.Candidates[0].Components[0].Distance != 0.1 ||
		out.Rerank.Degraded {
		t.Fatalf("rerank view %+v", out.Set)
	}
	// Required rerank failed: 502 with the persisted run.
	f.rerank = &knowledge.RerankRun{ID: runID, SetID: setID, Status: knowledge.RerankFailed, ErrorCode: "capability_unavailable", Required: true}
	f.err = fmt.Errorf("%w: capability_unavailable", knowledge.ErrRerankFailed)
	rec = h.do("POST", "/v1/search/text", clientToken, body, nil)
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), `"rerank_failed"`) ||
		!strings.Contains(rec.Body.String(), `"capability_unavailable"`) {
		t.Fatalf("required failure %d %s", rec.Code, rec.Body)
	}
}

func TestKnowledgeErrorMapping(t *testing.T) {
	cases := map[error]struct {
		status int
		code   string
	}{
		knowledge.ErrIncompatibleSpace:                          {422, "incompatible_space"},
		knowledge.ErrNoCaption:                                  {422, "no_caption"},
		fmt.Errorf("%w: x", knowledge.ErrCapabilityUnavailable): {503, "capability_unavailable"},
		fmt.Errorf("%w: x", jobs.ErrNotFound):                   {404, "not_found"},
		fmt.Errorf("%w: x", jobs.ErrConflict):                   {409, "conflict"},
		fmt.Errorf("%w: x", jobs.ErrInputInvalidated):           {409, "input_invalidated"},
		fmt.Errorf("%w: top_k", jobs.ErrInvalidArgument):        {400, "invalid_argument"},
		errors.New("secret internal detail /var/lib/x"):         {500, "internal_error"},
	}
	for err, want := range cases {
		f := &fakeKnowledge{set: sampleSet(), err: err}
		h := newKnowledgeHarness(t, f)
		rec := h.do("POST", "/v1/search/image", clientToken, `{"space_id":"s","asset_id":"`+assetID+`"}`, nil)
		if rec.Code != want.status || errCode(t, rec) != want.code || strings.Contains(rec.Body.String(), "/var/lib") {
			t.Errorf("%v: %d %s", err, rec.Code, rec.Body)
		}
	}
	h := newKnowledgeHarness(t, &fakeKnowledge{})
	if rec := h.do("POST", "/v1/search/text", clientToken, `{"bogus":1}`, nil); rec.Code != 400 || errCode(t, rec) != "unknown_field" {
		t.Fatalf("strict decode %d", rec.Code)
	}
	if rec := h.do("POST", "/v1/search/hybrid", clientToken,
		`{"text":{"space_id":"s","query_profile_id":"q","text":"x","rerank":{"strategy":"text_query","profile_id":"r"}},"image":{"space_id":"s","asset_id":"`+assetID+`"}}`, nil); rec.Code != 400 {
		t.Fatalf("nested rerank accepted: %d", rec.Code)
	}
}

func TestCandidateSetAndProjectionViews(t *testing.T) {
	f := &fakeKnowledge{set: sampleSet(), hidden: 1, proj: knowledge.Projection{ID: runID, SpaceID: "s", Algorithm: "pca2d.v1",
		Params: []byte(`{}`), Status: knowledge.ProjectionInsufficient, InputCount: 3, MinPoints: 5, InputDigest: "ab"}}
	h := newKnowledgeHarness(t, f)
	rec := h.do("GET", "/v1/search/sets/"+setID, clientToken, "", nil)
	var sv candidateSetView
	decode(t, rec, &sv)
	if rec.Code != 200 || sv.HiddenCandidates != 1 || len(sv.Candidates) != 2 || sv.Candidates[0].Components[0].ScoreKind != "distance" {
		t.Fatalf("%d %+v", rec.Code, sv)
	}
	if rec := h.do("GET", "/v1/search/sets/"+candA, clientToken, "", nil); rec.Code != 404 {
		t.Fatalf("unknown set %d", rec.Code)
	}
	rec = h.do("GET", "/v1/atlas/projections/"+runID, clientToken, "", nil)
	var pv projectionView
	decode(t, rec, &pv)
	if pv.Status != "insufficient_data" || len(pv.Points) != 0 || pv.InputCount != nil || pv.InputDigest != "" ||
		!strings.Contains(pv.Note, "insufficient") {
		t.Fatalf("client projection view %+v", pv)
	}
	rec = h.do("GET", "/v1/atlas/projections/"+runID, adminToken, "", nil)
	decode(t, rec, &pv)
	if pv.InputCount == nil || *pv.InputCount != 3 {
		t.Fatalf("admin projection view %+v", pv)
	}
	rec = h.do("POST", "/v1/review/items/"+candA+"/reject", adminToken, `{"note":"different characters"}`, nil)
	if rec.Code != 200 || len(f.decisions) != 1 || f.decisions[0] {
		t.Fatalf("reject %d %v", rec.Code, f.decisions)
	}
}
