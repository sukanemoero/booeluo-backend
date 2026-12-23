package retrieval

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

type multiStore struct {
	Store
	spaces  map[string]vectors.Space
	members map[string]vectors.Member
	hits    map[string][]vectors.Hit
	queries []vectors.Query
	viewers []knowledge.Viewer
	saved   []knowledge.NewCandidateSet
	hidden  int
}

func (s *multiStore) Space(_ context.Context, id string) (vectors.Space, [32]byte, error) {
	sp, ok := s.spaces[id]
	if !ok {
		return sp, [32]byte{}, jobs.ErrNotFound
	}
	return sp, sp.Fingerprint(), nil
}
func (s *multiStore) Member(_ context.Context, space, profile string) (vectors.Member, error) {
	m, ok := s.members[space+"/"+profile]
	if !ok {
		return m, jobs.ErrNotFound
	}
	return m, nil
}
func (s *multiStore) NearestVisible(_ context.Context, q vectors.Query, v knowledge.Viewer, _ int) ([]vectors.Hit, error) {
	s.queries = append(s.queries, q)
	s.viewers = append(s.viewers, v)
	return s.hits[q.SpaceID], nil
}
func (s *multiStore) SaveCandidateSet(_ context.Context, n knowledge.NewCandidateSet) (knowledge.CandidateSet, error) {
	s.saved = append(s.saved, n)
	return multiSavedSet(n), nil
}
func multiSavedSet(n knowledge.NewCandidateSet) knowledge.CandidateSet {
	return knowledge.CandidateSet{ID: "set-multi", Principal: n.Principal, QueryKind: n.QueryKind, Spaces: n.Spaces, TopK: n.TopK, Fusion: n.Fusion, Candidates: n.Candidates}
}
func (s *multiStore) CandidateSet(_ context.Context, _ knowledge.Viewer, _ string) (knowledge.CandidateSet, int, error) {
	return multiSavedSet(s.saved[len(s.saved)-1]), s.hidden, nil
}

type multiEmbedder struct {
	calls       []string
	vectors     map[string][]float32
	fail        string
	unavailable string
}

func (e *multiEmbedder) ServesQueryProfile(id string) bool { return id != e.unavailable }
func (e *multiEmbedder) EmbedQuery(_ context.Context, id, _ string) ([]float32, error) {
	e.calls = append(e.calls, id)
	if id == e.fail {
		return nil, errors.New("provider unavailable")
	}
	return e.vectors[id], nil
}

func multiFixture() (*multiStore, *multiEmbedder, knowledge.TextSearch) {
	st := &multiStore{spaces: map[string]vectors.Space{}, members: map[string]vectors.Member{}, hits: map[string][]vectors.Hit{}}
	for _, sp := range []vectors.Space{
		{ID: "visual", Dimension: 2, Metric: vectors.Cosine, Normalization: vectors.NormNone},
		{ID: "semantic", Dimension: 3, Metric: vectors.Cosine, Normalization: vectors.NormNone},
		{ID: "affective", Dimension: 4, Metric: vectors.L2, Normalization: vectors.NormNone},
	} {
		st.spaces[sp.ID] = sp
		p := sp.ID + "-query"
		st.members[sp.ID+"/"+p] = vectors.Member{SpaceID: sp.ID, ProfileID: p, Role: vectors.RoleBoth, Scopes: []vectors.InputScope{vectors.ScopeText}}
	}
	st.hits["visual"] = []vectors.Hit{hit("v1", a1, "artifact1", 0.01, vectors.ScopeFull), hit("v1-duplicate", a1, "artifact2", 0.02, vectors.ScopeFull), hit("v2", a2, "artifact3", 0.03, vectors.ScopeFull)}
	st.hits["semantic"] = []vectors.Hit{hit("s2", a2, "", 0.001, vectors.ScopeText), hit("s1", a1, "", 0.002, vectors.ScopeText)}
	st.hits["affective"] = []vectors.Hit{hit("m2", a2, "", 7, vectors.ScopeText), hit("m3", a3, "", 8, vectors.ScopeText)}
	emb := &multiEmbedder{vectors: map[string][]float32{"visual-query": {1, 0}, "semantic-query": {1, 0, 0}, "affective-query": {1, 0, 0, 0}}}
	req := knowledge.TextSearch{Text: "black hair", TopK: 10, Targets: []knowledge.TextTarget{
		{Space: knowledge.SpaceRef{SpaceID: "visual", QueryProfileID: "visual-query"}, Scopes: []vectors.InputScope{vectors.ScopeFull}},
		{Space: knowledge.SpaceRef{SpaceID: "semantic", QueryProfileID: "semantic-query"}, Scopes: []vectors.InputScope{vectors.ScopeText}},
		{Space: knowledge.SpaceRef{SpaceID: "affective", QueryProfileID: "affective-query"}, Scopes: []vectors.InputScope{vectors.ScopeText}},
	}}
	return st, emb, req
}

func TestMultiTextFusesAssetRevisionsAndPreservesMetrics(t *testing.T) {
	st, emb, req := multiFixture()
	v := knowledge.Viewer{Principal: "client"}
	res, err := New(st, emb, nil).SearchText(context.Background(), v, req)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(emb.calls, []string{"affective-query", "semantic-query", "visual-query"}) || len(st.saved) != 1 {
		t.Fatalf("calls %v sets %d", emb.calls, len(st.saved))
	}
	if len(st.queries) != 3 || len(st.viewers) != 3 {
		t.Fatal("missing space queries")
	}
	for i, q := range st.queries {
		if len(q.Vector) != st.spaces[q.SpaceID].Dimension || st.viewers[i] != v {
			t.Fatalf("query %+v viewer %+v", q, st.viewers[i])
		}
	}
	cs := res.Set.Candidates
	if res.Set.QueryKind != "text" || res.Set.Fusion != "rrf" || len(cs) != 3 || cs[0].AssetID != a2 || cs[1].AssetID != a1 || cs[2].AssetID != a3 {
		t.Fatalf("set %+v", res.Set)
	}
	if cs[0].ArtifactID != "" || len(cs[0].Components) != 3 || len(cs[1].Components) != 2 {
		t.Fatalf("not image-level candidates: %+v", cs)
	}
	want := 2.0/61 + 1.0/62
	if cs[0].FusionScore == nil || math.Abs(*cs[0].FusionScore-want) > 1e-12 {
		t.Fatalf("score %+v, want %v", cs[0], want)
	}
	if cs[0].Components[0].Metric != vectors.L2 || cs[0].Components[0].Distance != 7 || cs[0].Components[2].Rank != 1 {
		t.Fatalf("raw components %+v", cs[0].Components)
	}
	if len(res.Set.Spaces) != 3 || !reflect.DeepEqual(res.Set.Spaces[2].Scopes, []vectors.InputScope{vectors.ScopeFull}) || st.saved[0].QueryDigest == nil {
		t.Fatalf("provenance %+v", res.Set.Spaces)
	}
	// No mutation of caller-owned slices, no artifact loss in original hits.
	if req.Targets[0].Space.SpaceID != "visual" || st.hits["visual"][0].ArtifactID != "artifact1" {
		t.Fatal("mutated caller inputs")
	}
}

func TestMultiTextRejectsInvalidPlanBeforeEmbedding(t *testing.T) {
	for name, mutate := range map[string]func(*multiStore, *multiEmbedder, *knowledge.TextSearch){
		"empty": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) { r.Targets = []knowledge.TextTarget{} },
		"too many": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) {
			r.Targets = append(r.Targets, r.Targets...)
		},
		"duplicate space": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) { r.Targets[2] = r.Targets[0] },
		"mixed legacy":    func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) { r.Space = r.Targets[0].Space },
		"region": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) {
			r.Targets[2].Scopes = []vectors.InputScope{vectors.ScopeRegion}
		},
		"missing scopes": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) { r.Targets[2].Scopes = nil },
		"unknown profile": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) {
			r.Targets[0].Space.QueryProfileID = "wrong"
		},
		"not served": func(_ *multiStore, e *multiEmbedder, _ *knowledge.TextSearch) { e.unavailable = "visual-query" },
		"image rerank": func(_ *multiStore, _ *multiEmbedder, r *knowledge.TextSearch) {
			r.Rerank = &knowledge.RerankOptions{WithImages: true}
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, emb, req := multiFixture()
			mutate(st, emb, &req)
			_, err := New(st, emb, nil).SearchText(context.Background(), knowledge.Viewer{Principal: "client"}, req)
			if err == nil || len(emb.calls) != 0 || len(st.saved) != 0 || len(st.queries) != 0 {
				t.Fatalf("err %v calls %v saves %d", err, emb.calls, len(st.saved))
			}
		})
	}
}

func TestMultiTextNoSilentPartialResultAndCurrentReadback(t *testing.T) {
	st, emb, req := multiFixture()
	emb.fail = "semantic-query"
	if _, err := New(st, emb, nil).SearchText(context.Background(), knowledge.Viewer{Principal: "client"}, req); !errors.Is(err, knowledge.ErrCapabilityUnavailable) || len(st.saved) != 0 || len(emb.calls) != 2 {
		t.Fatalf("partial search: %v calls %v sets %d", err, emb.calls, len(st.saved))
	}
	st, emb, req = multiFixture()
	st.hidden = 1
	if _, err := New(st, emb, nil).SearchText(context.Background(), knowledge.Viewer{Principal: "client"}, req); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("stale set: %v", err)
	}
}

func TestMultiTextReusesOnlyExactQueryProfileAndAllowsEmptyRanking(t *testing.T) {
	st, emb, req := multiFixture()
	req.Targets = req.Targets[:2]
	sp := st.spaces["semantic"]
	sp.Dimension = 2
	st.spaces["semantic"] = sp
	m := st.members["visual/visual-query"]
	m.SpaceID = "semantic"
	st.members["semantic/visual-query"] = m
	req.Targets[1].Space.QueryProfileID = "visual-query"
	st.hits["semantic"] = nil
	res, err := New(st, emb, nil).SearchText(context.Background(), knowledge.Viewer{Principal: "client"}, req)
	if err != nil || len(emb.calls) != 1 || len(res.Set.Spaces) != 2 || len(res.Set.Candidates) != 2 {
		t.Fatalf("reuse/empty: %v calls %v set %+v", err, emb.calls, res.Set)
	}
}
