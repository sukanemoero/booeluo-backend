package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type stubSearchCore struct {
	graph   federation.RuntimeContext
	sources map[int64]federation.NativeMediaSource
	metas   map[int64]CorePostMetadata
	revoked bool
}

func (s *stubSearchCore) ReadRuntimeContext(_ context.Context, _, _ int64, _ secrets.Secret) (federation.RuntimeContext, error) {
	if s.revoked {
		return federation.RuntimeContext{}, federation.ErrForbidden
	}
	return s.graph, nil
}
func (s *stubSearchCore) ReadNativeMediaSource(_ context.Context, postID int64, _ secrets.Secret) (federation.NativeMediaSource, error) {
	v, ok := s.sources[postID]
	if !ok {
		return federation.NativeMediaSource{}, federation.ErrRevisionOrResourceNotFound
	}
	return v, nil
}
func (s *stubSearchCore) ReadNativeMediaSourcesWithMetadata(_ context.Context, ids []int64, _ secrets.Secret) (map[int64]federation.NativeMediaSource, map[int64]CorePostMetadata, error) {
	outS := map[int64]federation.NativeMediaSource{}
	outM := map[int64]CorePostMetadata{}
	for _, id := range ids {
		if v, ok := s.sources[id]; ok {
			outS[id] = v
			if m, ok := s.metas[id]; ok {
				outM[id] = m
			}
		}
	}
	return outS, outM, nil
}

type stubSearchStore struct {
	candidates []CoreSearchCandidate
}

func (s *stubSearchStore) SearchByStoredPost(_ context.Context, _ string, _ federation.NativeMediaSource, _ string, _ string, _ int) ([]CoreSearchCandidate, bool, error) {
	return s.candidates, false, nil
}
func (s *stubSearchStore) SearchByQueryVector(_ context.Context, _ string, _ []float32, _ string, _ string, _ int) ([]CoreSearchCandidate, bool, error) {
	return s.candidates, false, nil
}

type stubSearchExecutor struct {
	embedCalls  int
	rerankCalls int
	rerankDocs  []string
	rerankOut   []CoreRerankResult
	rerankErr   error
}

func (e *stubSearchExecutor) EmbedTextQuery(_ context.Context, _ string, _ federation.RuntimeContext, _ string, _ string, _ secrets.Secret) ([]float32, error) {
	e.embedCalls++
	return []float32{0.1, 0.2, 0.3}, nil
}
func (e *stubSearchExecutor) EmbedImageQuery(_ context.Context, _ string, _ federation.RuntimeContext, _ string, _ federation.NativeMediaSource, _ secrets.Secret) ([]float32, error) {
	e.embedCalls++
	return []float32{0.1, 0.2, 0.3}, nil
}
func (e *stubSearchExecutor) RerankDocuments(_ context.Context, _ string, _ federation.RuntimeContext, _ string, docs []string, _ int, _ secrets.Secret) ([]CoreRerankResult, error) {
	e.rerankCalls++
	e.rerankDocs = append([]string(nil), docs...)
	return e.rerankOut, e.rerankErr
}

func testSearchGraph(t *testing.T, withRerank bool, failurePolicy string) federation.RuntimeContext {
	t.Helper()
	connID := int64(10)
	embedID := int64(20)
	rerankID := int64(21)
	profID := int64(30)
	bindings := []federation.Binding{{ModelRevisionID: embedID, Role: "query_embedding", Priority: 0}}
	eff := []federation.EffectiveBinding{{ModelRevisionID: embedID, Role: "query_embedding", Priority: 0}}
	revs := []federation.RegistryRevision{
		{
			ID: connID, ResourceID: 1, Kind: "connection",
			Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://openrouter.invalid/api/v1","credential_ref":"security:conn_1_aaaa","credential_version":1,"provider":"openrouter","dialect":"openai_v1","routing":{"only":["venice/fp8"]},"capabilities":["embeddings","rerank"]}`),
		},
		{
			ID: embedID, ResourceID: 2, Kind: "model", DependencyID: &connID,
			Settings: json.RawMessage(`{"model_code":"google/gemini-embedding-2","capabilities":["embeddings"],"modalities":["text"],"embedding_dimensions":768}`),
		},
	}
	sc := map[string]any{"target_representation": "semantic", "query_modalities": []string{"text"}, "default_top_k": 10}
	if withRerank {
		bindings = append(bindings, federation.Binding{ModelRevisionID: rerankID, Role: "rerank", Priority: 0})
		eff = append(eff, federation.EffectiveBinding{ModelRevisionID: rerankID, Role: "rerank", Priority: 0})
		revs = append(revs, federation.RegistryRevision{
			ID: rerankID, ResourceID: 3, Kind: "model", DependencyID: &connID,
			Settings: json.RawMessage(`{"model_code":"nvidia/nemotron-3.5-rerank-8b:free","capabilities":["rerank"],"modalities":["text"]}`),
		})
		sc["rerank"] = map[string]any{"enabled": true, "candidate_limit": 20, "return_limit": 5, "failure_policy": failurePolicy}
	}
	profSettings, _ := json.Marshal(map[string]any{
		"workflow_contract": "search",
		"workflow_version":  1,
		"search_config":     sc,
	})
	revs = append(revs, federation.RegistryRevision{
		ID: profID, ResourceID: 4, Kind: "profile", Settings: profSettings, Bindings: bindings,
	})
	return federation.RuntimeContext{
		SchemaVersion:     1,
		ResourceID:        4,
		RevisionID:        profID,
		Kind:              "profile",
		Revisions:         revs,
		EffectiveBindings: eff,
	}
}

func makeNativeSource(postID int64) federation.NativeMediaSource {
	return federation.NativeMediaSource{
		SchemaVersion: 1,
		PostID:        postID,
		IngestionID:   "11111111-1111-4111-8111-111111111111",
		MediaRevision: 1,
		SHA256:        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		MD5:           "0123456789abcdef0123456789abcdef",
		FileSize:      1024,
		ContentType:   "image/png",
		VerifiedAt:    time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC),
	}
}

func TestCoreSearchRerankOrderingRequiredFailureOptionalFallbackAndNoRerank(t *testing.T) {
	src1 := makeNativeSource(101)
	src2 := makeNativeSource(102)
	src3 := makeNativeSource(103) // unauthorized / deleted in Core
	store := &stubSearchStore{
		candidates: []CoreSearchCandidate{
			{Source: src1, Distance: 0.12, ProducerProfileResourceID: 9, ProducerProfileRevisionID: 90, SnapshotSummary: "sunset beach"},
			{Source: src2, Distance: 0.25, ProducerProfileResourceID: 9, ProducerProfileRevisionID: 90, SnapshotSummary: "night cityscape"},
			{Source: src3, Distance: 0.05, ProducerProfileResourceID: 9, ProducerProfileRevisionID: 90, SnapshotSummary: "revoked post"},
		},
	}
	coreStub := &stubSearchCore{
		graph: testSearchGraph(t, true, "required"),
		sources: map[int64]federation.NativeMediaSource{
			101: src1,
			102: src2,
			// 103 intentionally omitted (revoked/other-owner/deleted)
		},
		metas: map[int64]CorePostMetadata{
			101: {PostID: 101, Rating: "s", Tags: []string{"sunset", "ocean"}},
			102: {PostID: 102, Rating: "s", Tags: []string{"city", "neon"}},
		},
	}

	// 1. Text query + Rerank: filters out unauthorized 103 BEFORE rerank, reorders 102 above 101.
	exec := &stubSearchExecutor{
		rerankOut: []CoreRerankResult{{Index: 1, Score: 0.94}, {Index: 0, Score: 0.41}},
	}
	svc := NewCoreSearch(coreStub, store, exec)
	res, err := svc.Search(context.Background(), "owner-1", federation.CoreSearchRequest{
		ProfileResourceID: 4,
		ProfileRevisionID: 30,
		Mode:              "text_query",
		Representation:    "semantic",
		QueryText:         "neon night city",
		TopK:              5,
	}, secrets.New("core-tok"))
	if err != nil {
		t.Fatalf("Search with rerank: %v", err)
	}
	if exec.embedCalls != 1 || exec.rerankCalls != 1 {
		t.Fatalf("expected 1 embed + 1 rerank call, got embed=%d rerank=%d", exec.embedCalls, exec.rerankCalls)
	}
	if len(exec.rerankDocs) != 2 {
		t.Fatalf("unauthorized post 103 must never be sent to rerank, got %d docs", len(exec.rerankDocs))
	}
	if res.Stages.RerankStatus != "applied" || len(res.Hits) != 2 || res.Hits[0].PostID != 102 || res.Hits[1].PostID != 101 {
		t.Fatalf("unexpected reranked result: %+v", res)
	}
	if res.Hits[0].RerankScore == nil || *res.Hits[0].RerankScore != 0.94 {
		t.Fatalf("expected rerank_score 0.94 on top hit, got %+v", res.Hits[0])
	}

	// 2. Malformed rerank response (NaN / duplicate index / out-of-bounds) fails closed when required.
	for _, bad := range [][]CoreRerankResult{
		{{Index: 0, Score: math.NaN()}},
		{{Index: 0, Score: 0.9}, {Index: 0, Score: 0.8}},
		{{Index: 5, Score: 0.9}},
	} {
		execBad := &stubSearchExecutor{rerankOut: bad}
		if _, err := NewCoreSearch(coreStub, store, execBad).Search(context.Background(), "owner-1", federation.CoreSearchRequest{
			ProfileResourceID: 4, ProfileRevisionID: 30, Mode: "text_query", Representation: "semantic", QueryText: "q", TopK: 5,
		}, secrets.New("core-tok")); err == nil {
			t.Fatalf("expected malformed rerank %+v to fail closed when required", bad)
		}
	}

	// 3. Optional fallback returns still-authorized retrieval hits explicitly labeled fallback_after_error.
	coreStub.graph = testSearchGraph(t, true, "optional")
	execFail := &stubSearchExecutor{rerankErr: errors.New("upstream 503")}
	fbRes, err := NewCoreSearch(coreStub, store, execFail).Search(context.Background(), "owner-1", federation.CoreSearchRequest{
		ProfileResourceID: 4, ProfileRevisionID: 30, Mode: "text_query", Representation: "semantic", QueryText: "q", TopK: 5,
	}, secrets.New("core-tok"))
	if err != nil {
		t.Fatalf("expected optional fallback to succeed, got: %v", err)
	}
	if fbRes.Stages.RerankStatus != "fallback_after_error" || len(fbRes.Hits) != 2 || fbRes.Hits[0].PostID != 101 {
		t.Fatalf("unexpected optional fallback result: %+v", fbRes)
	}

	// 4. Absence of rerank binding + stored_vector issues ZERO embed and ZERO rerank calls.
	coreStub.graph = testSearchGraph(t, false, "required")
	coreStub.sources[100] = makeNativeSource(100)
	execZero := &stubSearchExecutor{}
	svRes, err := NewCoreSearch(coreStub, store, execZero).Search(context.Background(), "owner-1", federation.CoreSearchRequest{
		ProfileResourceID: 4, ProfileRevisionID: 30, Mode: "stored_vector", Representation: "semantic", PostID: 100, TopK: 5,
	}, secrets.New("core-tok"))
	if err != nil {
		t.Fatalf("stored_vector search: %v", err)
	}
	if execZero.embedCalls != 0 || execZero.rerankCalls != 0 || svRes.Stages.RerankStatus != "disabled" {
		t.Fatalf("expected zero provider calls in stored_vector without rerank: embed=%d rerank=%d status=%s",
			execZero.embedCalls, execZero.rerankCalls, svRes.Stages.RerankStatus)
	}
}
