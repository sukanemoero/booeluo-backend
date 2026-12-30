package aiwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type memSearchTaskQueue struct {
	mu    sync.Mutex
	seq   int
	tasks map[string]postgres.CoreSearchTask
}

func newMemSearchTaskQueue() *memSearchTaskQueue {
	return &memSearchTaskQueue{tasks: make(map[string]postgres.CoreSearchTask)}
}

func (q *memSearchTaskQueue) Enqueue(_ context.Context, owner, snapshotJobID, kind, bindingRole string, payload []byte, ttl time.Duration) (string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seq++
	id := "00000000-0000-0000-0000-00000000000" + string(rune('0'+q.seq))
	q.tasks[id] = postgres.CoreSearchTask{
		ID:            id,
		Owner:         owner,
		SnapshotJobID: snapshotJobID,
		Kind:          kind,
		BindingRole:   bindingRole,
		PayloadJSON:   payload,
		State:         "pending",
		ExpiresAt:     time.Now().Add(ttl),
	}
	return id, nil
}

func (q *memSearchTaskQueue) ClaimNext(_ context.Context) (postgres.CoreSearchTask, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for id, t := range q.tasks {
		if t.State == "pending" {
			t.State = "running"
			q.tasks[id] = t
			return t, true, nil
		}
	}
	return postgres.CoreSearchTask{}, false, nil
}

func (q *memSearchTaskQueue) Complete(_ context.Context, id string, resultJSON []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	t := q.tasks[id]
	t.State = "succeeded"
	t.ResultJSON = resultJSON
	q.tasks[id] = t
	return nil
}

func (q *memSearchTaskQueue) Fail(_ context.Context, id, code, message string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	t := q.tasks[id]
	t.State = "failed"
	t.ErrorCode = code
	t.ErrorMessage = message
	q.tasks[id] = t
	return nil
}

func (q *memSearchTaskQueue) Wait(ctx context.Context, id string, poll time.Duration) (postgres.CoreSearchTask, error) {
	for {
		q.mu.Lock()
		t := q.tasks[id]
		q.mu.Unlock()
		if t.State == "succeeded" || t.State == "failed" {
			return t, nil
		}
		select {
		case <-ctx.Done():
			return postgres.CoreSearchTask{}, ctx.Err()
		case <-time.After(poll):
		}
	}
}

type stubSearchAuthzChecker struct {
	authorized atomic.Bool
}

func (c *stubSearchAuthzChecker) CheckExecutionAuthorization(_ context.Context, _ coreclient.AuthzCheckRequest) (coreclient.AuthzCheckResponse, error) {
	return coreclient.AuthzCheckResponse{Authorized: c.authorized.Load()}, nil
}

type stubSearchAcquirer struct {
	mu    sync.Mutex
	store *memSnapshotStore
	graph federation.RuntimeContext
}

func (a *stubSearchAcquirer) AcquireSnapshot(_ context.Context, req execution.AcquireRequest) (federation.StoredSnapshot, error) {
	a.mu.Lock()
	g := a.graph
	a.mu.Unlock()
	snap := federation.StoredSnapshot{
		JobID:          req.JobID,
		CoreResourceID: req.CoreResourceID,
		CoreRevisionID: req.CoreRevisionID,
		SnapshotID:     "sha256:" + strings.Repeat("a", 64),
		SubjectIssuer:  "https://sec.example",
		SubjectID:      "alice",
		Snapshot: federation.ExecutionSnapshot{
			SchemaVersion:     2,
			RootKind:          "profile",
			RootResourceID:    req.CoreResourceID,
			RootRevisionID:    req.CoreRevisionID,
			JobID:             req.JobID,
			SnapshotID:        "sha256:" + strings.Repeat("a", 64),
			Revisions:         g.Revisions,
			EffectiveBindings: g.EffectiveBindings,
		},
	}
	a.store.snaps[req.JobID] = snap
	return snap, nil
}

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

type syntheticOriginal []byte

func (data syntheticOriginal) OpenNativeJobOriginal(_ context.Context, job string, src federation.NativeMediaSource, maxBytes int64) ([]byte, error) {
	sum := sha256.Sum256(data)
	if !jobs.ValidTraceID(job) || src.SHA256 != hex.EncodeToString(sum[:]) || int64(len(data)) != src.FileSize || src.FileSize > maxBytes {
		return nil, jobs.ErrInputMismatch
	}
	return data, nil
}

func TestCoreSearchSyntheticUpstreamEndToEndAndPolicyFences(t *testing.T) {
	var embedCalls, rerankCalls atomic.Int32
	var badRerank, receivedDerivative atomic.Bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/embeddings"):
			embedCalls.Add(1)
			body, _ := io.ReadAll(r.Body)
			if bytes.Contains(body, []byte("data:image/jpeg;base64,")) && !bytes.Contains(body, []byte("core-live-tok")) {
				receivedDerivative.Store(true)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "emb-1", "model": "text-embed-v1",
				"data": []map[string]any{{"index": 0, "embedding": []float32{0.5, 0.5, 0.5, 0.5}}},
			})
		case strings.HasSuffix(r.URL.Path, "/rerank"):
			rerankCalls.Add(1)
			if badRerank.Load() {
				// Malicious duplicate index response
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id": "rr-bad", "model": "rerank-v1",
					"results": []map[string]any{
						{"index": 0, "relevance_score": 0.9},
						{"index": 0, "relevance_score": 0.8},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "rr-1", "model": "rerank-v1",
				"results": []map[string]any{
					{"index": 1, "relevance_score": 0.99},
					{"index": 0, "relevance_score": 0.20},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	connSettings, _ := json.Marshal(map[string]any{
		"dialect":      "openai_v1",
		"protocol":     "http-json",
		"auth":         "none",
		"endpoint":     upstream.URL + "/v1",
		"capabilities": []string{"embeddings", "rerank"},
	})
	embedModelSettings, _ := json.Marshal(map[string]any{
		"model_code":           "text-embed-v1",
		"capabilities":         []string{"embeddings"},
		"modalities":           []string{"text", "image"},
		"embedding_dimensions": 4,
	})
	rerankModelSettings, _ := json.Marshal(map[string]any{
		"model_code":   "rerank-v1",
		"capabilities": []string{"rerank"},
		"modalities":   []string{"text"},
	})
	profileSettings := func(rerankEnabled bool, policy string) json.RawMessage {
		b, _ := json.Marshal(map[string]any{
			"workflow_contract": "search",
			"search_config": map[string]any{
				"target_representation": "embedding",
				"rerank": map[string]any{
					"enabled":         rerankEnabled,
					"candidate_limit": 8,
					"return_limit":    2,
					"failure_policy":  policy,
				},
			},
		})
		return b
	}

	connID := int64(10)
	makeGraph := func(rerankEnabled bool, policy string) federation.RuntimeContext {
		return federation.RuntimeContext{
			SchemaVersion: 1,
			Kind:          "profile",
			ResourceID:    21,
			RevisionID:    42,
			Revisions: []federation.RegistryRevision{
				{ID: 10, ResourceID: 7, Kind: "connection", Settings: connSettings},
				{ID: 11, ResourceID: 8, Kind: "model", DependencyID: &connID, Settings: embedModelSettings},
				{ID: 12, ResourceID: 9, Kind: "model", DependencyID: &connID, Settings: rerankModelSettings},
				{ID: 42, ResourceID: 21, Kind: "profile", Settings: profileSettings(rerankEnabled, policy), Bindings: []federation.Binding{
					{Role: "query_embedding", ModelRevisionID: 11},
					{Role: "rerank", ModelRevisionID: 12},
				}},
			},
			EffectiveBindings: []federation.EffectiveBinding{
				{Role: "query_embedding", ModelRevisionID: 11},
				{Role: "rerank", ModelRevisionID: 12},
			},
		}
	}

	src100 := federation.NativeMediaSource{SchemaVersion: 1, PostID: 100, IngestionID: "11111111-1111-4111-8111-111111111100", MediaRevision: 1, SHA256: strings.Repeat("a", 64), MD5: strings.Repeat("a", 32), FileSize: 100, ContentType: "image/png", VerifiedAt: time.Now().UTC()}
	src101 := federation.NativeMediaSource{SchemaVersion: 1, PostID: 101, IngestionID: "11111111-1111-4111-8111-111111111101", MediaRevision: 1, SHA256: strings.Repeat("b", 64), MD5: strings.Repeat("b", 32), FileSize: 100, ContentType: "image/png", VerifiedAt: time.Now().UTC()}
	src102 := federation.NativeMediaSource{SchemaVersion: 1, PostID: 102, IngestionID: "11111111-1111-4111-8111-111111111102", MediaRevision: 1, SHA256: strings.Repeat("c", 64), MD5: strings.Repeat("c", 32), FileSize: 100, ContentType: "image/png", VerifiedAt: time.Now().UTC()}

	var original bytes.Buffer
	if err := png.Encode(&original, image.NewRGBA(image.Rect(0, 0, 96, 96))); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(original.Bytes())
	src100.SHA256, src100.FileSize = hex.EncodeToString(sum[:]), int64(original.Len())
	activeGraph := makeGraph(true, "required")
	coreStub := &stubSearchCore{
		graph: activeGraph,
		sources: map[int64]federation.NativeMediaSource{
			100: src100,
			101: src101,
			102: src102,
		},
		metas: map[int64]CorePostMetadata{
			101: {PostID: 101, Rating: "safe", Tags: []string{"blue_circle"}},
			102: {PostID: 102, Rating: "safe", Tags: []string{"red_square"}},
		},
	}
	storeStub := &stubSearchStore{
		candidates: []CoreSearchCandidate{
			{Source: src101, Distance: 0.10, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
			{Source: src102, Distance: 0.25, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
		},
	}

	snapStore := &memSnapshotStore{snaps: map[string]federation.StoredSnapshot{}}
	authz := &stubSearchAuthzChecker{}
	authz.authorized.Store(true)
	gate := execution.NewDispatchGate(snapStore, authz, nil)

	pol, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{
		AllowLoopbackHTTP: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool := execution.NewCoreClientPool(gate, pol)
	defer pool.Close()

	queue := newMemSearchTaskQueue()
	acquirer := &stubSearchAcquirer{store: snapStore, graph: activeGraph}
	exec := NewCoreSearchTaskExecutor(acquirer, queue, "")
	exec.EnableImageQueries(queryPinStub{true}, func(_ context.Context, snap federation.StoredSnapshot, src federation.NativeMediaSource, token secrets.Secret) error {
		if !jobs.ValidTraceID(snap.JobID) || !src.Same(src100) || token.Empty() {
			return jobs.ErrInputMismatch
		}
		return nil
	})
	workerObj := &CoreSearchWorker{
		PrepareImage: NewImageQueryPreparer(syntheticOriginal(original.Bytes()), imagebox.DefaultOptions(), federation.MaxNativeMediaBytes),
		Queue:  queue,
		Gate:   gate,
		Pool:   pool,
		Policy: pol,
		Deps: Deps{
			Ledger: func(account string) (budget.Ledger, error) {
				return coreTestLedger{fakeLedger: newFakeLedger("1.00"), account: account}, nil
			},
			Recorder: &fakeRecorder{},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = workerObj.Run(ctx) }()

	svc := NewCoreSearch(coreStub, storeStub, exec)
	owner := "https://sec.example|alice"
	tok := secrets.New("core-live-tok")

	// 1. text_query with required rerank makes exact 1 embed + 1 rerank HTTP call and returns reranked order [102, 101].
	res, err := svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21,
		ProfileRevisionID: 42,
		Mode:              "text_query",
		Representation:    "embedding",
		QueryText:         "red square",
		TopK:              2,
	}, tok)
	if err != nil {
		t.Fatalf("text_query + rerank failed: %v", err)
	}
	if embedCalls.Load() != 1 || rerankCalls.Load() != 1 {
		t.Fatalf("expected 1 embed + 1 rerank HTTP call, got embed=%d rerank=%d", embedCalls.Load(), rerankCalls.Load())
	}
	if res.Stages.RerankStatus != "applied" || len(res.Hits) != 2 || res.Hits[0].PostID != 102 || res.Hits[1].PostID != 101 {
		t.Fatalf("unexpected rerank result: %+v", res)
	}

	// 2. Request attempting to disable required rerank or downgrade failure_policy is rejected BEFORE dispatch (0 calls).
	disable := false
	_, err = svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "text_query", Representation: "embedding",
		QueryText: "red square", TopK: 2, Rerank: &federation.CoreSearchRerankRequest{Enabled: &disable},
	}, tok)
	if !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("disabling required rerank must fail with ErrInvalidArgument, got %v", err)
	}
	_, err = svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "text_query", Representation: "embedding",
		QueryText: "red square", TopK: 2, Rerank: &federation.CoreSearchRerankRequest{FailurePolicy: "optional"},
	}, tok)
	if !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("downgrading required rerank must fail with ErrInvalidArgument, got %v", err)
	}
	if embedCalls.Load() != 1 || rerankCalls.Load() != 1 {
		t.Fatalf("rejected policy requests must make 0 upstream calls")
	}

	// 3. stored_vector with rerank disabled (on optional profile) makes ZERO upstream HTTP calls.
	optGraph := makeGraph(false, "optional")
	coreStub.graph = optGraph
	acquirer.mu.Lock()
	acquirer.graph = optGraph
	acquirer.mu.Unlock()
	resStored, err := svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "stored_vector", Representation: "embedding",
		PostID: 100, TopK: 2,
	}, tok)
	if err != nil {
		t.Fatalf("stored_vector failed: %v", err)
	}
	if resStored.Stages.QueryEmbeddingStatus != "not_used" || resStored.Stages.RerankStatus != "disabled" {
		t.Fatalf("unexpected stored_vector stages: %+v", resStored.Stages)
	}
	if embedCalls.Load() != 1 || rerankCalls.Load() != 1 {
		t.Fatalf("stored_vector without rerank must make 0 upstream calls")
	}

	// The worker must submit only the isolated derivative, not the original PNG.
	subject, err := federation.SubjectKey("https://sec.example", "alice")
	if err != nil {
		t.Fatal(err)
	}
	byImage, err := svc.Search(ctx, subject, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "image_query", Representation: "embedding",
		QueryPostID: 100, TopK: 2,
	}, tok)
	if err != nil || byImage.Stages.QueryEmbeddingStatus != "succeeded" || len(byImage.Hits) != 2 ||
		embedCalls.Load() != 2 || !receivedDerivative.Load() || rerankCalls.Load() != 1 {
		t.Fatalf("isolated image query did not complete: %v, %+v", err, byImage.Stages)
	}

	// 4. Malicious duplicate-index rerank response under optional policy falls back to baseline order.
	optRerankGraph := makeGraph(true, "optional")
	coreStub.graph = optRerankGraph
	acquirer.mu.Lock()
	acquirer.graph = optRerankGraph
	acquirer.mu.Unlock()
	badRerank.Store(true)
	resFallback, err := svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "text_query", Representation: "embedding",
		QueryText: "red square", TopK: 2,
	}, tok)
	if err != nil {
		t.Fatalf("optional rerank fallback failed: %v", err)
	}
	if resFallback.Stages.RerankStatus != "fallback_after_error" || len(resFallback.Hits) != 2 || resFallback.Hits[0].PostID != 101 {
		t.Fatalf("expected baseline order [101, 102] with fallback_after_error, got %+v", resFallback)
	}

	// 5. Revoked Core authorization blocks dispatch with ZERO new upstream HTTP calls.
	badRerank.Store(false)
	authz.authorized.Store(false)
	beforeEmbed := embedCalls.Load()
	beforeRerank := rerankCalls.Load()
	_, err = svc.Search(ctx, owner, federation.CoreSearchRequest{
		ProfileResourceID: 21, ProfileRevisionID: 42, Mode: "text_query", Representation: "embedding",
		QueryText: "revoked query", TopK: 2,
	}, tok)
	if err == nil {
		t.Fatal("expected error when Core authorization is revoked")
	}
	if embedCalls.Load() != beforeEmbed || rerankCalls.Load() != beforeRerank {
		t.Fatalf("revoked authorization must make 0 upstream calls")
	}
}

func TestVectorSpaceCompatKeyDistinguishesEndpointRoutingAndParams(t *testing.T) {
	base := &ResolvedBinding{
		Endpoint:            "https://openrouter.ai/api/v1",
		Dialect:             providers.DialectOpenRouter,
		ModelCode:           "qwen/embed-v1",
		EmbeddingDimensions: 1024,
		Routing:             providers.Routing{Only: []string{"deepinfra"}, DataCollection: "deny"},
		EffectiveParameters: map[string]any{"normalize": true},
	}
	same := *base
	if VectorSpaceCompatKey("embedding", base, nil) != VectorSpaceCompatKey("embedding", &same, nil) {
		t.Fatal("identical bindings must produce identical compat key")
	}
	diffEndpoint := *base
	diffEndpoint.Endpoint = "https://other.example/v1"
	if VectorSpaceCompatKey("embedding", base, nil) == VectorSpaceCompatKey("embedding", &diffEndpoint, nil) {
		t.Fatal("different endpoints must not collide in VectorSpaceCompatKey")
	}
	diffRouting := *base
	diffRouting.Routing = providers.Routing{Only: []string{"together"}, DataCollection: "deny"}
	if VectorSpaceCompatKey("embedding", base, nil) == VectorSpaceCompatKey("embedding", &diffRouting, nil) {
		t.Fatal("different provider routing must not collide in VectorSpaceCompatKey")
	}
	diffParam := *base
	diffParam.EffectiveParameters = map[string]any{"normalize": false}
	if VectorSpaceCompatKey("embedding", base, nil) == VectorSpaceCompatKey("embedding", &diffParam, nil) {
		t.Fatal("different effective parameters must not collide in VectorSpaceCompatKey")
	}
}
