package aiwire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

// CoreSearchCoreAdapter adapts *coreclient.Client to CoreSearchCoreClient.
type CoreSearchCoreAdapter struct {
	core *coreclient.Client
}

func NewCoreSearchCoreClient(core *coreclient.Client) *CoreSearchCoreAdapter {
	if core == nil {
		return nil
	}
	return &CoreSearchCoreAdapter{core: core}
}

func (a *CoreSearchCoreAdapter) ReadRuntimeContext(ctx context.Context, resourceID, revisionID int64, token secrets.Secret) (federation.RuntimeContext, error) {
	return a.core.ReadRuntimeContext(ctx, resourceID, revisionID, token)
}

func (a *CoreSearchCoreAdapter) ReadNativeMediaSource(ctx context.Context, postID int64, token secrets.Secret) (federation.NativeMediaSource, error) {
	return a.core.ReadNativeMediaSource(ctx, postID, token)
}

func (a *CoreSearchCoreAdapter) ReadNativeMediaSourcesWithMetadata(ctx context.Context, ids []int64, token secrets.Secret) (map[int64]federation.NativeMediaSource, map[int64]CorePostMetadata, error) {
	sources, err := a.core.ReadNativeMediaSources(ctx, ids, token)
	if err != nil {
		return nil, nil, err
	}
	metas := make(map[int64]CorePostMetadata, len(sources))
	for id := range sources {
		metas[id] = CorePostMetadata{PostID: id}
	}
	return sources, metas, nil
}

// SnapshotCompatKey derives the exact VectorSpaceCompatKey for an immutable
// Core ExecutionSnapshot and representation. Unknown or incompatible snapshots
// return ok=false (never force-relabeling legacy or unknown vectors).
func SnapshotCompatKey(representation string, snap federation.ExecutionSnapshot) (string, bool) {
	resID := snap.RootResourceID
	revID := snap.RootRevisionID
	if resID == 0 {
		resID = snap.StrategyResourceID
		revID = snap.StrategyRevisionID
	}
	graph := federation.RuntimeContext{
		ResourceID:        resID,
		RevisionID:        revID,
		Revisions:         snap.Revisions,
		EffectiveBindings: snap.EffectiveBindings,
	}
	role := resolveCompatBindingRole(graph, representation)
	if role == "" {
		return "", false
	}
	binding, err := resolveRegistryBinding(graph, role, nil, nil, nil, true)
	if err != nil {
		return "", false
	}
	var modelSettings map[string]any
	if err := json.Unmarshal(binding.ModelRevision.Settings, &modelSettings); err != nil {
		return "", false
	}
	return VectorSpaceCompatKey(representation, binding, modelSettings), true
}

// PostgresCoreSearchStore adapts *postgres.CoreSearchStore to CoreSearchStore.
type PostgresCoreSearchStore struct {
	inner *postgres.CoreSearchStore
}

func NewPostgresCoreSearchStore(inner *postgres.CoreSearchStore) *PostgresCoreSearchStore {
	if inner == nil {
		return nil
	}
	return &PostgresCoreSearchStore{inner: inner}
}

func convertSearchRows(rows []postgres.CoreSearchRow) []CoreSearchCandidate {
	out := make([]CoreSearchCandidate, 0, len(rows))
	for _, r := range rows {
		out = append(out, CoreSearchCandidate{
			Source:                    r.Source,
			Distance:                  r.Distance,
			ProducerProfileResourceID: r.ProducerProfileResourceID,
			ProducerProfileRevisionID: r.ProducerProfileRevisionID,
			SnapshotSummary:           r.SnapshotSummary,
		})
	}
	return out
}

func (s *PostgresCoreSearchStore) SearchByStoredPost(ctx context.Context, owner string, origin federation.NativeMediaSource, compatKey, representation string, limit int) ([]CoreSearchCandidate, bool, error) {
	rows, more, err := s.inner.SearchByStoredPost(ctx, owner, origin, compatKey, representation, limit)
	if err != nil {
		return nil, false, err
	}
	return convertSearchRows(rows), more, nil
}

func (s *PostgresCoreSearchStore) SearchByQueryVector(ctx context.Context, owner string, queryVec []float32, compatKey, representation string, limit int) ([]CoreSearchCandidate, bool, error) {
	rows, more, err := s.inner.SearchByQueryVector(ctx, owner, queryVec, compatKey, representation, limit)
	if err != nil {
		return nil, false, err
	}
	return convertSearchRows(rows), more, nil
}

// SearchSnapshotAcquirer matches execution.Coordinator.AcquireSnapshot.
type SearchSnapshotAcquirer interface {
	AcquireSnapshot(ctx context.Context, req execution.AcquireRequest) (federation.StoredSnapshot, error)
}

// SearchTaskQueue abstracts postgres.CoreSearchTaskStore for API and worker tests.
type SearchTaskQueue interface {
	Enqueue(ctx context.Context, owner, snapshotJobID, kind, bindingRole string, payload []byte, ttl time.Duration) (string, error)
	Wait(ctx context.Context, id string, pollInterval time.Duration) (postgres.CoreSearchTask, error)
	ClaimNext(ctx context.Context) (postgres.CoreSearchTask, bool, error)
	Complete(ctx context.Context, id string, resultJSON []byte) error
	Fail(ctx context.Context, id, code, message string) error
}

type searchEmbedTextPayload struct {
	QueryText string `json:"query_text"`
}

type searchRerankPayload struct {
	QueryText string   `json:"query_text"`
	Documents []string `json:"documents"`
	TopN      int      `json:"top_n"`
}

type searchEmbedResultPayload struct {
	Vector []float32 `json:"vector"`
}

type searchRerankResultPayload struct {
	Results []CoreRerankResult `json:"results"`
}

// CoreSearchTaskExecutor implements CoreSearchExecutor on the writer-only API
// process without holding OpenBao secret-read privileges. It acquires an
// immutable Core execution snapshot via ExecutionCoordinator (never persisting
// the user's bearer token), enqueues a short-lived durable search task, and
// waits boundedly for worker-embedding to execute it under reader-only secrets,
// DispatchGate, and BindCoreBudget.
type CoreSearchTaskExecutor struct {
	images      ImageQueryPinner
	bindImage   ImageQueryBinder
	coord       SearchSnapshotAcquirer
	queue       SearchTaskQueue
	requiredACR string
	taskTTL     time.Duration
}

func NewCoreSearchTaskExecutor(coord SearchSnapshotAcquirer, queue SearchTaskQueue, requiredACR string) *CoreSearchTaskExecutor {
	if coord == nil || queue == nil {
		return nil
	}
	return &CoreSearchTaskExecutor{
		coord:       coord,
		queue:       queue,
		requiredACR: requiredACR,
		taskTTL:     20 * time.Second,
	}
}

func newSearchJobID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "search-" + hex.EncodeToString(b[:])
}

func (e *CoreSearchTaskExecutor) acquire(ctx context.Context, owner string, graph federation.RuntimeContext, token secrets.Secret) (string, error) {
	if owner == "" || token.Empty() {
		return "", jobs.ErrInvalidArgument
	}
	jobID := newSearchJobID()
	_, err := e.coord.AcquireSnapshot(ctx, execution.AcquireRequest{
		JobID:          jobID,
		CoreResourceID: graph.ResourceID,
		CoreRevisionID: graph.RevisionID,
		SubjectToken:   token,
	})
	if err != nil {
		return "", err
	}
	return jobID, nil
}

func (e *CoreSearchTaskExecutor) EmbedTextQuery(ctx context.Context, owner string, graph federation.RuntimeContext, bindingRole string, queryText string, token secrets.Secret) ([]float32, error) {
	jobID, err := e.acquire(ctx, owner, graph, token)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(searchEmbedTextPayload{QueryText: queryText})
	if err != nil {
		return nil, err
	}
	taskID, err := e.queue.Enqueue(ctx, owner, jobID, "embed_text", bindingRole, payload, e.taskTTL)
	if err != nil {
		return nil, err
	}
	done, err := e.queue.Wait(ctx, taskID, 40*time.Millisecond)
	if err != nil {
		return nil, err
	}
	if done.State != "succeeded" {
		return nil, fmt.Errorf("search embed_text failed (%s): %s", done.ErrorCode, done.ErrorMessage)
	}
	var out searchEmbedResultPayload
	if err := json.Unmarshal(done.ResultJSON, &out); err != nil || len(out.Vector) == 0 {
		return nil, jobs.ErrInvalidVector
	}
	return out.Vector, nil
}

func (e *CoreSearchTaskExecutor) RerankDocuments(ctx context.Context, owner string, graph federation.RuntimeContext, queryText string, documents []string, topN int, token secrets.Secret) ([]CoreRerankResult, error) {
	jobID, err := e.acquire(ctx, owner, graph, token)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(searchRerankPayload{
		QueryText: queryText,
		Documents: documents,
		TopN:      topN,
	})
	if err != nil {
		return nil, err
	}
	taskID, err := e.queue.Enqueue(ctx, owner, jobID, "rerank", "rerank", payload, e.taskTTL)
	if err != nil {
		return nil, err
	}
	done, err := e.queue.Wait(ctx, taskID, 40*time.Millisecond)
	if err != nil {
		return nil, err
	}
	if done.State != "succeeded" {
		return nil, fmt.Errorf("search rerank failed (%s): %s", done.ErrorCode, done.ErrorMessage)
	}
	var out searchRerankResultPayload
	if err := json.Unmarshal(done.ResultJSON, &out); err != nil {
		return nil, errors.New("search rerank: invalid worker result")
	}
	return out.Results, nil
}

// CoreSearchWorker runs inside worker-embedding (which holds reader-only
// OpenBao access, DispatchGate, CoreClientPool, and BindCoreBudget) to execute
// queued search query embedding and rerank tasks without holding DB locks
// across provider HTTP calls.
type CoreSearchWorker struct {
	PrepareImage ImageQueryPreparer
	Queue    SearchTaskQueue
	Gate     *execution.DispatchGate
	Resolver *execution.SnapshotCredentialResolver
	Pool     *execution.CoreClientPool
	Policy   aiendpoint.DynamicPolicy
	Profiles interface {
		Register(ctx context.Context, p jobs.Profile) (bool, error)
	}
	Deps Deps
	Log  *slog.Logger
}

func (w *CoreSearchWorker) Run(ctx context.Context) error {
	if w == nil || w.Queue == nil {
		return nil
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		processed, err := w.ProcessOnce(ctx)
		if err != nil && w.Log != nil && ctx.Err() == nil {
			w.Log.Warn("core search worker step failed", "err", err)
		}
		if processed {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (w *CoreSearchWorker) ProcessOnce(ctx context.Context) (bool, error) {
	task, ok, err := w.Queue.ClaimNext(ctx)
	if err != nil || !ok {
		return false, err
	}
	runCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()

	resJSON, code, execErr := w.executeTask(runCtx, task)
	if execErr != nil {
		if code == "" {
			code = "search_execution_failed"
		}
		_ = w.Queue.Fail(ctx, task.ID, code, execErr.Error())
		return true, nil
	}
	_ = w.Queue.Complete(ctx, task.ID, resJSON)
	return true, nil
}

func (w *CoreSearchWorker) executeTask(ctx context.Context, task postgres.CoreSearchTask) ([]byte, string, error) {
	if w.Gate == nil || w.Pool == nil {
		return nil, "worker_not_configured", errors.New("search worker missing dispatch gate or client pool")
	}
	snap, creds, err := execution.AuthorizeAndResolveCredentials(ctx, w.Gate, w.Resolver, task.SnapshotJobID)
	if err != nil {
		if errors.Is(err, execution.ErrExecutionAuthorizationRevoked) {
			return nil, "authorization_revoked", err
		}
		return nil, "credential_or_authz_failed", err
	}
	httpClient, err := w.clientForBinding(ctx, task.SnapshotJobID, snap, creds, task.BindingRole)
	if err != nil {
		return nil, "transport_policy_denied", err
	}
	binding, err := ResolveSnapshotBinding(snap, task.BindingRole, creds, httpClient, w.Log)
	if err != nil {
		return nil, "binding_invalid", err
	}
	if err := BindCoreBudget(ctx, binding, w.Policy, w.Deps); err != nil {
		return nil, "budget_gate_failed", err
	}
	if w.Profiles != nil {
		if _, err := w.Profiles.Register(ctx, binding.Profile); err != nil {
			return nil, "profile_register_failed", err
		}
	}

	// Core Search tasks are not rows in jobs/job_steps; leave Task empty so
	// provider_requests stores NULLs for job/step/attempt/fencing FKs while
	// keeping a deterministic LogicalID for budget enforcement.
	transferAuthz := searchTransferChecker{gate: w.Gate, jobID: task.SnapshotJobID}

	switch task.Kind {
	case "embed_text", "embed_image":
		var item provider.EmbedItem
		var digestInput string
		var size int
		if task.Kind == "embed_image" {
			if w.PrepareImage == nil {
				return nil, "image_query_unavailable", federation.ErrCoreUnavailable
			}
			image, err := w.PrepareImage(ctx, task, snap, binding)
			if err != nil {
				return nil, "image_query_denied", err
			}
			item.Image = &image
			digestInput = hex.EncodeToString(image.SHA256[:])
			size = len(image.Data)
		} else {
			var p searchEmbedTextPayload
			if err := json.Unmarshal(task.PayloadJSON, &p); err != nil || strings.TrimSpace(p.QueryText) == "" {
				return nil, "invalid_payload", jobs.ErrInvalidArgument
			}
			item.Text = p.QueryText
			digestInput = p.QueryText
			size = len(p.QueryText)
		}
		emb, err := providers.NewEmbeddings(binding.Client, providers.EmbeddingConfig{
			Model:      binding.ModelCode,
			Routing:    binding.Routing,
			Prices:     binding.Prices,
			Dimensions: binding.EmbeddingDimensions,
		})
		if err != nil {
			return nil, "adapter_init_failed", err
		}
		req := provider.EmbedRequest{Items: []provider.EmbedItem{item}}
		est := emb.Estimate(req.Items)
		var outVec []float32
		_, err = binding.Guard.Run(ctx, providerstep.CallSpec{
			Capability:   jobs.CapabilityEmbedding,
			RequestClass: "search_query_embed",
			Profile:      binding.Profile,
			Routing:      binding.Routing,
			EstimatedUSD: est,
			InputDigest:  providerstep.InputDigest("search_"+task.Kind, task.SnapshotJobID, digestInput),
			InputSummary: map[string]any{"kind": task.Kind, "bytes": size},
			Purpose:      "core_search_" + task.Kind,
			Price:        binding.Prices.Snapshot,
			LogicalID:    budget.LogicalID(string(jobs.CapabilityEmbedding), task.SnapshotJobID, task.ID),
			Transfer:     transferAuthz,
			AssetIDs:     []string{task.SnapshotJobID},
		}, func(callCtx context.Context) (provider.CallInfo, json.RawMessage, error) {
			res, cerr := emb.Embed(callCtx, req)
			if cerr != nil {
				return res.Info, nil, cerr
			}
			if len(res.Vectors) != 1 || len(res.Vectors[0]) == 0 {
				return res.Info, nil, jobs.ErrInvalidVector
			}
			outVec = res.Vectors[0]
			summary, _ := json.Marshal(map[string]any{"dimensions": len(outVec)})
			return res.Info, summary, nil
		})
		if err != nil {
			return nil, "provider_embed_failed", err
		}
		b, _ := json.Marshal(searchEmbedResultPayload{Vector: outVec})
		return b, "", nil

	case "rerank":
		var p searchRerankPayload
		if err := json.Unmarshal(task.PayloadJSON, &p); err != nil || len(p.Documents) == 0 || p.TopN < 1 {
			return nil, "invalid_payload", jobs.ErrInvalidArgument
		}
		rr, err := providers.NewRerank(binding.Client, providers.RerankConfig{
			ID:      binding.Profile.ID,
			Model:   binding.ModelCode,
			Routing: binding.Routing,
			Prices:  binding.Prices,
		})
		if err != nil {
			return nil, "adapter_init_failed", err
		}
		cands := make([]provider.RerankCandidate, len(p.Documents))
		for i, doc := range p.Documents {
			cands[i] = provider.RerankCandidate{ID: fmt.Sprintf("doc-%d", i), Text: doc}
		}
		req := provider.RerankRequest{
			Query:      provider.RerankQuery{Origin: "text", Text: p.QueryText},
			Candidates: cands,
			TopN:       min(p.TopN, len(cands)),
		}
		est := rr.Estimate(req)
		var outResults []CoreRerankResult
		_, err = binding.Guard.Run(ctx, providerstep.CallSpec{
			Capability:   jobs.CapabilityRerank,
			RequestClass: "search_rerank",
			Profile:      binding.Profile,
			Routing:      binding.Routing,
			EstimatedUSD: est,
			InputDigest:  providerstep.InputDigest("search_rerank", task.SnapshotJobID, p.QueryText),
			InputSummary: map[string]any{"kind": "rerank", "docs": len(p.Documents), "top_n": req.TopN},
			Purpose:      "core_search_rerank",
			Price:        binding.Prices.Snapshot,
			LogicalID:    budget.LogicalID(string(jobs.CapabilityRerank), task.SnapshotJobID, task.ID),
			Transfer:     transferAuthz,
			AssetIDs:     []string{task.SnapshotJobID},
		}, func(callCtx context.Context) (provider.CallInfo, json.RawMessage, error) {
			res, cerr := rr.Rerank(callCtx, req)
			if cerr != nil {
				return res.Info, nil, cerr
			}
			outResults = make([]CoreRerankResult, 0, len(res.Ranked))
			for _, rk := range res.Ranked {
				outResults = append(outResults, CoreRerankResult{Index: rk.Index, Score: rk.Score})
			}
			summary, _ := json.Marshal(map[string]any{"ranked": len(outResults)})
			return res.Info, summary, nil
		})
		if err != nil {
			return nil, "provider_rerank_failed", err
		}
		b, _ := json.Marshal(searchRerankResultPayload{Results: outResults})
		return b, "", nil

	default:
		return nil, "unsupported_task_kind", jobs.ErrInvalidArgument
	}
}

func (w *CoreSearchWorker) clientForBinding(ctx context.Context, jobID string, snap federation.StoredSnapshot, creds map[string]federation.SecretMaterial, role string) (*http.Client, error) {
	step := &CoreStep{Binding: role}
	connRev, _, ok := step.findConnectionRevision(snap.Snapshot)
	if !ok {
		return nil, fmt.Errorf("missing connection revision for role %s", role)
	}
	var settings map[string]any
	if err := json.Unmarshal(connRev.Settings, &settings); err != nil {
		return nil, err
	}
	endpoint, _ := settings["endpoint"].(string)
	scope, _ := settings["endpoint_policy"].(string)
	if _, err := w.Pool.Policy.ApproveScoped(endpoint, scope); err != nil {
		return nil, err
	}
	credRef, _ := settings["credential_ref"].(string)
	tlsPolicyRef, _ := settings["tls_policy_ref"].(string)
	credVer := connRev.CredentialVersion
	if v, ok := settings["credential_version"].(float64); ok && v > 0 {
		credVer = int(v)
	}
	tlsPolicyVer := 0
	if v, ok := settings["tls_policy_version"].(float64); ok && v > 0 {
		tlsPolicyVer = int(v)
	}
	connectTimeout := 10 * time.Second
	if secs, ok := settings["connect_timeout_seconds"].(float64); ok && secs > 0 && secs <= 30 {
		connectTimeout = time.Duration(secs) * time.Second
	}
	readTimeout := 20 * time.Second
	if secs, ok := settings["read_timeout_seconds"].(float64); ok && secs > 0 && secs <= 120 {
		readTimeout = time.Duration(secs) * time.Second
	}
	var tlsMat providers.AutoTLSMaterial
	var tlsHash string
	if credRef != "" {
		if mat, ok := creds[credRef]; ok {
			tlsMat, tlsHash = tlsMaterialFromCred(mat)
		}
	}
	key := execution.ClientPoolKey{
		ConnectionRevisionID: connRev.ID,
		CredentialRef:        credRef,
		CredentialVersion:    credVer,
		TLSPolicyRef:         tlsPolicyRef,
		TLSPolicyVersion:     tlsPolicyVer,
		TLSMaterialHash:      tlsHash,
		Endpoint:             endpoint,
		EndpointPolicy:       scope,
		ConnectTimeout:       connectTimeout,
		ReadTimeout:          readTimeout,
	}
	client, _, err := w.Pool.ClientForJob(ctx, jobID, key, tlsMat, readTimeout)
	return client, err
}

type searchTransferChecker struct {
	gate  *execution.DispatchGate
	jobID string
}

func (c searchTransferChecker) ExternalTransferApproved(ctx context.Context, assetID string) (bool, error) {
	if c.gate == nil || assetID == "" || assetID != c.jobID {
		return false, nil
	}
	if _, err := c.gate.AuthorizeJobDispatch(ctx, c.jobID); err != nil {
		return false, nil
	}
	return true, nil
}
