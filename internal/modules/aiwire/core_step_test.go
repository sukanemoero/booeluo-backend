package aiwire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

type memSnapshotStore struct {
	snaps map[string]federation.StoredSnapshot
}

func (m *memSnapshotStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	s, ok := m.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return s, nil
}
func (m *memSnapshotStore) RecordAttemptStart(context.Context, federation.RedemptionAttempt) (int64, error) {
	return 1, nil
}
func (m *memSnapshotStore) CommitSnapshot(context.Context, int64, federation.StoredSnapshot) error {
	return nil
}
func (m *memSnapshotStore) RecordAttemptOutcome(context.Context, int64, federation.RedemptionAttemptState, int, string, string) error {
	return nil
}
func (m *memSnapshotStore) ListAttemptsByJob(context.Context, string) ([]federation.RedemptionAttempt, error) {
	return nil, nil
}

type toggleChecker struct {
	allowed atomic.Bool
}

func (c *toggleChecker) CheckExecutionAuthorization(context.Context, coreclient.AuthzCheckRequest) (coreclient.AuthzCheckResponse, error) {
	if c.allowed.Load() {
		return coreclient.AuthzCheckResponse{Authorized: true, Reason: "ok", AuthzEpoch: 1}, nil
	}
	return coreclient.AuthzCheckResponse{Authorized: false, Reason: "permission_revoked", AuthzEpoch: 2}, nil
}

type funcHandler struct {
	name string
	fn   func(context.Context, worker.Task) (worker.Commit, error)
}

func (h funcHandler) Step() string                                             { return h.name }
func (h funcHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) { return h.fn(ctx, t) }

func TestCoreStepFailsClosedOnMissingSnapshotInIntegratedMode(t *testing.T) {
	store := &memSnapshotStore{snaps: map[string]federation.StoredSnapshot{}}
	checker := &toggleChecker{}
	checker.allowed.Store(true)
	gate := execution.NewDispatchGate(store, checker, nil)

	var legacyCalled atomic.Bool
	step := &CoreStep{
		Name:       "vision",
		Integrated: true,
		Gate:       gate,
		Next: funcHandler{name: "vision", fn: func(context.Context, worker.Task) (worker.Commit, error) {
			legacyCalled.Store(true)
			return nil, nil
		}},
	}
	_, err := step.Handle(context.Background(), worker.Task{Job: jobs.Job{ID: "job-no-snap"}})
	if err == nil {
		t.Fatal("expected integrated CoreStep to fail closed on missing snapshot")
	}
	if legacyCalled.Load() {
		t.Fatal("legacy handler must NEVER run in integrated mode when snapshot is missing")
	}
}

func TestCoreStepWiresGatedClientAndStopsRetriesOnRevocation(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	connID := int64(10)
	modelID := int64(20)
	store := &memSnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			"job-ok": {
				JobID:         "job-ok",
				SubjectIssuer: "https://auth.example.test/realms/booeluo",
				SubjectID:     "sub-1",
				Snapshot: federation.ExecutionSnapshot{
					EffectiveBindings: []federation.EffectiveBinding{
						{Role: "vision", ModelRevisionID: modelID, Priority: 1},
					},
					Revisions: []federation.RegistryRevision{
						{
							ID:           modelID,
							ResourceID:   2,
							Kind:         "model",
							DependencyID: &connID,
							Settings:     json.RawMessage(`{"model_code":"test-vision-v1"}`),
						},
						{
							ID:         connID,
							ResourceID: 1,
							Kind:       "connection",
							Settings: func() json.RawMessage {
								b, _ := json.Marshal(map[string]any{
									"protocol":           "http-json",
									"endpoint":           srv.URL,
									"credential_version": 1,
								})
								return b
							}(),
						},
					},
				},
			},
		},
	}
	checker := &toggleChecker{}
	checker.allowed.Store(true)
	gate := execution.NewDispatchGate(store, checker, nil)
	pol, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{
		AllowLoopbackHTTP: true,
		ApprovedPrivate: []aiendpoint.Rule{{
			BaseURL:              srv.URL,
			PrivateIPs:           []netip.Addr{netip.MustParseAddr("127.0.0.1")},
			AllowUnauthenticated: true,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool := execution.NewCoreClientPool(gate, pol)
	defer pool.Close()

	var capturedClient *http.Client
	step := &CoreStep{
		Name:       "vision",
		Binding:    "vision",
		Integrated: true,
		Gate:       gate,
		Pool:       pool,
		BuildCore: func(_ context.Context, _ federation.StoredSnapshot, _ map[string]federation.SecretMaterial, hc *http.Client) (worker.Handler, error) {
			capturedClient = hc
			return funcHandler{name: "vision", fn: func(ctx context.Context, _ worker.Task) (worker.Commit, error) {
				resp, err := hc.Get(srv.URL)
				if err != nil {
					return nil, err
				}
				resp.Body.Close()
				return nil, nil
			}}, nil
		},
	}
	if _, err := step.Handle(context.Background(), worker.Task{Job: jobs.Job{ID: "job-ok"}}); err != nil {
		t.Fatalf("expected CoreStep dispatch to succeed, got %v", err)
	}
	if hits.Load() != 1 || capturedClient == nil {
		t.Fatalf("expected 1 hit and captured client, got hits=%d", hits.Load())
	}

	// Revoke mid-way: retrying via the captured client MUST make zero further requests.
	checker.allowed.Store(false)
	if _, err := capturedClient.Get(srv.URL); err == nil {
		t.Fatal("expected retry after revocation to fail")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected hits to remain 1 after revocation, got %d", hits.Load())
	}
}
