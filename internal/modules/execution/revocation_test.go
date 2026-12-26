package execution

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
)

type fakeSnapshotStore struct {
	snaps map[string]federation.StoredSnapshot
}

func (f *fakeSnapshotStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	s, ok := f.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return s, nil
}
func (f *fakeSnapshotStore) RecordAttemptStart(context.Context, federation.RedemptionAttempt) (int64, error) {
	return 1, nil
}
func (f *fakeSnapshotStore) CommitSnapshot(context.Context, int64, federation.StoredSnapshot) error {
	return nil
}
func (f *fakeSnapshotStore) RecordAttemptOutcome(context.Context, int64, federation.RedemptionAttemptState, int, string, string) error {
	return nil
}
func (f *fakeSnapshotStore) ListAttemptsByJob(context.Context, string) ([]federation.RedemptionAttempt, error) {
	return nil, nil
}

type fakeAuthzChecker struct {
	authorized bool
	reason     string
	err        error
	epoch      int64
}

func (c *fakeAuthzChecker) CheckExecutionAuthorization(context.Context, coreclient.AuthzCheckRequest) (coreclient.AuthzCheckResponse, error) {
	if c.err != nil {
		return coreclient.AuthzCheckResponse{}, c.err
	}
	return coreclient.AuthzCheckResponse{Authorized: c.authorized, Reason: c.reason, AuthzEpoch: c.epoch}, nil
}

type fakeCanceler struct {
	cancelled []string
}

func (c *fakeCanceler) RequestCancel(_ context.Context, jobID string) error {
	c.cancelled = append(c.cancelled, jobID)
	return nil
}

func TestDispatchGateStopsProviderRequestsOnRevocationAndOutage(t *testing.T) {
	var providerCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		providerCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	store := &fakeSnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			"job-1": {
				JobID:         "job-1",
				SubjectIssuer: "https://auth.example.test/realms/booeluo",
				SubjectID:     "sub-1",
				Snapshot: federation.ExecutionSnapshot{
					Revisions: []federation.RegistryRevision{{ID: 10, ResourceID: 1, Kind: "connection"}},
				},
			},
		},
	}

	dispatch := func(g *DispatchGate) error {
		if _, err := g.AuthorizeJobDispatch(context.Background(), "job-1"); err != nil {
			return err
		}
		resp, err := http.Get(srv.URL)
		if err != nil {
			return err
		}
		resp.Body.Close()
		return nil
	}

	// 1. Authorized -> provider called once
	canceler := &fakeCanceler{}
	gate := NewDispatchGate(store, &fakeAuthzChecker{authorized: true, reason: "ok", epoch: 1}, canceler)
	if err := dispatch(gate); err != nil {
		t.Fatalf("expected authorized dispatch, got %v", err)
	}
	if got := providerCalls.Load(); got != 1 {
		t.Fatalf("providerCalls=%d, want 1", got)
	}

	// 2. Revoked mid-way -> ZERO new provider calls and job cancelled
	gate = NewDispatchGate(store, &fakeAuthzChecker{authorized: false, reason: "permission_revoked", epoch: 2}, canceler)
	if err := dispatch(gate); !errors.Is(err, ErrExecutionAuthorizationRevoked) {
		t.Fatalf("expected ErrExecutionAuthorizationRevoked, got %v", err)
	}
	if got := providerCalls.Load(); got != 1 {
		t.Fatalf("providerCalls=%d after revoke, want still 1", got)
	}
	if len(canceler.cancelled) != 1 || canceler.cancelled[0] != "job-1" {
		t.Fatalf("expected job-1 cancelled, got %v", canceler.cancelled)
	}

	// 3. Core outage -> fail closed, ZERO new provider calls
	gate = NewDispatchGate(store, &fakeAuthzChecker{err: errors.New("connection refused")}, canceler)
	if err := dispatch(gate); !errors.Is(err, ErrExecutionAuthorizationRevoked) {
		t.Fatalf("expected fail-closed ErrExecutionAuthorizationRevoked, got %v", err)
	}
	if got := providerCalls.Load(); got != 1 {
		t.Fatalf("providerCalls=%d during outage, want still 1", got)
	}
}
