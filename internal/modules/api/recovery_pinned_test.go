package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type pinnedRetryJobStore struct {
	JobStore
	sourceJob   jobs.Job
	sourceSteps []jobs.Step
	reservedRes int64
	reservedRev int64
	replayed    bool
	created     int
}

func (s *pinnedRetryJobStore) Get(_ context.Context, id string) (jobs.Job, error) {
	if id == s.sourceJob.ID {
		return s.sourceJob, nil
	}
	return jobs.Job{}, jobs.ErrNotFound
}
func (s *pinnedRetryJobStore) Steps(_ context.Context, id string) ([]jobs.Step, error) {
	if id == s.sourceJob.ID {
		return s.sourceSteps, nil
	}
	return nil, jobs.ErrNotFound
}
func (s *pinnedRetryJobStore) ReserveCoreReprocess(_ context.Context, req jobs.ReprocessRequest, resource, revision int64) (jobs.Job, bool, error) {
	s.reservedRes = resource
	s.reservedRev = revision
	return jobs.Job{ID: jobs.CoreReprocessJobID(req.Principal, req.Key), AssetID: req.AssetID, AssetRevision: req.Revision}, s.replayed, nil
}
func (s *pinnedRetryJobStore) CreateCoreReprocess(_ context.Context, req jobs.ReprocessRequest, prep federation.PreparedReprocess) (jobs.Job, bool, error) {
	s.created++
	return jobs.Job{ID: prep.Snapshot.JobID, AssetID: req.AssetID, AssetRevision: req.Revision}, true, nil
}

type pinnedRetrySnapshotStore struct {
	federation.SnapshotStore
	snaps map[string]federation.StoredSnapshot
}

func (s *pinnedRetrySnapshotStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	v, ok := s.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return v, nil
}

type pinnedRetryCoordinator struct {
	ExecutionCoordinator
	lastReq execution.AcquireRequest
	nextErr error
	issuer  string
	subject string
}

func (c *pinnedRetryCoordinator) AcquireSnapshot(_ context.Context, req execution.AcquireRequest) (federation.StoredSnapshot, error) {
	c.lastReq = req
	if c.nextErr != nil {
		return federation.StoredSnapshot{}, c.nextErr
	}
	snapID := "sha256:" + strings.Repeat("b", 64)
	connID := int64(1)
	modelID := int64(2)
	return federation.StoredSnapshot{
		JobID:          req.JobID,
		CoreResourceID: req.CoreResourceID,
		CoreRevisionID: req.CoreRevisionID,
		SnapshotID:     snapID,
		SubjectIssuer:  c.issuer,
		SubjectID:      c.subject,
		Snapshot: federation.ExecutionSnapshot{
			SchemaVersion:  2,
			RootKind:       "profile",
			RootResourceID: req.CoreResourceID,
			RootRevisionID: req.CoreRevisionID,
			JobID:          req.JobID,
			SnapshotID:     snapID,
			Precedence:     []string{"connection", "model", "profile", "binding"},
			EffectiveBindings: []federation.EffectiveBinding{
				{Role: "vision", ModelRevisionID: modelID},
			},
			Revisions: []federation.RegistryRevision{
				{ID: connID, ResourceID: 1, Kind: "connection", Settings: []byte(`{"protocol":"https-json","endpoint":"https://example.invalid/v1","credential_ref":"security:provider_key_1"}`)},
				{ID: modelID, ResourceID: 2, Kind: "model", DependencyID: &connID, Settings: []byte(`{"model_code":"demo-vision"}`)},
				{ID: req.CoreRevisionID, ResourceID: req.CoreResourceID, Kind: "profile", Settings: []byte(`{"workflow_contract":"analysis"}`), Bindings: []federation.Binding{{Role: "vision", ModelRevisionID: modelID}}},
			},
		},
	}, nil
}

func TestPinnedHistoricalStepRetry(t *testing.T) {
	const issuer = "https://sec.example"
	claims := federation.VerifiedToken{
		Issuer:  issuer,
		Subject: "alice",
		Scopes:  []string{"core.registry.use"},
		ACR:     federation.DefaultRequiredACR,
	}
	owner, err := claims.PrincipalKey()
	if err != nil {
		t.Fatal(err)
	}
	srcJobID := "11111111-1111-4111-8111-111111111111"
	stepID := "22222222-2222-4222-8222-222222222222"
	jobStore := &pinnedRetryJobStore{
		sourceJob: jobs.Job{
			ID: srcJobID, AssetID: assetID, AssetRevision: 1, AssetGeneration: 3, Principal: owner,
		},
		sourceSteps: []jobs.Step{{ID: stepID, Name: jobs.P2VisionStep}},
	}
	snapStore := &pinnedRetrySnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			srcJobID: {JobID: srcJobID, CoreResourceID: 12, CoreRevisionID: 11},
		},
	}
	coord := &pinnedRetryCoordinator{issuer: issuer, subject: "alice"}
	srv := &Server{
		metrics: newMetrics(),
		opts: Options{
			AuthMode: federation.AuthModeIntegrated,
			CoreTokenVerifier: stubTokenVerifier{fn: func(_ context.Context, _ string) (federation.VerifiedToken, error) {
				return claims, nil
			}},
		},
		st: Stores{
			Jobs:                 jobStore,
			CoreSnapshots:        snapStore,
			ExecutionCoordinator: coord,
			CoreProfileAuthorize: func(context.Context, federation.StoredSnapshot) error { return nil },
			CoreProfileCompiler: func(federation.StoredSnapshot, string) (jobs.Plan, []federation.MaterializedBinding, error) {
				return jobs.Plan{Version: "p2-vision-v1"}, nil, nil
			},
		},
	}
	writer := &principal{name: owner, scopes: []string{"backend.jobs.write"}}

	retry := func(key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+srcJobID+"/steps/"+stepID+"/retry", nil)
		req.SetPathValue("id", srcJobID)
		req.SetPathValue("step_id", stepID)
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("X-Core-Delegation-Token", "core-tok")
		rec := httptest.NewRecorder()
		srv.repairStep(rec, req, writer)
		return rec
	}

	// 1. Retries using the EXACT historical (resource=12, revision=11) even if active revision changed.
	rec := retry("retry-key-1")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("pinned historical step retry: got %d (%s), want 202", rec.Code, rec.Body.String())
	}
	if coord.lastReq.CoreResourceID != 12 || coord.lastReq.CoreRevisionID != 11 || jobStore.reservedRes != 12 || jobStore.reservedRev != 11 {
		t.Fatalf("expected exact historical pin (12, 11), got coord=(%d,%d) reserve=(%d,%d)",
			coord.lastReq.CoreResourceID, coord.lastReq.CoreRevisionID, jobStore.reservedRes, jobStore.reservedRev)
	}

	// 2. If the historical revision was revoked/changed/deleted, fails closed 409 (no silent rebind).
	coord.nextErr = federation.ErrRevisionChanged
	rec = retry("retry-key-2")
	if rec.Code != http.StatusConflict {
		t.Fatalf("revoked historical revision must fail closed 409, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 3. If source job has no immutable Core snapshot, fails closed 409 core_profile_required.
	delete(snapStore.snaps, srcJobID)
	coord.nextErr = nil
	rec = retry("retry-key-3")
	if rec.Code != http.StatusConflict {
		t.Fatalf("missing snapshot must fail closed 409, got %d (%s)", rec.Code, rec.Body.String())
	}
}
