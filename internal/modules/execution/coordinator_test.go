package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type memSnapshotStore struct {
	mu        sync.Mutex
	snapshots map[string]federation.StoredSnapshot
	attempts  []federation.RedemptionAttempt
	nextID    int64
}

func newMemStore() *memSnapshotStore {
	return &memSnapshotStore{snapshots: make(map[string]federation.StoredSnapshot)}
}

func (m *memSnapshotStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snapshots[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return s, nil
}

func (m *memSnapshotStore) RecordAttemptStart(_ context.Context, a federation.RedemptionAttempt) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	a.ID = m.nextID
	a.State = federation.AttemptPending
	m.attempts = append(m.attempts, a)
	return a.ID, nil
}

func (m *memSnapshotStore) CommitSnapshot(_ context.Context, attemptID int64, snap federation.StoredSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.snapshots[snap.JobID]; exists {
		return federation.ErrSnapshotAlreadyExists
	}
	m.snapshots[snap.JobID] = snap
	for i := range m.attempts {
		if m.attempts[i].ID == attemptID {
			m.attempts[i].State = federation.AttemptSucceeded
			m.attempts[i].SnapshotID = snap.SnapshotID
			m.attempts[i].HTTPStatus = 200
		}
	}
	return nil
}

func (m *memSnapshotStore) RecordAttemptOutcome(_ context.Context, attemptID int64, state federation.RedemptionAttemptState, httpStatus int, errorCode, snapshotID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.attempts {
		if m.attempts[i].ID == attemptID {
			m.attempts[i].State = state
			m.attempts[i].HTTPStatus = httpStatus
			m.attempts[i].ErrorCode = errorCode
			m.attempts[i].SnapshotID = snapshotID
		}
	}
	return nil
}

func (m *memSnapshotStore) ListAttemptsByJob(_ context.Context, jobID string) ([]federation.RedemptionAttempt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []federation.RedemptionAttempt
	for i := len(m.attempts) - 1; i >= 0; i-- {
		if m.attempts[i].JobID == jobID {
			out = append(out, m.attempts[i])
		}
	}
	return out, nil
}

type fakeDelegator struct {
	seq atomic.Int64
	fn  func(ctx context.Context, req federation.DelegationRequest, n int64) (federation.ExecutionGrant, error)
}

func (f *fakeDelegator) RequestExecutionGrant(ctx context.Context, req federation.DelegationRequest) (federation.ExecutionGrant, error) {
	n := f.seq.Add(1)
	if f.fn != nil {
		return f.fn(ctx, req, n)
	}
	return federation.ExecutionGrant{
		AccessToken:    secrets.New(fmt.Sprintf("grant-tok-%d", n)),
		JTI:            fmt.Sprintf("jti-%d", n),
		Issuer:         "https://security.internal/realms/booeluo",
		Subject:        "human-1",
		Audience:       federation.DefaultExecutionAudience,
		ClientID:       federation.DefaultExecutionClientID,
		Scope:          federation.DefaultExecutionScope,
		ACR:            federation.DefaultRequiredACR,
		ActorSub:       "spiffe://security.example.internal/workload/backend",
		CoreResourceID: req.CoreResourceID,
		CoreRevisionID: req.CoreRevisionID,
		CoreJobID:      req.CoreJobID,
		IssuedAt:       time.Now().UTC(),
		ExpiresAt:      time.Now().UTC().Add(60 * time.Second),
	}, nil
}

type fakeCore struct {
	mu       sync.Mutex
	seenJTIs map[string]bool
	calls    int
	fn       func(ctx context.Context, tok string, call int) (federation.ExecutionSnapshot, error)
}

func (f *fakeCore) RedeemExecutionSnapshot(ctx context.Context, grantToken secrets.Secret) (federation.ExecutionSnapshot, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	if f.seenJTIs == nil {
		f.seenJTIs = make(map[string]bool)
	}
	raw := grantToken.Reveal()
	replayed := f.seenJTIs[raw]
	f.seenJTIs[raw] = true
	f.mu.Unlock()

	if replayed {
		return federation.ExecutionSnapshot{}, federation.ErrGrantConsumed
	}
	if f.fn != nil {
		return f.fn(ctx, raw, n)
	}
	return makeTestSnapshot("job-1", 4, 40), nil
}

func (f *fakeCore) Capabilities(context.Context) (federation.CoreCapabilities, error) {
	return federation.CoreCapabilities{Version: "1", ServiceDelegation: true, RegistrySnapshots: true}, nil
}
func (f *fakeCore) Readiness(context.Context) error { return nil }

type fakeCreds struct {
	fn func(ctx context.Context, ref string, ver int) (federation.SecretMaterial, error)
}

func (f *fakeCreds) ResolvePinned(ctx context.Context, ref string, ver int) (federation.SecretMaterial, error) {
	if f.fn != nil {
		return f.fn(ctx, ref, ver)
	}
	return federation.SecretMaterial{Ref: ref, Version: max(1, ver), Value: secrets.New("sk-resolved-in-memory")}, nil
}

func makeTestSnapshot(jobID string, resID, revID int64) federation.ExecutionSnapshot {
	depConn := int64(10)
	depProfile := int64(30)
	return federation.ExecutionSnapshot{
		SchemaVersion:      1,
		StrategyResourceID: resID,
		StrategyRevisionID: revID,
		JobID:              jobID,
		SnapshotID:         "sha256:" + strings.Repeat("c", 64),
		Precedence:         []string{"connection", "model", "profile", "binding"},
		EffectiveBindings:  []federation.EffectiveBinding{{ModelRevisionID: 20, Role: "vision", Priority: 0}},
		Revisions: []federation.RegistryRevision{
			{ID: 10, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:vision_key"}`)},
			{ID: 20, ResourceID: 2, Kind: "model", Settings: json.RawMessage(`{"model_code":"qwen"}`), DependencyID: &depConn},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{ModelRevisionID: 20, Role: "vision", Priority: 0}}},
			{ID: revID, ResourceID: resID, Kind: "strategy", Settings: json.RawMessage(`{"semantics_version":1,"timeout_seconds":60}`), DependencyID: &depProfile},
		},
	}
}

func TestCrashAfterRedemptionResumesWithoutCoreOrSecurity(t *testing.T) {
	store := newMemStore()
	del := &fakeDelegator{}
	core := &fakeCore{}
	creds := &fakeCreds{}

	coord, err := NewCoordinator(del, core, store, creds, Options{})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := coord.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-1", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-subject-tok"),
	})
	if err != nil {
		t.Fatalf("initial AcquireSnapshot: %v", err)
	}
	if strings.Contains(string(snap.RawJSON), "sk-resolved-in-memory") {
		t.Fatal("secret leaked into persisted snapshot")
	}

	// Simulate worker crash and restart during FULL Core + Security outage
	// (no human subject token present on retry!).
	offlineCoord, err := NewCoordinator(nil, nil, store, creds, Options{})
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := offlineCoord.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-1", CoreResourceID: 4, CoreRevisionID: 40,
	})
	if err != nil {
		t.Fatalf("crash recovery failed while peers offline: %v", err)
	}
	if resumed.SnapshotID != snap.SnapshotID || resumed.GrantJTI != "jti-1" {
		t.Fatalf("unexpected resumed snapshot: %+v", resumed)
	}

	// Resolving credentials from OpenBao stays strictly in-memory.
	resolved, err := offlineCoord.ResolveCredentials(context.Background(), resumed, map[string]int{"security:vision_key": 3})
	if err != nil || resolved["security:vision_key"].Version != 3 || resolved["security:vision_key"].Value.Reveal() != "sk-resolved-in-memory" {
		t.Fatalf("ResolveCredentials: %+v %v", resolved, err)
	}
}

func TestHTTP409IsNotAReceiptAndMintsFreshGrantOnlyWithValidDelegation(t *testing.T) {
	store := newMemStore()
	del := &fakeDelegator{}
	core := &fakeCore{
		fn: func(_ context.Context, _ string, call int) (federation.ExecutionSnapshot, error) {
			if call == 1 {
				// Simulate replay 409 when Backend has NO durable local snapshot!
				return federation.ExecutionSnapshot{}, federation.ErrGrantConsumed
			}
			return makeTestSnapshot("job-409", 4, 40), nil
		},
	}
	coord, _ := NewCoordinator(del, core, store, &fakeCreds{}, Options{MaxFreshGrantRetries: 1})

	snap, err := coord.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-409", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("valid-human-tok"),
	})
	if err != nil {
		t.Fatalf("recovery with valid delegation failed: %v", err)
	}
	if snap.GrantJTI != "jti-2" {
		t.Fatalf("expected fresh grant jti-2, got %q", snap.GrantJTI)
	}
	attempts, _ := store.ListAttemptsByJob(context.Background(), "job-409")
	if len(attempts) != 2 {
		t.Fatalf("expected 2 audited attempts, got %d", len(attempts))
	}
	// ListAttemptsByJob is newest-first: [0]=succeeded (jti-2), [1]=replay_409_unverified (jti-1).
	if attempts[1].State != federation.AttemptReplay409Unverified || attempts[0].State != federation.AttemptSucceeded {
		t.Fatalf("unexpected attempt audit trail: %+v", attempts)
	}

	// Now prove that if delegation expired before the replacement grant, it fails closed!
	store2 := newMemStore()
	delExpired := &fakeDelegator{
		fn: func(_ context.Context, req federation.DelegationRequest, n int64) (federation.ExecutionGrant, error) {
			if n == 2 {
				return federation.ExecutionGrant{}, federation.ErrTokenExpired
			}
			return (&fakeDelegator{}).RequestExecutionGrant(context.Background(), req)
		},
	}
	core409 := &fakeCore{
		fn: func(context.Context, string, int) (federation.ExecutionSnapshot, error) {
			return federation.ExecutionSnapshot{}, federation.ErrGrantConsumed
		},
	}
	coord2, _ := NewCoordinator(delExpired, core409, store2, &fakeCreds{}, Options{MaxFreshGrantRetries: 1})
	if _, err := coord2.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-409-expired", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("expiring-tok"),
	}); !errors.Is(err, federation.ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired when delegation expired, got %v", err)
	}
	if _, err := store2.GetSnapshotByJob(context.Background(), "job-409-expired"); !errors.Is(err, federation.ErrSnapshotNotFound) {
		t.Fatal("409 without receipt erroneously persisted a snapshot")
	}
}

func TestUncertainRedemptionAndRevisionChange(t *testing.T) {
	// 1. Uncertain timeout -> audited as ambiguous -> fresh grant succeeds.
	store := newMemStore()
	del := &fakeDelegator{}
	core := &fakeCore{
		fn: func(_ context.Context, _ string, call int) (federation.ExecutionSnapshot, error) {
			if call == 1 {
				return federation.ExecutionSnapshot{}, federation.ErrRedemptionUncertain
			}
			return makeTestSnapshot("job-uncertain", 4, 40), nil
		},
	}
	coord, _ := NewCoordinator(del, core, store, &fakeCreds{}, Options{MaxFreshGrantRetries: 1})
	snap, err := coord.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-uncertain", CoreResourceID: 4, CoreRevisionID: 40,
		SubjectToken: secrets.New("human-tok"),
	})
	if err != nil || snap.GrantJTI != "jti-2" {
		t.Fatalf("uncertain recovery failed: %+v %v", snap, err)
	}
	attempts, _ := store.ListAttemptsByJob(context.Background(), "job-uncertain")
	if len(attempts) != 2 || attempts[1].State != federation.AttemptAmbiguous {
		t.Fatalf("missing ambiguous audit row: %+v", attempts)
	}

	// 2. Changed revision (Core 404) -> fails closed with ErrRevisionChanged, NO silent retry!
	core404 := &fakeCore{
		fn: func(context.Context, string, int) (federation.ExecutionSnapshot, error) {
			return federation.ExecutionSnapshot{}, federation.ErrRevisionOrResourceNotFound
		},
	}
	del404 := &fakeDelegator{}
	coord404, _ := NewCoordinator(del404, core404, store, &fakeCreds{}, Options{MaxFreshGrantRetries: 2})
	if _, err := coord404.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-rev-changed", CoreResourceID: 4, CoreRevisionID: 41,
		SubjectToken: secrets.New("human-tok"),
	}); !errors.Is(err, federation.ErrRevisionChanged) {
		t.Fatalf("expected ErrRevisionChanged on 404, got %v", err)
	}
	if del404.seq.Load() != 1 {
		t.Fatalf("changed revision retried silently (%d grants)", del404.seq.Load())
	}

	// 3. Requesting a different revision for an already-persisted job fails closed!
	if _, err := coord.AcquireSnapshot(context.Background(), AcquireRequest{
		JobID: "job-uncertain", CoreResourceID: 4, CoreRevisionID: 99,
	}); !errors.Is(err, federation.ErrRevisionChanged) {
		t.Fatalf("expected ErrRevisionChanged on mismatched local revision, got %v", err)
	}
}

func TestConcurrentRedemptionAndSecretDenial(t *testing.T) {
	store := newMemStore()
	del := &fakeDelegator{}
	core := &fakeCore{
		fn: func(_ context.Context, _ string, _ int) (federation.ExecutionSnapshot, error) {
			return makeTestSnapshot("job-race", 4, 40), nil
		},
	}
	deniedCreds := &fakeCreds{
		fn: func(context.Context, string, int) (federation.SecretMaterial, error) {
			return federation.SecretMaterial{}, federation.ErrSecretDenied
		},
	}
	coord, _ := NewCoordinator(del, core, store, deniedCreds, Options{MaxFreshGrantRetries: 1})

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	ids := make(chan string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := coord.AcquireSnapshot(context.Background(), AcquireRequest{
				JobID: "job-race", CoreResourceID: 4, CoreRevisionID: 40,
				SubjectToken: secrets.New("human-tok"),
			})
			if err != nil {
				errs <- err
				return
			}
			ids <- s.SnapshotID
		}()
	}
	wg.Wait()
	close(errs)
	close(ids)
	for err := range errs {
		t.Fatalf("concurrent AcquireSnapshot error: %v", err)
	}
	first := ""
	for id := range ids {
		if first == "" {
			first = id
		} else if id != first {
			t.Fatalf("divergent snapshot IDs: %q vs %q", first, id)
		}
	}

	stored, err := store.GetSnapshotByJob(context.Background(), "job-race")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.ResolveCredentials(context.Background(), stored, nil); !errors.Is(err, federation.ErrSecretDenied) {
		t.Fatalf("expected ErrSecretDenied, got %v", err)
	}
}

func TestAcquireDirectProfileSnapshotAndReuseExactPin(t *testing.T) {
	store := newMemStore()
	del := &fakeDelegator{}
	core := &fakeCore{fn: func(_ context.Context, _ string, _ int) (federation.ExecutionSnapshot, error) {
		s := makeTestSnapshot("job-profile", 4, 40)
		s.SchemaVersion = 2
		s.StrategyResourceID, s.StrategyRevisionID = 0, 0
		s.RootKind, s.RootResourceID, s.RootRevisionID = "profile", 3, 30
		s.Revisions = s.Revisions[:3]
		return s, nil
	}}
	coord, err := NewCoordinator(del, core, store, nil, Options{})
	if err != nil {
		t.Fatal(err)
	}
	req := AcquireRequest{JobID: "job-profile", CoreResourceID: 3, CoreRevisionID: 30, SubjectToken: secrets.New("synthetic-human-token")}
	snap, err := coord.AcquireSnapshot(context.Background(), req)
	if err != nil || snap.Snapshot.RootKind != "profile" {
		t.Fatalf("direct profile acquisition failed: %v", err)
	}
	req.SubjectToken = secrets.Secret{}
	again, err := coord.AcquireSnapshot(context.Background(), req)
	if err != nil || again.SnapshotID != snap.SnapshotID || core.calls != 1 {
		t.Fatalf("pinned profile was not reused: %v", err)
	}
	req.CoreRevisionID = 31
	if _, err := coord.AcquireSnapshot(context.Background(), req); !errors.Is(err, federation.ErrRevisionChanged) {
		t.Fatalf("different profile revision accepted: %v", err)
	}
}
