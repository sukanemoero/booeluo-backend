package execution_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/coreport"
)

type memSnapshotStore struct {
	mu       sync.Mutex
	snaps    map[string]federation.StoredSnapshot
	attempts []federation.RedemptionAttempt
	nextID   int64
}

func newMemSnapshotStore() *memSnapshotStore {
	return &memSnapshotStore{snaps: make(map[string]federation.StoredSnapshot), nextID: 1}
}

func (m *memSnapshotStore) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return s, nil
}

func (m *memSnapshotStore) RecordAttemptStart(_ context.Context, a federation.RedemptionAttempt) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a.ID = m.nextID
	m.nextID++
	m.attempts = append(m.attempts, a)
	return a.ID, nil
}

func (m *memSnapshotStore) CommitSnapshot(_ context.Context, attemptID int64, snap federation.StoredSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.snaps[snap.JobID]; exists {
		return federation.ErrSnapshotAlreadyExists
	}
	m.snaps[snap.JobID] = snap
	for i := range m.attempts {
		if m.attempts[i].ID == attemptID {
			m.attempts[i].State = federation.AttemptSucceeded
			m.attempts[i].SnapshotID = snap.SnapshotID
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
	for _, a := range m.attempts {
		if a.JobID == jobID {
			out = append(out, a)
		}
	}
	return out, nil
}

type stubDelegator struct {
	mu    sync.Mutex
	calls int
}

func (d *stubDelegator) RequestExecutionGrant(_ context.Context, req federation.DelegationRequest) (federation.ExecutionGrant, error) {
	d.mu.Lock()
	d.calls++
	n := d.calls
	d.mu.Unlock()
	now := time.Now().UTC()
	return federation.ExecutionGrant{
		AccessToken:    secrets.New("exec-grant-" + string(rune('0'+n))),
		JTI:            "jti-" + string(rune('0'+n)),
		Issuer:         "https://security.example.internal/realms/booeluo",
		Subject:        "sub-human-1",
		Audience:       "core-execution",
		ClientID:       "core-backend-execution",
		Scope:          "core.registry.execute",
		ACR:            "aal2",
		ActorSub:       "spiffe://security.example.internal/workload/backend",
		CoreResourceID: req.CoreResourceID,
		CoreRevisionID: req.CoreRevisionID,
		CoreJobID:      req.CoreJobID,
		IssuedAt:       now,
		ExpiresAt:      now.Add(60 * time.Second),
	}, nil
}

func writePEM(t *testing.T, dir, name string, pemBytes []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestWiredDelegationSnapshotOpenBaoOriginalAndAdditiveWriteback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	origPayload := []byte("benign-original-image-bytes-for-sha256-check")
	origSum := sha256.Sum256(origPayload)
	origSHA := hex.EncodeToString(origSum[:])

	var mu sync.Mutex
	redeemCalls := 0
	tamperSHA := false
	currentTags := []string{"human_tag"}
	currentDigest := coreport.CanonicalTagDigest(currentTags)
	openBaoQueriedVersion := ""

	// Core v1.2 mock peer over TLS
	coreSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/core/v1/execution-snapshot":
			mu.Lock()
			redeemCalls++
			call := redeemCalls
			mu.Unlock()
			if call == 1 {
				// First attempt returns 409 without local receipt -> Coordinator must reconcile & retry with fresh grant!
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "execution_grant_consumed"}})
				return
			}
			snap := federation.ExecutionSnapshot{
				SchemaVersion:      1,
				SnapshotID:         "sha256:" + strings.Repeat("a", 64),
				JobID:              "job-wired-1",
				StrategyResourceID: 10,
				StrategyRevisionID: 20,
				Revisions: []federation.RegistryRevision{
					{
						ID:         20,
						ResourceID: 10,
						Kind:       "strategy",
						Settings:   json.RawMessage(`{"semantics_version":1}`),
					},
					{
						ID:                21,
						ResourceID:        11,
						Kind:              "connection",
						CredentialVersion: 3,
						Settings:          json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.example.invalid/v1","credential_ref":"security:backend_provider_v1","credential_version":3}`),
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(snap)

		case r.Method == http.MethodGet && r.URL.Path == "/core/v1/posts/42/original":
			mu.Lock()
			bad := tamperSHA
			mu.Unlock()
			w.Header().Set("Content-Type", "image/png")
			if bad {
				w.Header().Set("X-Booeluo-SHA256", strings.Repeat("0", 64))
			} else {
				w.Header().Set("X-Booeluo-SHA256", origSHA)
			}
			_, _ = w.Write(origPayload)

		case r.Method == http.MethodPost && r.URL.Path == "/core/v1/posts/42/tags/additive":
			var body coreclient.AdditiveTagRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if body.IdempotencyKey == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.ExpectedTagDigest != currentDigest {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "tag_digest_mismatch"}})
				return
			}
			currentTags = append(currentTags, body.AddTags...)
			currentDigest = coreport.CanonicalTagDigest(currentTags)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(coreclient.AdditiveTagResponse{
				PostID:    42,
				Tags:      currentTags,
				Added:     body.AddTags,
				TagDigest: currentDigest,
				Revision:  2,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/core/v1/ingestions":
			if r.Header.Get("Idempotency-Key") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(coreclient.IngestionResponse{
				IngestionID: "ing-1",
				PostID:      42,
				SHA256:      origSHA,
				FileSize:    int64(len(origPayload)),
				Status:      "published",
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer coreSrv.Close()

	// OpenBao KVv2 mock peer over TLS
	baoSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/auth/cert/login":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"auth": map[string]any{"client_token": "s.mock-bao-token", "lease_duration": 300},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/kv/data/providers/backend_provider_v1":
			mu.Lock()
			openBaoQueriedVersion = r.URL.Query().Get("version")
			mu.Unlock()
			if r.URL.Query().Get("version") != "3" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data":     map[string]any{"api_key": "sk-openbao-version-3"},
					"metadata": map[string]any{"version": 3, "destroyed": false},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer baoSrv.Close()

	// Write server CAs and workload mTLS client cert/key so real peertls validates them
	coreCA := writePEM(t, tmp, "core-ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: coreSrv.Certificate().Raw}))
	baoCA := writePEM(t, tmp, "bao-ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: baoSrv.Certificate().Raw}))
	clientCert, clientKey := writeTestClientCert(t, tmp, "spiffe://security.example.internal/workload/backend")

	coreClient, err := coreclient.New(coreclient.Config{
		BaseURL: coreSrv.URL,
		Transport: peertls.Config{
			Mode:   federation.TransportModeNativeTLS,
			CAFile: coreCA,
		},
	})
	if err != nil {
		t.Fatalf("coreclient.New: %v", err)
	}

	baoClient, err := securityclient.NewOpenBaoClient(securityclient.OpenBaoConfig{
		Address:   baoSrv.URL,
		CertMount: "cert",
		CertRole:  "backend-provider-reader",
		KVMount:   "kv",
		KVPrefix:  "providers",
		SecretKey: "api_key",
		// Intentionally NO PinnedVersions: must come from persisted 0048 snapshot credential_version!
		Transport: peertls.Config{
			Mode:              federation.TransportModeNativeTLS,
			CAFile:            baoCA,
			CertFile:          clientCert,
			KeyFile:           clientKey,
			RequiredSPIFFESAN: "spiffe://security.example.internal/workload/backend",
		},
	})
	if err != nil {
		t.Fatalf("NewOpenBaoClient: %v", err)
	}

	store := newMemSnapshotStore()
	delegator := &stubDelegator{}
	coord, err := execution.NewCoordinator(delegator, coreClient, store, baoClient, execution.Options{MaxFreshGrantRetries: 1})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}

	// 1. AcquireSnapshot: 1st attempt hits 409 without receipt -> records replay_409_unverified -> 2nd grant succeeds!
	stored, err := coord.AcquireSnapshot(ctx, execution.AcquireRequest{
		JobID:          "job-wired-1",
		CoreResourceID: 10,
		CoreRevisionID: 20,
		SubjectToken:   secrets.New("human-aal2-delegate-token"),
	})
	if err != nil {
		t.Fatalf("AcquireSnapshot failed: %v", err)
	}
	if stored.GrantJTI != "jti-2" {
		t.Fatalf("expected reconciled second grant jti-2, got %q", stored.GrantJTI)
	}
	attempts, _ := store.ListAttemptsByJob(ctx, "job-wired-1")
	if len(attempts) != 2 || attempts[0].State != federation.AttemptReplay409Unverified || attempts[1].State != federation.AttemptSucceeded {
		t.Fatalf("unexpected attempt ledger: %+v", attempts)
	}

	// 2. Worker SnapshotCredentialResolver reads credential_version=3 from persisted snapshot -> OpenBao ?version=3
	resolver, err := execution.NewSnapshotCredentialResolver(store, baoClient)
	if err != nil {
		t.Fatalf("NewSnapshotCredentialResolver: %v", err)
	}
	creds, err := resolver.ResolveForJob(ctx, "job-wired-1")
	if err != nil {
		t.Fatalf("ResolveForJob failed: %v", err)
	}
	if openBaoQueriedVersion != "3" {
		t.Fatalf("expected OpenBao ?version=3 from snapshot, got %q", openBaoQueriedVersion)
	}
	if creds["security:backend_provider_v1"].Value.Reveal() != "sk-openbao-version-3" {
		t.Fatalf("unexpected resolved secret value")
	}

	// 3. CoreOriginalInput verifies X-Booeluo-SHA256 on OpenOriginal and rejects mismatches
	origInput := &execution.CoreOriginalInput{
		Core:     coreClient,
		MaxBytes: 16 << 20,
		Token:    func(context.Context) (secrets.Secret, error) { return secrets.New("core-read-token"), nil },
	}
	gotBytes, err := origInput.Read(ctx, jobs.AssetContent{StorageRef: "core:post:42", SHA256: origSum})
	if err != nil {
		t.Fatalf("CoreOriginalInput.Read failed: %v", err)
	}
	if string(gotBytes) != string(origPayload) {
		t.Fatalf("original bytes mismatch")
	}
	mu.Lock()
	tamperSHA = true
	mu.Unlock()
	if _, err := origInput.Read(ctx, jobs.AssetContent{StorageRef: "core:post:42", SHA256: origSum}); !errors.Is(err, jobs.ErrInputMismatch) {
		t.Fatalf("expected jobs.ErrInputMismatch on tampered SHA256, got %v", err)
	}

	// 4. coreport.Core.AddTags sends idempotency_key + expected_tag_digest; stale digest -> ErrPreconditionFailed
	wbPort := &coreport.Core{
		Client: coreClient,
		Token:  func(context.Context) (secrets.Secret, error) { return secrets.New("core-write-token"), nil },
	}
	if err := wbPort.AddTags(ctx, 42, []string{"ai_tag"}, []string{"human_tag"}); err != nil {
		t.Fatalf("AddTags with matching expected digest failed: %v", err)
	}
	if err := wbPort.AddTags(ctx, 42, []string{"ai_tag_2"}, []string{"human_tag"}); !errors.Is(err, writeback.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on stale tag digest (409), got %v", err)
	}
	if err := wbPort.RemoveTags(ctx, 42, []string{"human_tag"}, nil); !errors.Is(err, writeback.ErrRejected) {
		t.Fatalf("expected ErrRejected on RemoveTags, got %v", err)
	}

	// 5. SubmitIngestion delegates to POST /core/v1/ingestions
	ing, err := coreClient.SubmitIngestion(ctx, secrets.New("core-upload-token"), "idem-wired-1", "sample.png", origPayload, "sample", "safe")
	if err != nil {
		t.Fatalf("SubmitIngestion failed: %v", err)
	}
	if ing.PostID != 42 || ing.SHA256 != origSHA {
		t.Fatalf("unexpected ingestion response: %+v", ing)
	}
}

func writeTestClientCert(t *testing.T, dir, spiffeURI string) (string, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(spiffeURI)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "core-backend-execution"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath := writePEM(t, dir, "client.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyPath := writePEM(t, dir, "client.key", pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	return certPath, keyPath
}
