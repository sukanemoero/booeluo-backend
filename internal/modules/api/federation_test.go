package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

type stubTokenVerifier struct {
	fn func(ctx context.Context, raw string) (federation.VerifiedToken, error)
}

func (s stubTokenVerifier) VerifyAccessToken(ctx context.Context, raw string) (federation.VerifiedToken, error) {
	return s.fn(ctx, raw)
}

type stubCoreSnapshots struct {
	snaps    map[string]federation.StoredSnapshot
	attempts map[string][]federation.RedemptionAttempt
}

func (s *stubCoreSnapshots) GetSnapshotByJob(_ context.Context, jobID string) (federation.StoredSnapshot, error) {
	v, ok := s.snaps[jobID]
	if !ok {
		return federation.StoredSnapshot{}, federation.ErrSnapshotNotFound
	}
	return v, nil
}
func (s *stubCoreSnapshots) RecordAttemptStart(context.Context, federation.RedemptionAttempt) (int64, error) {
	return 1, nil
}
func (s *stubCoreSnapshots) CommitSnapshot(context.Context, int64, federation.StoredSnapshot) error {
	return nil
}
func (s *stubCoreSnapshots) RecordAttemptOutcome(context.Context, int64, federation.RedemptionAttemptState, int, string, string) error {
	return nil
}
func (s *stubCoreSnapshots) ListAttemptsByJob(_ context.Context, jobID string) ([]federation.RedemptionAttempt, error) {
	return s.attempts[jobID], nil
}

func TestIntegratedAuthRejectsStaticFallbackAndCoreToken(t *testing.T) {
	verifier := stubTokenVerifier{fn: func(_ context.Context, raw string) (federation.VerifiedToken, error) {
		switch raw {
		case "valid-user-jwt":
			return federation.VerifiedToken{
				Issuer:   "https://security.internal/realms/booeluo",
				Subject:  "sub-alice",
				Audience: "backend-api",
				ClientID: "backend-bff",
				JTI:      "jti-alice",
				Scopes:   []string{"backend.jobs.read", "backend.jobs.write"},
			}, nil
		case "valid-admin-jwt":
			return federation.VerifiedToken{
				Issuer:   "https://security.internal/realms/booeluo",
				Subject:  "sub-ops",
				Audience: "backend-api",
				ClientID: "backend-bff",
				JTI:      "jti-ops",
				Scopes:   []string{"backend.jobs.read", "backend.jobs.admin"},
			}, nil
		case "core-only-jwt":
			return federation.VerifiedToken{}, federation.ErrWrongAudience
		case "security-outage-jwt":
			return federation.VerifiedToken{}, federation.ErrSecurityUnavailable
		default:
			return federation.VerifiedToken{}, federation.ErrInvalidToken
		}
	}}

	// Reject static principals when integrated mode is active.
	badOpts := testOptions()
	badOpts.AuthMode = federation.AuthModeIntegrated
	badOpts.TokenVerifier = verifier
	if err := badOpts.Validate(); err == nil || !strings.Contains(err.Error(), "static principals") {
		t.Fatalf("expected integrated mode to reject static principals, got %v", err)
	}

	h := newHarness(t, func(o *Options) {
		o.AuthMode = federation.AuthModeIntegrated
		o.TokenVerifier = verifier
		o.AdminScopes = []string{"backend.jobs.admin"}
		o.Principals = nil
		o.RateLimitRPM = 60
		o.PeerReadiness = PeerReadinessProbes{
			SecurityOIDC:    func(context.Context) error { return nil },
			SecurityOpenBao: func(context.Context) error { return errors.New("sealed") },
			Core:            func(context.Context) error { return errors.New("core down") },
		}
	})

	// 1. Static legacy admin token MUST be rejected (401) in integrated mode!
	if r := h.do("GET", "/v1/workers", adminToken, "", nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("static admin token accepted in integrated mode: %d", r.Code)
	}

	// 2. Core-only token (aud=core-api) MUST be rejected (401)!
	if r := h.do("GET", "/v1/jobs", "core-only-jwt", "", nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("core-only token accepted: %d", r.Code)
	}

	// 3. Security outage fails closed with 503.
	if r := h.do("GET", "/v1/jobs", "security-outage-jwt", "", nil); r.Code != http.StatusServiceUnavailable {
		t.Fatalf("security outage expected 503, got %d", r.Code)
	}

	// 4. Valid user JWT can list own jobs (200) but cannot call admin routes (403).
	if r := h.do("GET", "/v1/jobs", "valid-user-jwt", "", nil); r.Code != http.StatusOK {
		t.Fatalf("valid user JWT /v1/jobs: %d %s", r.Code, r.Body.String())
	}
	if r := h.do("GET", "/v1/workers", "valid-user-jwt", "", nil); r.Code != http.StatusForbidden {
		t.Fatalf("non-admin user JWT /v1/workers: %d", r.Code)
	}

	// 5. Valid Backend admin-scope JWT can access /v1/workers (200).
	if r := h.do("GET", "/v1/workers", "valid-admin-jwt", "", nil); r.Code != http.StatusOK {
		t.Fatalf("admin JWT /v1/workers: %d %s", r.Code, r.Body.String())
	}

	// 6. Liveness remains 200 while Core & OpenBao are degraded; /v1/capabilities reports exact status.
	if r := h.do("GET", "/health/live", "", "", nil); r.Code != http.StatusOK {
		t.Fatalf("/health/live failed during peer outage: %d", r.Code)
	}
	capRes := h.do("GET", "/v1/capabilities", "", "", nil)
	if capRes.Code != http.StatusOK {
		t.Fatalf("/v1/capabilities = %d %s", capRes.Code, capRes.Body.String())
	}
	var caps capabilitiesResponse
	if err := json.Unmarshal(capRes.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if caps.AuthMode != "integrated" || caps.Dependencies["security_oidc"] != "ready" ||
		caps.Dependencies["security_openbao"] != "degraded" || caps.Dependencies["core"] != "degraded" {
		t.Fatalf("unexpected capabilities payload: %+v", caps)
	}
	if caps.Capabilities["separated_media_ingestion"] || caps.Capabilities["separated_tag_writeback"] {
		t.Fatal("capabilities falsely advertised pending separated media/writeback contracts")
	}
}

func TestPublicBuildCommit(t *testing.T) {
	for _, v := range []string{"dev", "", strings.Repeat("A", 64), strings.Repeat("a", 65)} {
		if publicBuildCommit(v) != nil {
			t.Fatal("accepted malformed build identity")
		}
	}
	v := strings.Repeat("abc1", 16)
	if got := publicBuildCommit(v); got == nil || *got != v {
		t.Fatal("missing build identity")
	}
}

func TestBuildInfoDoesNotInventDeploymentMetadata(t *testing.T) {
	h := newHarness(t, nil)
	if rec := h.do("GET", "/v1/build-info", "", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", rec.Code)
	}
	rec := h.do("GET", "/v1/build-info", clientToken, "", nil)
	var data map[string]any
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &data) != nil || len(data) != 5 || data["component"] != "backend" {
		t.Fatal("invalid build information")
	}
	for _, key := range []string{"commit", "version", "channel", "built_at"} {
		if v, ok := data[key]; !ok || v != nil {
			t.Fatalf("expected unknown %s", key)
		}
	}
	var caps capabilitiesResponse
	rec = h.do("GET", "/v1/capabilities", "", "", nil)
	if json.Unmarshal(rec.Body.Bytes(), &caps) != nil || !caps.UXFeatures["build_info_v1"] {
		t.Fatal("missing build information capability")
	}
}

func TestJobExecutionSnapshotInspectionOwnerScoped(t *testing.T) {
	snaps := &stubCoreSnapshots{
		snaps:    map[string]federation.StoredSnapshot{},
		attempts: map[string][]federation.RedemptionAttempt{},
	}
	h := newHarness(t, nil)
	h.srv.st.CoreSnapshots = snaps

	// Create one job owned by client_a.
	create := h.do("POST", "/v1/jobs", clientToken, `{"source_key":"`+fixtureKey+`"}`, map[string]string{"Idempotency-Key": "snap-key-1"})
	if create.Code != http.StatusAccepted {
		t.Fatalf("create job: %d %s", create.Code, create.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(create.Body.Bytes(), &created)

	depConn := int64(10)
	depProfile := int64(30)
	snaps.snaps[created.ID] = federation.StoredSnapshot{
		JobID:            created.ID,
		CoreResourceID:   4,
		CoreRevisionID:   40,
		SnapshotID:       "sha256:" + strings.Repeat("e", 64),
		GrantJTI:         "grant-jti-inspect",
		WorkloadIdentity: "spiffe://security.example.internal/workload/backend",
		CreatedAt:        time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
		Snapshot: federation.ExecutionSnapshot{
			SchemaVersion: 1, StrategyResourceID: 4, StrategyRevisionID: 40, JobID: created.ID,
			SnapshotID: "sha256:" + strings.Repeat("e", 64),
			Revisions: []federation.RegistryRevision{
				{ID: 10, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:key_a"}`)},
				{ID: 20, ResourceID: 2, Kind: "model", Settings: json.RawMessage(`{"model_code":"q"}`), DependencyID: &depConn},
				{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{ModelRevisionID: 20, Role: "vision"}}},
				{ID: 40, ResourceID: 4, Kind: "strategy", Settings: json.RawMessage(`{"semantics_version":1,"timeout_seconds":60}`), DependencyID: &depProfile},
			},
		},
	}
	snaps.attempts[created.ID] = []federation.RedemptionAttempt{
		{ID: 2, JobID: created.ID, CoreResourceID: 4, CoreRevisionID: 40, GrantJTI: "grant-jti-inspect", State: federation.AttemptSucceeded, SnapshotID: "sha256:" + strings.Repeat("e", 64), HTTPStatus: 200},
		{ID: 1, JobID: created.ID, CoreResourceID: 4, CoreRevisionID: 40, GrantJTI: "grant-jti-409", State: federation.AttemptReplay409Unverified, HTTPStatus: 409, ErrorCode: "execution_grant_consumed_without_receipt"},
	}

	// Owner sees persisted snapshot metadata and audited attempts.
	res := h.do("GET", "/v1/jobs/"+created.ID+"/execution-snapshot", clientToken, "", nil)
	if res.Code != http.StatusOK {
		t.Fatalf("owner GET execution-snapshot: %d %s", res.Code, res.Body.String())
	}
	var got executionSnapshotResponse
	if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.Persisted || got.GrantJTI != "grant-jti-inspect" || len(got.Attempts) != 2 || len(got.CredentialRefs) != 1 || got.CredentialRefs[0] != "security:key_a" {
		t.Fatalf("unexpected snapshot response: %+v", got)
	}

	// Another non-admin principal gets 404 (owner isolation).
	if r := h.do("GET", "/v1/jobs/"+created.ID+"/execution-snapshot", client2Token, "", nil); r.Code != http.StatusNotFound {
		t.Fatalf("other principal got %d, want 404", r.Code)
	}
}
