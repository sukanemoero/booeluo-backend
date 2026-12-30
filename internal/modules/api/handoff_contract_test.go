package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

func apiHandoffFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "handoff", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func assertBodyMatchesFixture(t *testing.T, body []byte, fixture string) {
	t.Helper()
	var got, want any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal response: %v (%s)", err, string(body))
	}
	if err := json.Unmarshal(apiHandoffFixture(t, fixture), &want); err != nil {
		t.Fatalf("unmarshal fixture %s: %v", fixture, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("HTTP response differs from %s:\ngot:  %s\nwant: %s", fixture, string(body), string(apiHandoffFixture(t, fixture)))
	}
}

func TestHandoffCoreSearchAndGraphHTTPContracts(t *testing.T) {
	validClaims := federation.VerifiedToken{
		Issuer:  "https://sec.example",
		Subject: "alice",
		Scopes:  []string{"core.registry.use", "core.library.read"},
	}
	owner, err := validClaims.PrincipalKey()
	if err != nil {
		t.Fatal(err)
	}
	a, b := 0.99, 0.2
	srv := &Server{
		opts: Options{
			AuthMode:     federation.AuthModeIntegrated,
			MaxBodyBytes: 64 << 10,
			CoreTokenVerifier: stubTokenVerifier{fn: func(_ context.Context, _ string) (federation.VerifiedToken, error) {
				return validClaims, nil
			}},
		},
		st: Stores{
			CoreSearch: func(_ context.Context, gotOwner string, req federation.CoreSearchRequest, tok secrets.Secret) (federation.CoreSearchResult, error) {
				if gotOwner != owner || tok.Empty() {
					t.Fatalf("unexpected owner=%q or empty token", gotOwner)
				}
				if req.Mode == "text_query" {
					return federation.CoreSearchResult{
						SearchMode:            "text_query",
						QueryRepresentation:   "embedding",
						ProfileResourceID:     req.ProfileResourceID,
						ProfileRevisionID:     req.ProfileRevisionID,
						VectorSpaceCompatible: true,
						Complete:              true,
						Stages: federation.CoreSearchStageMetrics{
							QueryEmbeddingStatus: "succeeded",
							RetrievalStatus:      "succeeded",
							RerankStatus:         "applied",
							CandidatesScanned:    2,
							CandidatesAuthorized: 2,
							RerankInputCount:     2,
						},
						Hits: []federation.CoreSearchHit{
							{PostID: 102, RetrievalDistance: 0.25, RerankScore: &a, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
							{PostID: 101, RetrievalDistance: 0.1, RerankScore: &b, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
						},
					}, nil
				}
				return federation.CoreSearchResult{
					SearchMode:            req.Mode,
					QueryRepresentation:   req.Representation,
					ProfileResourceID:     req.ProfileResourceID,
					ProfileRevisionID:     req.ProfileRevisionID,
					VectorSpaceCompatible: true,
					Complete:              true,
					Stages: federation.CoreSearchStageMetrics{
						QueryEmbeddingStatus: "not_used",
						RetrievalStatus:      "succeeded",
						RerankStatus:         "disabled",
						CandidatesScanned:    2,
						CandidatesAuthorized: 2,
					},
					Hits: []federation.CoreSearchHit{
						{PostID: 101, RetrievalDistance: 0.1, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
						{PostID: 102, RetrievalDistance: 0.25, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
					},
				}, nil
			},
			NativeGraph: func(_ context.Context, gotOwner string, req federation.NativeGraphRequest, tok secrets.Secret) (federation.NativeGraphResult, error) {
				if gotOwner != owner || tok.Empty() {
					t.Fatalf("unexpected owner=%q or empty token", gotOwner)
				}
				return federation.NativeGraphResult{
					ProfileResourceID: req.ProfileResourceID,
					ProfileRevisionID: req.ProfileRevisionID,
					Representation:    req.Representation,
					Complete:          true,
					Nodes: []federation.NativeGraphNode{
						{PostID: 100, X: 0, Y: 0, Origin: true},
						{PostID: 101, X: 0.1, Y: 0.2},
					},
					Edges: []federation.NativeGraphEdge{
						{SourcePostID: 100, TargetPostID: 101, Distance: 0.1},
					},
				}, nil
			},
		},
	}
	reader := &principal{name: owner, scopes: []string{"backend.jobs.read"}}

	// 1. Canonical text_query search matches shared fixture byte-for-byte in JSON semantics.
	req := httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-text.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec := httptest.NewRecorder()
	srv.coreSearch(rec, req, reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/core/search text_query: got %d (%s)", rec.Code, rec.Body.String())
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "search-text.response.json")

	// 2. Canonical stored_vector search matches shared fixture.
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-stored.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/core/search stored_vector: got %d (%s)", rec.Code, rec.Body.String())
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "search-stored.response.json")

	// 3. Canonical image_query accepted.
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-image.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, reader)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("read-only principal could submit image query: %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-image.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, &principal{name: owner, scopes: []string{"backend.jobs.write"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/core/search image_query: got %d (%s)", rec.Code, rec.Body.String())
	}

	// 4. Legacy obsolete wire shape rejected with 400.
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-legacy.invalid.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, reader)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("obsolete search payload must fail with 400, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 5. Missing delegation token rejected with 401; wrong identity rejected with 403.
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-stored.request.json")))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, reader)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing delegation token: got %d, want 401", rec.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/core/search", bytes.NewReader(apiHandoffFixture(t, "search-stored.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.coreSearch(rec, req, &principal{name: "https://sec.example|bob", scopes: []string{"backend.jobs.read"}})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mismatched principal: got %d, want 403", rec.Code)
	}

	// 6. Canonical graph request/response matches shared fixture.
	req = httptest.NewRequest(http.MethodPost, "/v1/core/graph", bytes.NewReader(apiHandoffFixture(t, "graph.request.json")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.nativeGraph(rec, req, reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/core/graph: got %d (%s)", rec.Code, rec.Body.String())
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "graph.response.json")

	// 7. Invalid graph representation rejected with 400.
	badGraph := []byte(`{"profile_resource_id":21,"profile_revision_id":42,"representation":"invalid_rep","seed_post_id":100,"top_k":2}`)
	req = httptest.NewRequest(http.MethodPost, "/v1/core/graph", bytes.NewReader(badGraph))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Core-Delegation-Token", "core-token")
	rec = httptest.NewRecorder()
	srv.nativeGraph(rec, req, reader)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid graph representation: got %d, want 400", rec.Code)
	}
}

func TestHandoffBudgetHTTPContracts(t *testing.T) {
	daily := "0.25000000"
	updated, _ := time.Parse(time.RFC3339, "2026-12-29T00:00:00Z")
	fixedSummary := postgres.BudgetAccountSummary{
		Account:            "core-conn-7",
		CapUSD:             "0.50000000",
		DailyCapUSD:        &daily,
		DailyUsedUSD:       "0.01500000",
		SettledUSD:         "0.01500000",
		ReservedOpenUSD:    "0.00500000",
		UnresolvedUSD:      "0.00000000",
		RemainingUSD:       "0.48000000",
		Attempts:           2,
		MaxAttempts:        20,
		MaxLogicalAttempts: 2,
		MaxConcurrentPaid:  1,
		OpenReservations:   1,
		UnknownCount:       0,
		UpdatedAt:          updated,
	}
	stub := &fixtureBudgetAdmin{summary: fixedSummary}
	srv := &Server{st: Stores{BudgetAdmin: stub}, opts: Options{MaxBodyBytes: 64 << 10}}
	admin := &principal{name: "ops-admin", admin: true}

	// PUT with canonical fixture succeeds and matches budget-summary.response.json.
	req := httptest.NewRequest(http.MethodPut, "/v1/admin/budgets/core-conn-7", bytes.NewReader(apiHandoffFixture(t, "budget-put.request.json")))
	req.SetPathValue("account", "core-conn-7")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.upsertAdminBudget(rec, req, admin)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT /v1/admin/budgets/core-conn-7: got %d (%s)", rec.Code, rec.Body.String())
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "budget-summary.response.json")

	// PUT with obsolete legacy monthly_cap_usd payload fails closed with 400.
	req = httptest.NewRequest(http.MethodPut, "/v1/admin/budgets/core-conn-7", bytes.NewReader(apiHandoffFixture(t, "budget-legacy.invalid.json")))
	req.SetPathValue("account", "core-conn-7")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.upsertAdminBudget(rec, req, admin)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("legacy budget payload must fail with 400, got %d (%s)", rec.Code, rec.Body.String())
	}

	// GET list matches budget-list.response.json.
	req = httptest.NewRequest(http.MethodGet, "/v1/admin/budgets", nil)
	rec = httptest.NewRecorder()
	srv.listAdminBudgets(rec, req, admin)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/admin/budgets: got %d", rec.Code)
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "budget-list.response.json")

	// GET detail matches budget-detail.response.json.
	req = httptest.NewRequest(http.MethodGet, "/v1/admin/budgets/core-conn-7", nil)
	req.SetPathValue("account", "core-conn-7")
	rec = httptest.NewRecorder()
	srv.getAdminBudget(rec, req, admin)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/admin/budgets/core-conn-7: got %d", rec.Code)
	}
	assertBodyMatchesFixture(t, rec.Body.Bytes(), "budget-detail.response.json")
}

type fixtureBudgetAdmin struct {
	summary postgres.BudgetAccountSummary
}

func (f *fixtureBudgetAdmin) ListAccounts(_ context.Context) ([]postgres.BudgetAccountSummary, error) {
	return []postgres.BudgetAccountSummary{f.summary}, nil
}
func (f *fixtureBudgetAdmin) GetAccountDetail(_ context.Context, _ string) (postgres.BudgetAccountDetail, error) {
	return postgres.BudgetAccountDetail{
		Summary:    f.summary,
		Events:     []postgres.BudgetAccountEvent{},
		Unresolved: []postgres.UnresolvedReservation{},
	}, nil
}
func (f *fixtureBudgetAdmin) UpsertLimits(_ context.Context, _ string, _ postgres.BudgetLimitsUpdate) (postgres.BudgetAccountSummary, bool, error) {
	return f.summary, true, nil
}
func (f *fixtureBudgetAdmin) ResolveReservation(_ context.Context, _, _, _, _ string) error {
	return nil
}
