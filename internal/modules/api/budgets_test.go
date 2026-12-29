package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

type stubBudgetAdmin struct {
	accounts map[string]postgres.BudgetAccountSummary
	lastReq  postgres.BudgetLimitsUpdate
	conflict bool
}

func (s *stubBudgetAdmin) ListAccounts(_ context.Context) ([]postgres.BudgetAccountSummary, error) {
	out := make([]postgres.BudgetAccountSummary, 0, len(s.accounts))
	for _, v := range s.accounts {
		out = append(out, v)
	}
	return out, nil
}
func (s *stubBudgetAdmin) GetAccountDetail(_ context.Context, account string) (postgres.BudgetAccountDetail, error) {
	v, ok := s.accounts[account]
	if !ok {
		return postgres.BudgetAccountDetail{}, jobs.ErrNotFound
	}
	return postgres.BudgetAccountDetail{Summary: v}, nil
}
func (s *stubBudgetAdmin) UpsertLimits(_ context.Context, account string, req postgres.BudgetLimitsUpdate) (postgres.BudgetAccountSummary, bool, error) {
	if s.conflict {
		return postgres.BudgetAccountSummary{}, false, jobs.ErrConflict
	}
	s.lastReq = req
	_, existed := s.accounts[account]
	summary := postgres.BudgetAccountSummary{
		Account:            account,
		CapUSD:             req.CapUSD,
		DailyCapUSD:        req.DailyCapUSD,
		SettledUSD:         "1.250000000",
		RemainingUSD:       req.CapUSD,
		MaxAttempts:        req.MaxAttempts,
		MaxLogicalAttempts: req.MaxLogicalAttempts,
		MaxConcurrentPaid:  req.MaxConcurrentPaid,
	}
	s.accounts[account] = summary
	return summary, !existed, nil
}
func (s *stubBudgetAdmin) ResolveReservation(_ context.Context, _, _, _, _ string) error {
	return nil
}

func TestOperatorBudgetAuthorizationAndUpdates(t *testing.T) {
	stub := &stubBudgetAdmin{accounts: map[string]postgres.BudgetAccountSummary{}}
	srv := &Server{st: Stores{BudgetAdmin: stub}, opts: Options{MaxBodyBytes: 64 << 10}}
	member := &principal{name: "member-editor", admin: false}
	admin := &principal{name: "ops-admin", admin: true}

	// Non-admin (even a regular user with connection edit permissions in Core) MUST be denied 403!
	req := httptest.NewRequest(http.MethodGet, "/v1/admin/budgets", nil)
	rec := httptest.NewRecorder()
	srv.listAdminBudgets(rec, req, member)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin GET /v1/admin/budgets: got %d, want 403", rec.Code)
	}

	body := []byte(`{"cap_usd":"10.00","daily_cap_usd":"2.50","max_attempts":500,"max_logical_attempts":5,"max_concurrent_paid":2,"reason":"initial operator cap"}`)
	reqPutDenied := httptest.NewRequest(http.MethodPut, "/v1/admin/budgets/core-conn-7", bytes.NewReader(body))
	reqPutDenied.SetPathValue("account", "core-conn-7")
	reqPutDenied.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.upsertAdminBudget(rec, reqPutDenied, member)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin PUT /v1/admin/budgets/core-conn-7: got %d, want 403", rec.Code)
	}

	// Admin operator succeeds and attributes actor_subject.
	reqPutOK := httptest.NewRequest(http.MethodPut, "/v1/admin/budgets/core-conn-7", bytes.NewReader(body))
	reqPutOK.SetPathValue("account", "core-conn-7")
	reqPutOK.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.upsertAdminBudget(rec, reqPutOK, admin)
	if rec.Code != http.StatusCreated {
		t.Fatalf("admin PUT /v1/admin/budgets/core-conn-7: got %d (%s), want 201", rec.Code, rec.Body.String())
	}
	if stub.lastReq.ActorSubject != "ops-admin" || stub.lastReq.CapUSD != "10.00" || stub.lastReq.DailyCapUSD == nil || *stub.lastReq.DailyCapUSD != "2.50" {
		t.Fatalf("unexpected recorded limits update: %+v", stub.lastReq)
	}
	var got postgres.BudgetAccountSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.Account != "core-conn-7" {
		t.Fatalf("unexpected response body: %s", rec.Body.String())
	}

	// Lowering cap below already committed spend returns 409 Conflict.
	stub.conflict = true
	reqConflict := httptest.NewRequest(http.MethodPut, "/v1/admin/budgets/core-conn-7", bytes.NewReader(body))
	reqConflict.SetPathValue("account", "core-conn-7")
	reqConflict.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.upsertAdminBudget(rec, reqConflict, admin)
	if rec.Code != http.StatusConflict {
		t.Fatalf("cap below committed spend: got %d, want 409", rec.Code)
	}
}
