package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// BudgetAdminService exposes operator-only transactional budget controls.
// Connection edit/use grants NEVER confer budget administration rights.
type BudgetAdminService interface {
	ListAccounts(ctx context.Context) ([]postgres.BudgetAccountSummary, error)
	GetAccountDetail(ctx context.Context, account string) (postgres.BudgetAccountDetail, error)
	UpsertLimits(ctx context.Context, account string, req postgres.BudgetLimitsUpdate) (postgres.BudgetAccountSummary, bool, error)
	ResolveReservation(ctx context.Context, account, reservationID, actualUSD, note string) error
}

var budgetAdminRouteTable = []routeSpec{
	{http.MethodGet, "/v1/admin/budgets", authClient, true, (*Server).listAdminBudgets},
	{http.MethodGet, "/v1/admin/budgets/{account}", authClient, true, (*Server).getAdminBudget},
	{http.MethodPut, "/v1/admin/budgets/{account}", authClient, true, (*Server).upsertAdminBudget},
	{http.MethodPost, "/v1/admin/budgets/{account}/reservations/{id}/resolve", authClient, true, (*Server).resolveAdminBudgetReservation},
}

func (s *Server) listAdminBudgets(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if p == nil || !p.admin {
		s.writeError(w, r, errForbidden)
		return
	}
	if s.st.BudgetAdmin == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	items, err := s.st.BudgetAdmin.ListAccounts(r.Context())
	if err != nil {
		s.storeError(w, r, "list budget accounts", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) getAdminBudget(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if p == nil || !p.admin {
		s.writeError(w, r, errForbidden)
		return
	}
	if s.st.BudgetAdmin == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	account := strings.TrimSpace(r.PathValue("account"))
	if !budget.ValidAccountID(account) {
		s.writeError(w, r, badRequest("invalid_budget_account", "invalid budget account identifier"))
		return
	}
	detail, err := s.st.BudgetAdmin.GetAccountDetail(r.Context(), account)
	if errors.Is(err, jobs.ErrNotFound) {
		s.writeError(w, r, errNotFound)
		return
	}
	if err != nil {
		s.storeError(w, r, "get budget account", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, detail)
}

func (s *Server) upsertAdminBudget(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if p == nil || !p.admin {
		s.writeError(w, r, errForbidden)
		return
	}
	if s.st.BudgetAdmin == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	account := strings.TrimSpace(r.PathValue("account"))
	if !budget.ValidAccountID(account) {
		s.writeError(w, r, badRequest("invalid_budget_account", "invalid budget account identifier"))
		return
	}
	var body struct {
		CapUSD             string  `json:"cap_usd"`
		DailyCapUSD        *string `json:"daily_cap_usd"`
		MaxAttempts        int     `json:"max_attempts"`
		MaxLogicalAttempts int     `json:"max_logical_attempts"`
		MaxConcurrentPaid  int     `json:"max_concurrent_paid"`
		Reason             string  `json:"reason"`
	}
	if e := s.decodeJSON(w, r, &body); e != nil {
		s.writeError(w, r, e)
		return
	}
	if len(body.Reason) > 256 {
		s.writeError(w, r, badRequest("invalid_parameter", "reason exceeds 256 bytes"))
		return
	}
	if strings.TrimSpace(body.CapUSD) == "" || body.MaxAttempts < 1 || body.MaxLogicalAttempts < 1 || body.MaxConcurrentPaid < 1 {
		s.writeError(w, r, badRequest("invalid_budget_limits", "invalid budget cap or concurrency bounds"))
		return
	}
	summary, created, err := s.st.BudgetAdmin.UpsertLimits(r.Context(), account, postgres.BudgetLimitsUpdate{
		CapUSD:             strings.TrimSpace(body.CapUSD),
		DailyCapUSD:        body.DailyCapUSD,
		MaxAttempts:        body.MaxAttempts,
		MaxLogicalAttempts: body.MaxLogicalAttempts,
		MaxConcurrentPaid:  body.MaxConcurrentPaid,
		ActorSubject:       p.name,
		Reason:             strings.TrimSpace(body.Reason),
	})
	switch {
	case errors.Is(err, jobs.ErrInvalidArgument):
		s.writeError(w, r, badRequest("invalid_budget_limits", "invalid budget cap or concurrency bounds"))
		return
	case errors.Is(err, jobs.ErrConflict):
		s.writeError(w, r, newError(http.StatusConflict, "budget_cap_below_committed", "cumulative cap_usd cannot be reduced below already committed spend"))
		return
	case err != nil:
		s.storeError(w, r, "upsert budget account", err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.writeJSON(w, r, status, summary)
}

func (s *Server) resolveAdminBudgetReservation(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if p == nil || !p.admin {
		s.writeError(w, r, errForbidden)
		return
	}
	if s.st.BudgetAdmin == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	account := strings.TrimSpace(r.PathValue("account"))
	resID := strings.TrimSpace(r.PathValue("id"))
	if !budget.ValidAccountID(account) || resID == "" {
		s.writeError(w, r, badRequest("invalid_parameter", "valid budget account and reservation ID required"))
		return
	}
	var body struct {
		ActualUSD string `json:"actual_usd"`
		Note      string `json:"note"`
	}
	if e := s.decodeJSON(w, r, &body); e != nil {
		s.writeError(w, r, e)
		return
	}
	note := strings.TrimSpace(body.Note)
	if note != "" {
		note = "operator=" + p.name + ": " + note
	}
	err := s.st.BudgetAdmin.ResolveReservation(r.Context(), account, resID, strings.TrimSpace(body.ActualUSD), note)
	switch {
	case errors.Is(err, jobs.ErrInvalidArgument):
		s.writeError(w, r, badRequest("invalid_resolution", "invalid reservation resolution payload"))
		return
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errNotFound)
		return
	case errors.Is(err, jobs.ErrConflict):
		s.conflict(w, r)
		return
	case err != nil:
		s.storeError(w, r, "resolve budget reservation", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"account": account, "reservation_id": resID, "resolved": true})
}
