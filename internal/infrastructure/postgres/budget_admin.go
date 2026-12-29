package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// BudgetAccountSummary is the operator-facing durable view of a single budget account.
type BudgetAccountSummary struct {
	Account            string    `json:"account"`
	CapUSD             string    `json:"cap_usd"`
	DailyCapUSD        *string   `json:"daily_cap_usd,omitempty"`
	DailyUsedUSD       string    `json:"daily_used_usd"`
	SettledUSD         string    `json:"settled_usd"`
	ReservedOpenUSD    string    `json:"reserved_open_usd"`
	UnresolvedUSD      string    `json:"unresolved_usd"`
	RemainingUSD       string    `json:"remaining_usd"`
	Attempts           int       `json:"attempts"`
	MaxAttempts        int       `json:"max_attempts"`
	MaxLogicalAttempts int       `json:"max_logical_attempts"`
	MaxConcurrentPaid  int       `json:"max_concurrent_paid"`
	OpenReservations   int       `json:"open_reservations"`
	UnknownCount       int       `json:"unknown_reservations"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// BudgetAccountEvent is an immutable audit record of an operator or migration budget change.
type BudgetAccountEvent struct {
	ID           int64          `json:"id"`
	Kind         string         `json:"kind"`
	ActorSubject string         `json:"actor_subject"`
	Reason       string         `json:"reason,omitempty"`
	Detail       map[string]any `json:"detail"`
	CreatedAt    time.Time      `json:"created_at"`
}

// BudgetAccountDetail pairs the account summary with recent audit events and unresolved reservations.
type BudgetAccountDetail struct {
	Summary    BudgetAccountSummary    `json:"summary"`
	Events     []BudgetAccountEvent    `json:"events"`
	Unresolved []UnresolvedReservation `json:"unresolved"`
}

// BudgetLimitsUpdate is the operator request to create or update caps without resetting history.
type BudgetLimitsUpdate struct {
	CapUSD             string
	DailyCapUSD        *string
	MaxAttempts        int
	MaxLogicalAttempts int
	MaxConcurrentPaid  int
	ActorSubject       string
	Reason             string
}

// BudgetAdminStore implements transactional operator budget management backed by PostgreSQL.
type BudgetAdminStore struct {
	pool *pgxpool.Pool
}

func NewBudgetAdminStore(pool *pgxpool.Pool) *BudgetAdminStore {
	if pool == nil {
		return nil
	}
	return &BudgetAdminStore{pool: pool}
}

func (s *BudgetAdminStore) ListAccounts(ctx context.Context) ([]BudgetAccountSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT a.id, a.cap_usd::text, a.daily_cap_usd::text,
		       COALESCE((SELECT SUM(CASE WHEN r.status = 'settled' THEN COALESCE(r.actual_usd, r.reserved_usd) ELSE r.reserved_usd END)
		                 FROM budget_reservations r
		                 WHERE r.account_id = a.id AND NOT r.free AND r.status IN ('open', 'settled', 'unknown')
		                   AND r.created_at >= (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')), 0)::text,
		       a.settled_usd::text, a.reserved_open_usd::text, a.unresolved_usd::text,
		       GREATEST(a.cap_usd - a.settled_usd - a.reserved_open_usd - a.unresolved_usd, 0)::text,
		       a.attempts, a.max_attempts, a.max_logical_attempts, a.max_concurrent_paid,
		       (SELECT count(*) FROM budget_reservations r WHERE r.account_id = a.id AND r.status = 'open'),
		       (SELECT count(*) FROM budget_reservations r WHERE r.account_id = a.id AND r.status = 'unknown'),
		       a.updated_at
		FROM budget_accounts a
		ORDER BY a.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []BudgetAccountSummary{}
	for rows.Next() {
		var item BudgetAccountSummary
		if err := rows.Scan(
			&item.Account, &item.CapUSD, &item.DailyCapUSD, &item.DailyUsedUSD,
			&item.SettledUSD, &item.ReservedOpenUSD, &item.UnresolvedUSD, &item.RemainingUSD,
			&item.Attempts, &item.MaxAttempts, &item.MaxLogicalAttempts, &item.MaxConcurrentPaid,
			&item.OpenReservations, &item.UnknownCount, &item.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *BudgetAdminStore) GetAccountDetail(ctx context.Context, account string) (BudgetAccountDetail, error) {
	if !budget.ValidAccountID(account) {
		return BudgetAccountDetail{}, jobs.ErrInvalidArgument
	}
	var item BudgetAccountSummary
	err := s.pool.QueryRow(ctx, `
		SELECT a.id, a.cap_usd::text, a.daily_cap_usd::text,
		       COALESCE((SELECT SUM(CASE WHEN r.status = 'settled' THEN COALESCE(r.actual_usd, r.reserved_usd) ELSE r.reserved_usd END)
		                 FROM budget_reservations r
		                 WHERE r.account_id = a.id AND NOT r.free AND r.status IN ('open', 'settled', 'unknown')
		                   AND r.created_at >= (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')), 0)::text,
		       a.settled_usd::text, a.reserved_open_usd::text, a.unresolved_usd::text,
		       GREATEST(a.cap_usd - a.settled_usd - a.reserved_open_usd - a.unresolved_usd, 0)::text,
		       a.attempts, a.max_attempts, a.max_logical_attempts, a.max_concurrent_paid,
		       (SELECT count(*) FROM budget_reservations r WHERE r.account_id = a.id AND r.status = 'open'),
		       (SELECT count(*) FROM budget_reservations r WHERE r.account_id = a.id AND r.status = 'unknown'),
		       a.updated_at
		FROM budget_accounts a
		WHERE a.id = $1`, account).Scan(
		&item.Account, &item.CapUSD, &item.DailyCapUSD, &item.DailyUsedUSD,
		&item.SettledUSD, &item.ReservedOpenUSD, &item.UnresolvedUSD, &item.RemainingUSD,
		&item.Attempts, &item.MaxAttempts, &item.MaxLogicalAttempts, &item.MaxConcurrentPaid,
		&item.OpenReservations, &item.UnknownCount, &item.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return BudgetAccountDetail{}, jobs.ErrNotFound
	}
	if err != nil {
		return BudgetAccountDetail{}, err
	}

	evRows, err := s.pool.Query(ctx, `
		SELECT id, kind, actor_subject, reason, detail, created_at
		FROM budget_account_events
		WHERE account_id = $1
		ORDER BY id DESC LIMIT 50`, account)
	if err != nil {
		return BudgetAccountDetail{}, err
	}
	defer evRows.Close()
	events := []BudgetAccountEvent{}
	for evRows.Next() {
		var ev BudgetAccountEvent
		var raw []byte
		if err := evRows.Scan(&ev.ID, &ev.Kind, &ev.ActorSubject, &ev.Reason, &raw, &ev.CreatedAt); err != nil {
			return BudgetAccountDetail{}, err
		}
		_ = json.Unmarshal(raw, &ev.Detail)
		events = append(events, ev)
	}
	if err := evRows.Err(); err != nil {
		return BudgetAccountDetail{}, err
	}

	ledger, err := NewBudgetLedger(s.pool, account)
	if err != nil {
		return BudgetAccountDetail{}, err
	}
	unresolved, err := ledger.Unresolved(ctx)
	if err != nil {
		return BudgetAccountDetail{}, err
	}
	if unresolved == nil {
		unresolved = []UnresolvedReservation{}
	}
	return BudgetAccountDetail{Summary: item, Events: events, Unresolved: unresolved}, nil
}

// UpsertLimits transactionally creates or updates an operator budget account.
// It NEVER resets historical spend, attempts, or in-flight reservations, and
// refuses to lower cap_usd below already-committed spend.
func (s *BudgetAdminStore) UpsertLimits(ctx context.Context, account string, req BudgetLimitsUpdate) (BudgetAccountSummary, bool, error) {
	if !budget.ValidAccountID(account) || req.ActorSubject == "" {
		return BudgetAccountSummary{}, false, jobs.ErrInvalidArgument
	}
	spec := budget.AccountSpec{
		CapUSD:             req.CapUSD,
		MaxAttempts:        req.MaxAttempts,
		MaxLogicalAttempts: req.MaxLogicalAttempts,
		MaxConcurrentPaid:  req.MaxConcurrentPaid,
	}.WithDefaults()
	if err := spec.Validate(); err != nil {
		return BudgetAccountSummary{}, false, fmt.Errorf("%w: %v", jobs.ErrInvalidArgument, err)
	}
	var dailyCap any
	if req.DailyCapUSD != nil && *req.DailyCapUSD != "" {
		if err := (budget.AccountSpec{CapUSD: *req.DailyCapUSD}).WithDefaults().Validate(); err != nil {
			return BudgetAccountSummary{}, false, fmt.Errorf("%w: invalid daily_cap_usd: %v", jobs.ErrInvalidArgument, err)
		}
		dailyCap = *req.DailyCapUSD
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return BudgetAccountSummary{}, false, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	detail := map[string]any{
		"cap_usd":              spec.CapUSD,
		"daily_cap_usd":        dailyCap,
		"max_attempts":         spec.MaxAttempts,
		"max_logical_attempts": spec.MaxLogicalAttempts,
		"max_concurrent_paid":  spec.MaxConcurrentPaid,
	}
	var belowCommitted bool
	var created bool
	err = tx.QueryRow(ctx, `
		SELECT $2::numeric < (settled_usd + reserved_open_usd + unresolved_usd)
		FROM budget_accounts WHERE id = $1 FOR UPDATE`, account, spec.CapUSD).Scan(&belowCommitted)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if _, err := tx.Exec(ctx, `
			INSERT INTO budget_accounts (id, cap_usd, daily_cap_usd, smoke_cap_usd, max_attempts, max_logical_attempts, max_concurrent_paid)
			VALUES ($1, $2::numeric, $3::numeric, $2::numeric, $4, $5, $6)`,
			account, spec.CapUSD, dailyCap, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid); err != nil {
			return BudgetAccountSummary{}, false, err
		}
		if err := recordActorBudgetEvent(ctx, tx, account, "created", req.ActorSubject, req.Reason, detail); err != nil {
			return BudgetAccountSummary{}, false, err
		}
		created = true
	case err != nil:
		return BudgetAccountSummary{}, false, err
	default:
		if belowCommitted {
			return BudgetAccountSummary{}, false, fmt.Errorf("%w: cap_usd cannot be lower than already committed spend", jobs.ErrConflict)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE budget_accounts
			SET cap_usd = $2::numeric,
			    daily_cap_usd = $3::numeric,
			    smoke_cap_usd = $2::numeric,
			    max_attempts = $4,
			    max_logical_attempts = $5,
			    max_concurrent_paid = $6,
			    updated_at = now()
			WHERE id = $1`,
			account, spec.CapUSD, dailyCap, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid); err != nil {
			return BudgetAccountSummary{}, false, err
		}
		if err := recordActorBudgetEvent(ctx, tx, account, "limits_changed", req.ActorSubject, req.Reason, detail); err != nil {
			return BudgetAccountSummary{}, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return BudgetAccountSummary{}, false, err
	}
	d, err := s.GetAccountDetail(ctx, account)
	if err != nil {
		return BudgetAccountSummary{}, created, err
	}
	return d.Summary, created, nil
}

func (s *BudgetAdminStore) ResolveReservation(ctx context.Context, account, reservationID, actualUSD, note string) error {
	ledger, err := NewBudgetLedger(s.pool, account)
	if err != nil {
		return err
	}
	return ledger.Resolve(ctx, reservationID, actualUSD, note)
}

func recordActorBudgetEvent(ctx context.Context, tx pgx.Tx, account, kind, actor, reason string, detail map[string]any) error {
	b, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO budget_account_events (account_id, kind, actor_subject, reason, detail) VALUES ($1, $2, $3, $4, $5)`,
		account, kind, actor, reason, b)
	return err
}
