package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// BudgetLedger is the native PostgreSQL implementation of budget.Ledger
// (migrations 0025 and 0026) for one budget account. It is the budget
// authority of the normal deployment: the api and every worker reserve
// through the same account row, so admission is atomic across processes,
// and usage survives restarts and recreated containers.
//
// Every operation runs in one transaction that first locks the account row
// (SELECT ... FOR UPDATE): reservations and settlements of one account are
// strictly serialized, and the running totals on the account row change
// together with the reservation row or not at all. Money never passes
// through a Go float: amounts are decimal strings compared and summed by
// PostgreSQL numeric arithmetic.
//
// Committed money is settled_usd + reserved_open_usd + unresolved_usd. A
// reservation settled as unknown keeps consuming its amount (unresolved_usd)
// until an operator resolves it (Resolve); nothing times out into freed
// budget.
type BudgetLedger struct {
	pool    *pgxpool.Pool
	account string
}

// NewBudgetLedger returns the ledger of account.
func NewBudgetLedger(pool *pgxpool.Pool, account string) (*BudgetLedger, error) {
	if !budget.ValidAccountID(account) {
		return nil, fmt.Errorf("%w: budget account id %q is invalid", jobs.ErrInvalidArgument, account)
	}
	return &BudgetLedger{pool: pool, account: account}, nil
}

// Account returns the account id.
func (l *BudgetLedger) Account() string { return l.account }

// CapacityAccount opts the native ledger into durable capacity deferrals.
// Legacy CLI ledgers do not expose this interface.
func (l *BudgetLedger) CapacityAccount() string { return l.account }

func ledgerErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", budget.ErrLedger, fmt.Sprintf(format, a...))
}

func newReservationID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "res-" + hex.EncodeToString(b[:]), nil
}

func (l *BudgetLedger) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return ledgerErr("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return ledgerErr("commit: %v", err)
	}
	return nil
}

// Reserve implements budget.Ledger. A refusal (budget.RefusedError) admits
// nothing and changes nothing; any database failure is budget.ErrLedger,
// which callers treat as "do not send".
func (l *BudgetLedger) Reserve(ctx context.Context, r budget.ReserveRequest) (budget.Reservation, error) {
	if err := budget.CheckReserve(r); err != nil {
		return budget.Reservation{}, err
	}
	phase := r.Phase
	if phase == "" {
		phase = budget.PhaseCampaign
	}
	id, err := newReservationID()
	if err != nil {
		return budget.Reservation{}, ledgerErr("reservation id: %v", err)
	}
	var out budget.Reservation
	err = l.tx(ctx, func(tx pgx.Tx) error {
		var attemptsLeft, overCap, overSmoke, overDaily bool
		var maxLogical, maxPaid int
		err := tx.QueryRow(ctx, `
			SELECT attempts < max_attempts,
			       NOT $3::boolean AND settled_usd + reserved_open_usd + unresolved_usd + $2::numeric > cap_usd,
			       NOT $3::boolean AND $4 = 'smoke' AND smoke_committed_usd + $2::numeric > smoke_cap_usd,
			       NOT $3::boolean AND daily_cap_usd IS NOT NULL AND (
			           COALESCE((SELECT SUM(CASE WHEN r.status = 'settled' THEN COALESCE(r.actual_usd, r.reserved_usd) ELSE r.reserved_usd END)
			                     FROM budget_reservations r
			                     WHERE r.account_id = budget_accounts.id AND NOT r.free AND r.status IN ('open', 'settled', 'unknown')
			                       AND r.created_at >= (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')), 0)
			           + $2::numeric > daily_cap_usd
			       ),
			       max_logical_attempts, max_concurrent_paid
			FROM budget_accounts WHERE id = $1 FOR UPDATE`, l.account, r.EstUSD, r.Free, string(phase)).
			Scan(&attemptsLeft, &overCap, &overSmoke, &overDaily, &maxLogical, &maxPaid)
		if errors.Is(err, pgx.ErrNoRows) {
			return ledgerErr("budget account %q does not exist (run migrate to provision it)", l.account)
		}
		if err != nil {
			return ledgerErr("lock account: %v", err)
		}
		var logical, openPaid int
		if err := tx.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM budget_reservations WHERE account_id = $1 AND logical_id = $2),
			       (SELECT count(*) FROM budget_reservations WHERE account_id = $1 AND status = 'open' AND NOT free)`,
			l.account, r.LogicalID).Scan(&logical, &openPaid); err != nil {
			return ledgerErr("count reservations: %v", err)
		}
		switch {
		case !attemptsLeft:
			return &budget.RefusedError{Reason: "attempt limit of the budget account is reached"}
		case logical >= maxLogical:
			return &budget.RefusedError{Reason: "attempt limit of this logical request is reached"}
		case overCap:
			return &budget.RefusedError{Reason: "spending cap of the budget account would be exceeded"}
		case overDaily:
			return &budget.RefusedError{Reason: "daily spending cap of the budget account would be exceeded"}
		case overSmoke:
			return &budget.RefusedError{Reason: "smoke phase cap of the budget account would be exceeded"}
		case !r.Free && openPaid >= maxPaid:
			return &budget.RefusedError{Reason: "paid concurrency limit of the budget account is reached", Concurrency: true}
		}
		out = budget.Reservation{ID: id, Attempt: logical + 1}
		if err := tx.QueryRow(ctx, `
			INSERT INTO budget_reservations
			    (id, account_id, logical_id, attempt, phase, capability, model, upstream, purpose, fixture_ref,
			     price_snapshot, bounds, estimated_usd, reserved_usd, free)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::numeric,
			        CASE WHEN $14::boolean THEN 0 ELSE $13::numeric END, $14)
			RETURNING reserved_usd::text`,
			id, l.account, r.LogicalID, out.Attempt, string(phase), r.Capability, r.Model, nullStr(r.Upstream),
			nullStr(r.Purpose), nullStr(r.FixtureRef), nullStr(r.PriceSnapshot), nullStr(r.Bounds), r.EstUSD, r.Free).
			Scan(&out.ReservedUSD); err != nil {
			return ledgerErr("insert reservation: %v", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE budget_accounts SET
			    attempts = attempts + 1,
			    reserved_open_usd = reserved_open_usd + $2::numeric,
			    smoke_committed_usd = smoke_committed_usd + CASE WHEN $3 = 'smoke' THEN $2::numeric ELSE 0 END,
			    updated_at = now()
			WHERE id = $1`, l.account, out.ReservedUSD, string(phase)); err != nil {
			return ledgerErr("update account: %v", err)
		}
		return nil
	})
	if err != nil {
		return budget.Reservation{}, err
	}
	return out, nil
}

func settledStatus(s budget.SettleStatus) string { return "settled_" + string(s) }

// Settle implements budget.Ledger. It is idempotent: repeating the same
// settlement of a reservation succeeds without changing anything, while a
// different settlement of an already settled reservation is refused.
func (l *BudgetLedger) Settle(ctx context.Context, s budget.SettleRequest) error {
	if err := budget.CheckSettle(s); err != nil {
		return err
	}
	return l.tx(ctx, func(tx pgx.Tx) error {
		if err := l.lockAccount(ctx, tx); err != nil {
			return err
		}
		var status, phase string
		var same bool
		err := tx.QueryRow(ctx, `
			SELECT status, phase, actual_usd IS NOT DISTINCT FROM $3::numeric(14, 9)
			FROM budget_reservations WHERE id = $1 AND account_id = $2 FOR UPDATE`,
			s.ReservationID, l.account, s.ActualUSD).Scan(&status, &phase, &same)
		if errors.Is(err, pgx.ErrNoRows) {
			return ledgerErr("reservation %s does not exist in account %q", s.ReservationID, l.account)
		}
		if err != nil {
			return ledgerErr("lock reservation: %v", err)
		}
		want := settledStatus(s.Status)
		if status != "open" {
			if status == want && (same || s.Status == budget.SettleUnknown) {
				return nil
			}
			return ledgerErr("reservation %s is already settled as %s", s.ReservationID, status)
		}
		actual := s.ActualUSD
		if s.Status == budget.SettleUnknown {
			// The real cost is not known: the reserved amount stays held.
			actual = "0"
		}
		var usage any
		if s.UsageJSON != "" {
			usage = []byte(s.UsageJSON)
		}
		var reserved string
		if err := tx.QueryRow(ctx, `
			UPDATE budget_reservations SET status = $2, actual_usd = $3::numeric, provider_request_id = $4,
			    usage_json = $5, note = $6, settled_at = now()
			WHERE id = $1 RETURNING reserved_usd::text`,
			s.ReservationID, want, actual, nullStr(s.ProviderRequestID), usage, nullStr(s.Note)).Scan(&reserved); err != nil {
			return ledgerErr("settle reservation: %v", err)
		}
		if s.Status == budget.SettleUnknown {
			_, err = tx.Exec(ctx, `
				UPDATE budget_accounts SET reserved_open_usd = reserved_open_usd - $2::numeric,
				    unresolved_usd = unresolved_usd + $2::numeric, updated_at = now()
				WHERE id = $1`, l.account, reserved)
		} else {
			_, err = tx.Exec(ctx, `
				UPDATE budget_accounts SET
				    reserved_open_usd = reserved_open_usd - $2::numeric,
				    settled_usd = settled_usd + $3::numeric,
				    smoke_committed_usd = GREATEST(smoke_committed_usd +
				        CASE WHEN $4 = 'smoke' THEN $3::numeric - $2::numeric ELSE 0 END, 0),
				    updated_at = now()
				WHERE id = $1`, l.account, reserved, actual, phase)
		}
		if err != nil {
			return ledgerErr("update account: %v", err)
		}
		return nil
	})
}

func (l *BudgetLedger) lockAccount(ctx context.Context, tx pgx.Tx) error {
	var one int
	err := tx.QueryRow(ctx, "SELECT 1 FROM budget_accounts WHERE id = $1 FOR UPDATE", l.account).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledgerErr("budget account %q does not exist (run migrate to provision it)", l.account)
	}
	if err != nil {
		return ledgerErr("lock account: %v", err)
	}
	return nil
}

// Status implements budget.Ledger.
func (l *BudgetLedger) Status(ctx context.Context) (budget.Status, error) {
	st := budget.Status{OK: true, Account: l.account, OpenPaidReservations: []string{}, UnknownReservations: []string{}}
	err := l.pool.QueryRow(ctx, `
		SELECT settled_usd::text, unresolved_usd::text, reserved_open_usd::text,
		       (settled_usd + reserved_open_usd + unresolved_usd)::numeric(14, 9)::text,
		       GREATEST(smoke_cap_usd - smoke_committed_usd, 0)::numeric(14, 9)::text,
		       GREATEST(cap_usd - settled_usd - reserved_open_usd - unresolved_usd, 0)::numeric(14, 9)::text,
		       attempts, max_attempts, GREATEST(max_attempts - attempts, 0), cap_usd::text, max_concurrent_paid
		FROM budget_accounts WHERE id = $1`, l.account).
		Scan(&st.SettledUSD, &st.UnresolvedUSD, &st.InFlightReservedUSD, &st.CommittedUSD, &st.RemainingSmokeUSD,
			&st.RemainingTotalUSD, &st.Attempts, &st.MaxAttempts, &st.RemainingAttempts, &st.CapUSD, &st.MaxConcurrentPaid)
	if errors.Is(err, pgx.ErrNoRows) {
		return budget.Status{}, ledgerErr("budget account %q does not exist (run migrate to provision it)", l.account)
	}
	if err != nil {
		return budget.Status{}, ledgerErr("read account: %v", err)
	}
	rows, err := l.pool.Query(ctx, `
		SELECT r.id, r.status FROM budget_reservations r
		WHERE r.account_id = $1 AND (r.status = 'open' AND NOT r.free
		   OR r.status = 'settled_unknown' AND NOT EXISTS (SELECT 1 FROM budget_reconciliations c WHERE c.reservation_id = r.id))
		ORDER BY r.created_at, r.id LIMIT 1000`, l.account)
	if err != nil {
		return budget.Status{}, ledgerErr("read reservations: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, status string
		if err := rows.Scan(&id, &status); err != nil {
			return budget.Status{}, ledgerErr("read reservations: %v", err)
		}
		if status == "open" {
			st.OpenPaidReservations = append(st.OpenPaidReservations, id)
		} else {
			st.UnknownReservations = append(st.UnknownReservations, id)
		}
	}
	if err := rows.Err(); err != nil {
		return budget.Status{}, ledgerErr("read reservations: %v", err)
	}
	return st, nil
}

// UnresolvedReservation is a reservation that still holds money without a
// known outcome: open (its process may still be running, or died before
// settling) or settled as unknown and not yet resolved.
type UnresolvedReservation struct {
	ID          string    `json:"reservation_id"`
	Account     string    `json:"account"`
	Status      string    `json:"status"`
	Capability  string    `json:"capability"`
	Model       string    `json:"model"`
	LogicalID   string    `json:"logical_id"`
	Attempt     int       `json:"attempt"`
	ReservedUSD string    `json:"reserved_usd"`
	Free        bool      `json:"free"`
	CreatedAt   time.Time `json:"created_at"`
	// JobID and StepID come from the provider request record, when one
	// was written.
	JobID  string `json:"job_id,omitempty"`
	StepID string `json:"step_id,omitempty"`
	// RequestState is the provider request record's state ("" when the
	// process stopped before recording).
	RequestState string `json:"request_state,omitempty"`
}

// Unresolved lists the reservations of the account that hold money without
// a known outcome, oldest first.
func (l *BudgetLedger) Unresolved(ctx context.Context) ([]UnresolvedReservation, error) {
	rows, err := l.pool.Query(ctx, `
		SELECT r.id, r.account_id, r.status, r.capability, r.model, r.logical_id, r.attempt, r.reserved_usd::text, r.free,
		       r.created_at, coalesce(p.job_id::text, ''), coalesce(p.step_id::text, ''), coalesce(p.state, '')
		FROM budget_reservations r
		LEFT JOIN provider_requests p ON p.budget_reservation_ref = r.id
		WHERE r.account_id = $1 AND (r.status = 'open'
		   OR r.status = 'settled_unknown' AND NOT EXISTS (SELECT 1 FROM budget_reconciliations c WHERE c.reservation_id = r.id))
		ORDER BY r.created_at, r.id LIMIT 1000`, l.account)
	if err != nil {
		return nil, ledgerErr("read reservations: %v", err)
	}
	defer rows.Close()
	out := []UnresolvedReservation{}
	for rows.Next() {
		var u UnresolvedReservation
		if err := rows.Scan(&u.ID, &u.Account, &u.Status, &u.Capability, &u.Model, &u.LogicalID, &u.Attempt, &u.ReservedUSD,
			&u.Free, &u.CreatedAt, &u.JobID, &u.StepID, &u.RequestState); err != nil {
			return nil, ledgerErr("read reservations: %v", err)
		}
		out = append(out, u)
	}
	if err := rows.Err(); err != nil {
		return nil, ledgerErr("read reservations: %v", err)
	}
	return out, nil
}

// Resolve is the explicit operator reconciliation of one reservation whose
// outcome the application could not establish: actualUSD is what the
// provider really charged (from its dashboard or invoice; "0" when the
// request never ran), note says how that was established.
//
// An open reservation is settled (as ok with actualUSD); a reservation
// settled as unknown gets a reconciliation row that moves its held amount
// out of unresolved_usd and adds actualUSD to settled_usd. Either way the
// reservation is resolved exactly once: a second Resolve is refused.
func (l *BudgetLedger) Resolve(ctx context.Context, reservationID, actualUSD, note string) error {
	if note == "" || len(note) > 512 {
		return fmt.Errorf("%w: a note of 1..512 bytes saying how the cost was established is required", jobs.ErrInvalidArgument)
	}
	if err := budget.CheckSettle(budget.SettleRequest{ReservationID: reservationID, ActualUSD: actualUSD, Status: budget.SettleOK, Note: note}); err != nil {
		return err
	}
	var open bool
	err := l.tx(ctx, func(tx pgx.Tx) error {
		if err := l.lockAccount(ctx, tx); err != nil {
			return err
		}
		var status, reserved string
		err := tx.QueryRow(ctx, `SELECT status, reserved_usd::text FROM budget_reservations
			WHERE id = $1 AND account_id = $2 FOR UPDATE`, reservationID, l.account).Scan(&status, &reserved)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: reservation %s in budget account %q", jobs.ErrNotFound, reservationID, l.account)
		}
		if err != nil {
			return ledgerErr("lock reservation: %v", err)
		}
		switch status {
		case "open":
			open = true
			return nil
		case "settled_unknown":
		default:
			return fmt.Errorf("%w: reservation %s is already settled (%s); nothing to resolve", jobs.ErrConflict, reservationID, status)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO budget_reconciliations (reservation_id, account_id, released_usd, resolved_usd, note)
			VALUES ($1, $2, $3::numeric, $4::numeric, $5) ON CONFLICT (reservation_id) DO NOTHING`,
			reservationID, l.account, reserved, actualUSD, note)
		if err != nil {
			return ledgerErr("insert reconciliation: %v", err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("%w: reservation %s is already resolved", jobs.ErrConflict, reservationID)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE budget_accounts SET unresolved_usd = unresolved_usd - $2::numeric,
			    settled_usd = settled_usd + $3::numeric, updated_at = now()
			WHERE id = $1`, l.account, reserved, actualUSD); err != nil {
			return ledgerErr("update account: %v", err)
		}
		return nil
	})
	if err != nil || !open {
		return err
	}
	return l.Settle(ctx, budget.SettleRequest{ReservationID: reservationID, ActualUSD: actualUSD, Status: budget.SettleOK,
		Note: "operator: " + truncateNote(note)})
}

func truncateNote(n string) string {
	out := make([]byte, 0, len(n))
	for i := 0; i < len(n) && len(out) < 200; i++ {
		if c := n[i]; c >= 0x20 && c <= 0x7e {
			out = append(out, c)
		}
	}
	return string(out)
}

// ErrLegacySpending is returned by EnsureBudgetAccount when a new account
// would start at zero although this database records paid provider
// requests made under another budget authority.
var ErrLegacySpending = errors.New("earlier paid provider requests are not accounted for")

// EnsureBudgetAccount creates the account with spec, or updates the limits
// of an existing one (provisioning: run by migrate with the migration
// role). Usage counters are never reset or lowered. Changed limits apply to
// the next reservation; history and the audit of earlier limits stay
// (budget_account_events).
//
// A new account starts at zero only when that is true. If the database
// already holds paid provider requests that no native reservation covers
// (spending under the legacy campaign ledger), creation requires
// spec.Opening: the operator's explicit statement of what was spent, which
// becomes the opening balance. An Opening on an existing account must match
// the one recorded at creation; it is never applied twice.
func EnsureBudgetAccount(ctx context.Context, pool *pgxpool.Pool, id string, spec budget.AccountSpec) (bool, error) {
	return ensureBudgetAccount(ctx, pool, id, spec, false)
}

// EnsureImportedBudgetAccount is create-only, including under concurrent
// provisioning. Existing limits, balances and reservations are never changed.
func EnsureImportedBudgetAccount(ctx context.Context, pool *pgxpool.Pool, id string, spec budget.AccountSpec) (bool, error) {
	return ensureBudgetAccount(ctx, pool, id, spec, true)
}

func ensureBudgetAccount(ctx context.Context, pool *pgxpool.Pool, id string, spec budget.AccountSpec, createOnly bool) (created bool, err error) {
	if !budget.ValidAccountID(id) {
		return false, fmt.Errorf("%w: budget account id %q is invalid", jobs.ErrInvalidArgument, id)
	}
	spec = spec.WithDefaults()
	if err := spec.Validate(); err != nil {
		return false, fmt.Errorf("%w: budget account %q: %w", jobs.ErrInvalidArgument, id, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	// Serialize provisioning of accounts (and the legacy check below).
	if _, err := tx.Exec(ctx, "LOCK TABLE budget_accounts IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return false, fmt.Errorf("postgres: lock budget accounts: %w", err)
	}
	limits := map[string]any{"cap_usd": spec.CapUSD, "max_attempts": spec.MaxAttempts,
		"max_logical_attempts": spec.MaxLogicalAttempts, "max_concurrent_paid": spec.MaxConcurrentPaid}
	var importRef *string
	var changed bool
	err = tx.QueryRow(ctx, `
		SELECT import_ref, cap_usd <> $2::numeric OR max_attempts <> $3 OR max_logical_attempts <> $4 OR max_concurrent_paid <> $5
		FROM budget_accounts WHERE id = $1 FOR UPDATE`,
		id, spec.CapUSD, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid).Scan(&importRef, &changed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		var legacy int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM provider_requests p
			WHERE NOT p.free_model AND p.state <> 'not_sent'
			  AND NOT EXISTS (SELECT 1 FROM budget_reservations r WHERE r.id = p.budget_reservation_ref)`).Scan(&legacy); err != nil {
			return false, fmt.Errorf("postgres: check earlier provider requests: %w", err)
		}
		o := spec.Opening
		if legacy > 0 && o == nil {
			return false, fmt.Errorf("%w: budget account %q is new, but this database records %d paid provider requests made "+
				"under another budget ledger; state what was already spent with budget.accounts.%s.opening "+
				"(ref, spent_usd, attempts) so the new account does not start with a fresh allowance", ErrLegacySpending, id, legacy, id)
		}
		spent, attempts, ref := "0", 0, any(nil)
		if o != nil {
			spent, attempts, ref = o.SpentUSD, o.Attempts, o.Ref
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO budget_accounts (id, cap_usd, smoke_cap_usd, max_attempts, max_logical_attempts, max_concurrent_paid,
			                             settled_usd, attempts, import_ref)
			VALUES ($1, $2::numeric, $2::numeric, $3, $4, $5, $6::numeric, $7, $8)`,
			id, spec.CapUSD, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid, spent, attempts, ref); err != nil {
			return false, fmt.Errorf("postgres: insert budget account: %w", err)
		}
		if err := budgetEvent(ctx, tx, id, "created", limits); err != nil {
			return false, err
		}
		if o != nil {
			if err := budgetEvent(ctx, tx, id, "imported", map[string]any{"ref": o.Ref, "spent_usd": o.SpentUSD,
				"attempts": o.Attempts, "uncovered_provider_requests": legacy}); err != nil {
				return false, err
			}
		}
		created = true
	case err != nil:
		return false, fmt.Errorf("postgres: read budget account: %w", err)
	default:
		if createOnly { return false, nil }
		if o := spec.Opening; o != nil && (importRef == nil || *importRef != o.Ref) {
			return false, fmt.Errorf("%w: budget account %q already exists; an opening balance is applied only when an "+
				"account is created (recorded import: %s)", jobs.ErrConflict, id, describeRef(importRef))
		}
		if changed {
			// smoke_cap_usd follows the cap: the native deployment has one
			// spending limit per account.
			if _, err := tx.Exec(ctx, `
				UPDATE budget_accounts SET cap_usd = $2::numeric, smoke_cap_usd = $2::numeric, max_attempts = $3,
				    max_logical_attempts = $4, max_concurrent_paid = $5, updated_at = now()
				WHERE id = $1`, id, spec.CapUSD, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid); err != nil {
				return false, fmt.Errorf("postgres: update budget account: %w", err)
			}
			if err := budgetEvent(ctx, tx, id, "limits_changed", limits); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return created, nil
}

func describeRef(r *string) string {
	if r == nil {
		return "none"
	}
	return *r
}

func budgetEvent(ctx context.Context, tx pgx.Tx, account, kind string, detail map[string]any) error {
	b, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO budget_account_events (account_id, kind, detail) VALUES ($1, $2, $3)",
		account, kind, b); err != nil {
		return fmt.Errorf("postgres: record budget account event: %w", err)
	}
	return nil
}

// BudgetAccountMatches reports whether the account exists with exactly the
// limits of spec (decimal comparison in SQL).
func BudgetAccountMatches(ctx context.Context, pool *pgxpool.Pool, id string, spec budget.AccountSpec) (bool, error) {
	spec = spec.WithDefaults()
	var same bool
	err := pool.QueryRow(ctx, `
		SELECT cap_usd = $2::numeric AND max_attempts = $3 AND max_logical_attempts = $4 AND max_concurrent_paid = $5
		FROM budget_accounts WHERE id = $1`, id, spec.CapUSD, spec.MaxAttempts, spec.MaxLogicalAttempts, spec.MaxConcurrentPaid).Scan(&same)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, fmt.Errorf("%w: budget account %q", jobs.ErrNotFound, id)
	}
	return same, err
}

var _ budget.Ledger = (*BudgetLedger)(nil)
