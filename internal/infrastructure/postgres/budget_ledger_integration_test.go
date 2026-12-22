package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

func budgetAccount(t *testing.T, pool *pgxpool.Pool, id string, spec budget.AccountSpec) *BudgetLedger {
	t.Helper()
	if _, err := EnsureBudgetAccount(testCtx(t), pool, id, spec); err != nil {
		t.Fatalf("ensure account: %v", err)
	}
	l, err := NewBudgetLedger(pool, id)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func reserveReq(logical, est string) budget.ReserveRequest {
	return budget.ReserveRequest{Capability: "vision", Model: "vendor/model", LogicalID: logical, EstUSD: est, Phase: budget.PhaseCampaign}
}

func mustStatus(t *testing.T, l *BudgetLedger) budget.Status {
	t.Helper()
	st, err := l.Status(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func refused(t *testing.T, err error, concurrency bool) {
	t.Helper()
	var re *budget.RefusedError
	if !errors.As(err, &re) {
		t.Fatalf("want a refusal, got %v", err)
	}
	if re.Concurrency != concurrency {
		t.Fatalf("refusal concurrency = %v, want %v (%s)", re.Concurrency, concurrency, re.Reason)
	}
}

func TestIntegrationBudgetReserveSettle(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	l := budgetAccount(t, pool, "main", budget.AccountSpec{CapUSD: "1.00", MaxConcurrentPaid: 4})

	r1, err := l.Reserve(ctx, reserveReq("a", "0.40"))
	if err != nil || r1.Attempt != 1 || r1.ReservedUSD != "0.400000000" {
		t.Fatalf("reserve: %+v %v", r1, err)
	}
	if _, err := l.Reserve(ctx, reserveReq("b", "0.40")); err != nil {
		t.Fatal(err)
	}
	// 0.80 committed: 0.30 more would exceed the cap; nothing changes.
	_, err = l.Reserve(ctx, reserveReq("c", "0.30"))
	refused(t, err, false)
	if st := mustStatus(t, l); st.CommittedUSD != "0.800000000" || st.Attempts != 2 || st.RemainingTotalUSD != "0.200000000" {
		t.Fatalf("status after refusal: %+v", st)
	}
	// Settling below the reservation frees the difference.
	s := budget.SettleRequest{ReservationID: r1.ID, ActualUSD: "0.05", Status: budget.SettleOK, ProviderRequestID: "gen-1",
		UsageJSON: `{"prompt_tokens":10}`}
	if err := l.Settle(ctx, s); err != nil {
		t.Fatal(err)
	}
	// Idempotent: the same settlement again changes nothing.
	if err := l.Settle(ctx, s); err != nil {
		t.Fatalf("repeated settlement: %v", err)
	}
	// A different settlement of a settled reservation is refused.
	s.ActualUSD = "0.06"
	if err := l.Settle(ctx, s); !errors.Is(err, budget.ErrLedger) {
		t.Fatalf("conflicting settlement: %v", err)
	}
	st := mustStatus(t, l)
	if st.SettledUSD != "0.050000000" || st.InFlightReservedUSD != "0.400000000" || st.CommittedUSD != "0.450000000" {
		t.Fatalf("status after settle: %+v", st)
	}
	if _, err := l.Reserve(ctx, reserveReq("c", "0.30")); err != nil {
		t.Fatalf("reserve after settle: %v", err)
	}
	// Unknown reservation id and a foreign account are ledger errors.
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: "res-0000000000000000", ActualUSD: "0", Status: budget.SettleFailed}); !errors.Is(err, budget.ErrLedger) {
		t.Fatalf("unknown reservation: %v", err)
	}
	other, _ := NewBudgetLedger(pool, "missing")
	if _, err := other.Reserve(ctx, reserveReq("x", "0.01")); !errors.Is(err, budget.ErrLedger) {
		t.Fatalf("missing account: %v", err)
	}
	if _, err := other.Status(ctx); !errors.Is(err, budget.ErrLedger) {
		t.Fatalf("missing account status: %v", err)
	}
}

func TestIntegrationBudgetUnknownHoldsUntilResolved(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	l := budgetAccount(t, pool, "main", budget.AccountSpec{CapUSD: "1.00"})
	r, err := l.Reserve(ctx, reserveReq("a", "0.70"))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: r.ID, ActualUSD: "0", Status: budget.SettleUnknown, Note: "timeout"}); err != nil {
		t.Fatal(err)
	}
	st := mustStatus(t, l)
	if st.UnresolvedUSD != "0.700000000" || st.CommittedUSD != "0.700000000" || len(st.UnknownReservations) != 1 || len(st.OpenPaidReservations) != 0 {
		t.Fatalf("unknown must keep its reservation: %+v", st)
	}
	// The held amount still blocks admission ...
	_, err = l.Reserve(ctx, reserveReq("b", "0.40"))
	refused(t, err, false)
	// ... also for a new process (a new ledger value on another pool reads the same rows).
	l2, _ := NewBudgetLedger(pool, "main")
	_, err = l2.Reserve(ctx, reserveReq("b", "0.40"))
	refused(t, err, false)
	un, err := l.Unresolved(ctx)
	if err != nil || len(un) != 1 || un[0].ID != r.ID || un[0].Status != "settled_unknown" {
		t.Fatalf("unresolved: %+v %v", un, err)
	}
	if err := l.Resolve(ctx, r.ID, "0.10", ""); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("resolve without note: %v", err)
	}
	if err := l.Resolve(ctx, r.ID, "0.10", "provider dashboard shows 0.10"); err != nil {
		t.Fatal(err)
	}
	if err := l.Resolve(ctx, r.ID, "0.10", "again"); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("second resolve: %v", err)
	}
	st = mustStatus(t, l)
	if st.UnresolvedUSD != "0.000000000" || st.SettledUSD != "0.100000000" || len(st.UnknownReservations) != 0 {
		t.Fatalf("after resolve: %+v", st)
	}
	if _, err := l.Reserve(ctx, reserveReq("b", "0.40")); err != nil {
		t.Fatal(err)
	}
	// An open reservation of a dead process is resolved by settling it.
	un, _ = l.Unresolved(ctx)
	if len(un) != 1 || un[0].Status != "open" {
		t.Fatalf("open reservation not listed: %+v", un)
	}
	if err := l.Resolve(ctx, un[0].ID, "0", "process crashed before sending"); err != nil {
		t.Fatal(err)
	}
	if st := mustStatus(t, l); st.CommittedUSD != "0.100000000" || len(st.OpenPaidReservations) != 0 {
		t.Fatalf("after resolving the open reservation: %+v", st)
	}
	// History is append-only.
	if _, err := pool.Exec(ctx, "DELETE FROM budget_reservations"); err == nil {
		t.Fatal("reservations must not be deletable")
	}
	if _, err := pool.Exec(ctx, "UPDATE budget_reconciliations SET resolved_usd = 0"); err == nil {
		t.Fatal("reconciliations must be append-only")
	}
}

func TestIntegrationBudgetLimits(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	l := budgetAccount(t, pool, "main", budget.AccountSpec{CapUSD: "10", MaxAttempts: 4, MaxLogicalAttempts: 2, MaxConcurrentPaid: 1})

	r1, err := l.Reserve(ctx, reserveReq("a", "0.10"))
	if err != nil {
		t.Fatal(err)
	}
	// Paid concurrency 1 across processes: a second paid reservation waits.
	_, err = l.Reserve(ctx, reserveReq("b", "0.10"))
	refused(t, err, true)
	// A free attempt holds no money and no paid slot, but is recorded.
	free := reserveReq("f", "0.10")
	free.Free = true
	rf, err := l.Reserve(ctx, free)
	if err != nil || rf.ReservedUSD != "0.000000000" {
		t.Fatalf("free reservation: %+v %v", rf, err)
	}
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: rf.ID, ActualUSD: "0", Status: budget.SettleOK}); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: r1.ID, ActualUSD: "0", Status: budget.SettleFailed, Note: "rejected"}); err != nil {
		t.Fatal(err)
	}
	// Logical attempt limit 2: the failed attempt counts.
	r2, err := l.Reserve(ctx, reserveReq("a", "0.10"))
	if err != nil || r2.Attempt != 2 {
		t.Fatalf("second logical attempt: %+v %v", r2, err)
	}
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: r2.ID, ActualUSD: "0.02", Status: budget.SettleOK}); err != nil {
		t.Fatal(err)
	}
	_, err = l.Reserve(ctx, reserveReq("a", "0.10"))
	refused(t, err, false)
	// Account attempt limit 4: three used (two paid, one free).
	r4, err := l.Reserve(ctx, reserveReq("d", "0.10"))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Settle(ctx, budget.SettleRequest{ReservationID: r4.ID, ActualUSD: "0.02", Status: budget.SettleOK}); err != nil {
		t.Fatal(err)
	}
	_, err = l.Reserve(ctx, reserveReq("e", "0.10"))
	refused(t, err, false)

	// Raising the attempt limit and lowering the cap below what is already
	// spent: history stays, future admission is refused.
	if created, err := EnsureBudgetAccount(ctx, pool, "main", budget.AccountSpec{CapUSD: "0.03", MaxAttempts: 100, MaxLogicalAttempts: 2}); err != nil || created {
		t.Fatalf("update limits: %v %v", created, err)
	}
	st := mustStatus(t, l)
	if st.SettledUSD != "0.040000000" || st.Attempts != 4 || st.CapUSD != "0.030000000" || st.RemainingTotalUSD != "0.000000000" {
		t.Fatalf("lowered cap must keep history: %+v", st)
	}
	_, err = l.Reserve(ctx, reserveReq("g", "0.001"))
	refused(t, err, false)
	var events int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM budget_account_events WHERE account_id = 'main'").Scan(&events); err != nil || events != 2 {
		t.Fatalf("account events = %d, %v (want created + limits_changed)", events, err)
	}
	ok, err := BudgetAccountMatches(ctx, pool, "main", budget.AccountSpec{CapUSD: "0.0300", MaxAttempts: 100, MaxLogicalAttempts: 2})
	if err != nil || !ok {
		t.Fatalf("limits must match numerically: %v %v", ok, err)
	}
	if ok, _ := BudgetAccountMatches(ctx, pool, "main", budget.AccountSpec{CapUSD: "5"}); ok {
		t.Fatal("different limits must not match")
	}
}

// Many processes (pools) racing for one account never admit more than the
// cap, whatever the interleaving.
func TestIntegrationBudgetConcurrentCap(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	budgetAccount(t, pool, "main", budget.AccountSpec{CapUSD: "1.00", MaxConcurrentPaid: 64, MaxAttempts: 1000})
	const workers, each = 8, 10
	var admitted, refusedN atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			l, _ := NewBudgetLedger(pool, "main")
			for i := 0; i < each; i++ {
				_, err := l.Reserve(ctx, reserveReq(fmt.Sprintf("w%d-%d", w, i), "0.07"))
				var re *budget.RefusedError
				switch {
				case err == nil:
					admitted.Add(1)
				case errors.As(err, &re):
					refusedN.Add(1)
				default:
					t.Errorf("reserve: %v", err)
				}
			}
		}(w)
	}
	wg.Wait()
	// floor(1.00 / 0.07) = 14.
	if admitted.Load() != 14 || refusedN.Load() != workers*each-14 {
		t.Fatalf("admitted %d, refused %d; want 14 admitted", admitted.Load(), refusedN.Load())
	}
	l, _ := NewBudgetLedger(pool, "main")
	if st := mustStatus(t, l); st.CommittedUSD != "0.980000000" || st.Attempts != 14 {
		t.Fatalf("status: %+v", st)
	}
}

func TestIntegrationBudgetLegacySpendingNeedsOpening(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	// A paid provider request recorded under the legacy campaign ledger.
	rec := NewProviderRequestStore(pool)
	if _, err := rec.Begin(ctx, budget.RequestRecord{Capability: jobs.CapabilityVision, RequestClass: "vision.image_json",
		Connection: "openrouter", Dialect: "openrouter", Model: "vendor/model", LogicalID: "legacy-1", LedgerAttempt: 1,
		ReservationRef: "res-00000000000000aa", EstimatedUSD: "0.01", ReservedUSD: "0.01"}); err != nil {
		t.Fatal(err)
	}
	_, err := EnsureBudgetAccount(ctx, pool, "main", budget.AccountSpec{CapUSD: "5"})
	if !errors.Is(err, ErrLegacySpending) {
		t.Fatalf("a fresh allowance over legacy spending must be refused: %v", err)
	}
	spec := budget.AccountSpec{CapUSD: "5", Opening: &budget.Opening{Ref: "campaign-2026-12", SpentUSD: "1.25", Attempts: 40}}
	created, err := EnsureBudgetAccount(ctx, pool, "main", spec)
	if err != nil || !created {
		t.Fatalf("create with opening: %v %v", created, err)
	}
	l, _ := NewBudgetLedger(pool, "main")
	if st := mustStatus(t, l); st.SettledUSD != "1.250000000" || st.Attempts != 40 || st.RemainingTotalUSD != "3.750000000" {
		t.Fatalf("opening balance: %+v", st)
	}
	// Provisioning again with the same opening is a no-op; another opening is refused.
	if created, err := EnsureBudgetAccount(ctx, pool, "main", spec); err != nil || created {
		t.Fatalf("re-provision: %v %v", created, err)
	}
	spec.Opening = &budget.Opening{Ref: "other", SpentUSD: "0"}
	if _, err := EnsureBudgetAccount(ctx, pool, "main", spec); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("second opening: %v", err)
	}
	if st := mustStatus(t, l); st.SettledUSD != "1.250000000" {
		t.Fatalf("usage must never be reset: %+v", st)
	}
}

// The gate on the native ledger: exhaustion and a broken ledger dispatch
// nothing; an unknown outcome keeps its reservation.
func TestIntegrationBudgetGateOnNativeLedger(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	l := budgetAccount(t, pool, "main", budget.AccountSpec{CapUSD: "0.05"})
	g, err := budget.NewGate(l, budget.PhaseCampaign, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := NewProviderRequestStore(pool)
	spec := func(logical, est string) budget.Spec {
		return budget.Spec{Record: budget.RequestRecord{Capability: jobs.CapabilityVision, RequestClass: "vision.image_json",
			Connection: "c", Dialect: "openai_compatible", Model: "vendor/model", LogicalID: logical, EstimatedUSD: est},
			Billing: budget.BillingEstimated}
	}
	calls := 0
	st, err := g.Execute(ctx, rec, spec("a", "0.04"), countingCall(&calls))
	if err != nil || st.Status != budget.SettleOK || st.ActualUSD != "0.040000000" {
		t.Fatalf("estimated billing settles the reservation: %+v %v", st, err)
	}
	row, err := rec.Get(ctx, st.RecordID)
	if err != nil || row.CostStatus != budget.CostEstimated || row.Settlement != "ok" {
		t.Fatalf("record: %+v %v", row, err)
	}
	// The cap is exhausted: zero dispatches.
	if _, err := g.Execute(ctx, rec, spec("b", "0.04"), countingCall(&calls)); err == nil {
		t.Fatal("exhausted budget must refuse")
	}
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1 (nothing dispatched after exhaustion)", calls)
	}
	// A ledger that cannot be reached dispatches nothing either.
	missing, _ := NewBudgetLedger(pool, "missing")
	g2, _ := budget.NewGate(missing, budget.PhaseCampaign, nil)
	if _, err := g2.Execute(ctx, rec, spec("c", "0.01"), countingCall(&calls)); err == nil || calls != 1 {
		t.Fatalf("unavailable ledger must dispatch nothing: err=%v calls=%d", err, calls)
	}
}

func countingCall(n *int) budget.Call {
	return func(context.Context) (provider.CallInfo, json.RawMessage, error) {
		*n++
		return provider.CallInfo{HTTPStatus: 200}, nil, nil
	}
}
