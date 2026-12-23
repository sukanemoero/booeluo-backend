package budget

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// memLedger is an in-memory Ledger: it validates requests like the real
// ledgers, refuses when refuse is set and remembers what it was asked.
type memLedger struct {
	mu       sync.Mutex
	n        int
	refuse   error
	open     map[string]bool
	reserves []ReserveRequest
	settles  []SettleRequest
}

func (l *memLedger) Reserve(_ context.Context, r ReserveRequest) (Reservation, error) {
	if err := CheckReserve(r); err != nil {
		return Reservation{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.refuse != nil {
		return Reservation{}, l.refuse
	}
	l.n++
	id := fmt.Sprintf("res-%016x", l.n)
	if l.open == nil {
		l.open = map[string]bool{}
	}
	l.open[id] = true
	l.reserves = append(l.reserves, r)
	reserved := r.EstUSD
	if r.Free {
		reserved = "0"
	}
	return Reservation{ID: id, Attempt: l.n, ReservedUSD: reserved}, nil
}

func (l *memLedger) Settle(_ context.Context, s SettleRequest) error {
	if err := CheckSettle(s); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.open[s.ReservationID] {
		return errors.New("unknown reservation")
	}
	if s.Status != SettleUnknown {
		delete(l.open, s.ReservationID)
	}
	l.settles = append(l.settles, s)
	return nil
}

func (l *memLedger) Status(context.Context) (Status, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Status{OK: true, Attempts: l.n}, nil
}

func (l *memLedger) lastSettle(t *testing.T) SettleRequest {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.settles) == 0 {
		t.Fatal("nothing settled")
	}
	return l.settles[len(l.settles)-1]
}

func TestDecideBilling(t *testing.T) {
	cost := provider.CallInfo{HTTPStatus: 200, RequestID: "gen-1", Usage: provider.Usage{Cost: "0.000123"}}
	noCost := provider.CallInfo{HTTPStatus: 200, RequestID: "gen-2", Usage: provider.Usage{PromptTokens: 10}}
	failed := func(o provider.Outcome) error {
		return provider.NewError(jobs.ClassTransient, "x", "x", o, nil)
	}
	for name, tc := range map[string]struct {
		info                          provider.CallInfo
		err                           error
		free                          bool
		state, costStatus, settlement string
		cost                          string
	}{
		"paid, cost reported":            {cost, nil, false, StateSucceeded, CostReported, "ok", "0.000123"},
		"free, cost reported":            {cost, nil, true, StateSucceeded, CostReported, "ok", "0.000123"},
		"paid, no cost":                  {noCost, nil, false, StateSucceeded, CostUnknown, "unknown", ""},
		"free, no cost":                  {noCost, nil, true, StateSucceeded, CostNone, "ok", ""},
		"completed error, cost reported": {cost, failed(provider.OutcomeCompleted), false, StateFailed, CostReported, "failed", "0.000123"},
		"completed error, paid, no cost": {noCost, failed(provider.OutcomeCompleted), false, StateFailed, CostUnknown, "unknown", ""},
		"completed error, free, no cost": {noCost, failed(provider.OutcomeCompleted), true, StateFailed, CostNone, "failed", ""},
		"rejected":                       {noCost, failed(provider.OutcomeRejected), false, StateFailed, CostNone, "failed", ""},
		"not sent":                       {provider.CallInfo{}, failed(provider.OutcomeNotSent), false, StateNotSent, CostNone, "failed", ""},
		"unknown outcome":                {provider.CallInfo{}, failed(provider.OutcomeUnknown), false, StateUnknown, CostUnknown, "unknown", ""},
		"unknown outcome, free":          {provider.CallInfo{}, failed(provider.OutcomeUnknown), true, StateUnknown, CostUnknown, "unknown", ""},
		"unclassified error":             {provider.CallInfo{}, errors.New("plain"), false, StateUnknown, CostUnknown, "unknown", ""},
	} {
		res := decide(tc.info, tc.err, tc.free)
		if res.State != tc.state || res.CostStatus != tc.costStatus || res.Settlement != tc.settlement || res.CostUSD != tc.cost {
			t.Errorf("%s: state %s cost %s/%q settlement %s; want %s %s/%q %s", name, res.State, res.CostStatus, res.CostUSD,
				res.Settlement, tc.state, tc.costStatus, tc.cost, tc.settlement)
		}
		want := "0"
		if tc.cost != "" {
			want = tc.cost
		}
		if got := settleAmount(res); got != want {
			t.Errorf("%s: settle amount %q, want %q", name, got, want)
		}
	}
}

func TestExecuteBillingModes(t *testing.T) {
	noCost := provider.CallInfo{HTTPStatus: 200, RequestID: "gen-nocost", Usage: provider.Usage{PromptTokens: 10}}
	withCost := provider.CallInfo{HTTPStatus: 200, RequestID: "gen-cost", Usage: provider.Usage{Cost: "0.0002"}}
	completedErr := provider.NewError(jobs.ClassInvalidInput, "invalid_response", "bad answer", provider.OutcomeCompleted, nil)
	unknownErr := provider.NewError(jobs.ClassTransient, "timeout", "deadline", provider.OutcomeUnknown, nil)
	rejectedErr := provider.NewError(jobs.ClassTransient, "rate_limited", "429", provider.OutcomeRejected, nil)
	for name, tc := range map[string]struct {
		billing    Billing
		model      string
		info       provider.CallInfo
		err        error
		free       bool
		status     SettleStatus
		actual     string
		costStatus string
		state      string
	}{
		// reported ("" is reported): a paid call without a cost stays unknown.
		"reported, cost":            {BillingReported, "paid/model", withCost, nil, false, SettleOK, "0.0002", CostReported, StateSucceeded},
		"reported, no cost":         {BillingReported, "paid/model", noCost, nil, false, SettleUnknown, "0", CostUnknown, StateSucceeded},
		"default, no cost":          {"", "paid/model", noCost, nil, false, SettleUnknown, "0", CostUnknown, StateSucceeded},
		"reported, free model":      {BillingReported, "some/model:free", noCost, nil, true, SettleOK, "0", CostNone, StateSucceeded},
		"reported, unknown outcome": {BillingReported, "paid/model", provider.CallInfo{}, unknownErr, false, SettleUnknown, "0", CostUnknown, StateUnknown},
		// estimated: a completed call without a cost is charged the reservation.
		"estimated, no cost":         {BillingEstimated, "paid/model", noCost, nil, false, SettleOK, "0.0005", CostEstimated, StateSucceeded},
		"estimated, completed error": {BillingEstimated, "paid/model", noCost, completedErr, false, SettleFailed, "0.0005", CostEstimated, StateFailed},
		// A reported cost wins over the estimate.
		"estimated, cost reported": {BillingEstimated, "paid/model", withCost, nil, false, SettleOK, "0.0002", CostReported, StateSucceeded},
		// An unknown outcome is never guessed: the reservation is kept.
		"estimated, unknown outcome": {BillingEstimated, "paid/model", provider.CallInfo{}, unknownErr, false, SettleUnknown, "0", CostUnknown, StateUnknown},
		// A rejected call cost nothing.
		"estimated, rejected":   {BillingEstimated, "paid/model", provider.CallInfo{}, rejectedErr, false, SettleFailed, "0", CostNone, StateFailed},
		"estimated, free model": {BillingEstimated, "some/model:free", noCost, nil, true, SettleOK, "0", CostNone, StateSucceeded},
		// free: nothing is reserved and nothing is charged, whatever the model.
		"free, no cost":         {BillingFree, "paid/model", noCost, nil, true, SettleOK, "0", CostNone, StateSucceeded},
		"free, completed error": {BillingFree, "paid/model", noCost, completedErr, true, SettleFailed, "0", CostNone, StateFailed},
		"free, unknown outcome": {BillingFree, "paid/model", provider.CallInfo{}, unknownErr, true, SettleUnknown, "0", CostUnknown, StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			led := &memLedger{}
			g, err := NewGate(led, PhaseCampaign, nil)
			if err != nil {
				t.Fatal(err)
			}
			rec := &memRecorder{}
			sp := spec(tc.model, "logical-1")
			sp.Billing = tc.billing
			st, err := g.Execute(context.Background(), rec, sp, fakeCall(tc.info, tc.err))
			if !errors.Is(err, tc.err) || (tc.err == nil && err != nil) {
				t.Fatalf("execute error %v, want %v", err, tc.err)
			}
			if len(led.reserves) != 1 || led.reserves[0].Free != tc.free || led.reserves[0].Phase != PhaseCampaign ||
				led.reserves[0].EstUSD != "0.0005" {
				t.Fatalf("reservation %+v", led.reserves)
			}
			if st.Status != tc.status || st.ActualUSD != tc.actual || st.SettleErr != nil {
				t.Errorf("settlement %+v, want %s %s", st, tc.status, tc.actual)
			}
			s := led.lastSettle(t)
			if s.Status != tc.status || s.ActualUSD != tc.actual || s.ReservationID != st.ReservationID {
				t.Errorf("ledger settle %+v", s)
			}
			if kept := len(led.open) == 1; kept != (tc.status == SettleUnknown) {
				t.Errorf("reservation kept = %v with status %s", kept, tc.status)
			}
			if len(rec.begun) != 1 || rec.begun[0].Free != tc.free {
				t.Fatalf("record %+v", rec.begun)
			}
			res := rec.results[st.RecordID]
			if res.CostStatus != tc.costStatus || res.State != tc.state || res.Settlement != string(tc.status) {
				t.Errorf("result %+v, want %s %s %s", res, tc.state, tc.costStatus, tc.status)
			}
			if tc.costStatus == CostEstimated && res.CostUSD != "0.0005" {
				t.Errorf("estimated cost %q", res.CostUSD)
			}
			// The paid slot is released: the next call is admitted.
			if _, err := g.Admit(context.Background(), ReserveRequest{Capability: "embedding", Model: "paid/model", LogicalID: "l2", EstUSD: "0.0005"}); err != nil {
				t.Errorf("paid slot not released: %v", err)
			}
		})
	}
}

func TestExecuteRefusedByLedgerRunsNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse error
		class  jobs.FailureClass
		code   string
	}{
		"limit":       {&RefusedError{Reason: "spending cap reached"}, jobs.ClassBlockedAuthPaymentConfig, "budget_refused"},
		"concurrency": {&RefusedError{Reason: "paid concurrency", Concurrency: true}, jobs.ClassResourcePressure, "budget_concurrency"},
		"broken":      {ErrLedger, jobs.ClassBlockedAuthPaymentConfig, "budget_unavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			led := &memLedger{refuse: tc.refuse}
			g, _ := NewGate(led, PhaseCampaign, nil)
			rec := &memRecorder{}
			called := false
			sp := spec("paid/model", "logical-1")
			sp.Billing = BillingEstimated
			_, err := g.Execute(context.Background(), rec, sp, func(context.Context) (provider.CallInfo, json.RawMessage, error) {
				called = true
				return provider.CallInfo{}, nil, nil
			})
			pe, ok := provider.AsError(err)
			if !ok || pe.Class != tc.class || pe.Code != tc.code || pe.Outcome != provider.OutcomeNotSent || !errors.Is(err, tc.refuse) {
				t.Fatalf("admission error %v", err)
			}
			if called || len(rec.begun) != 0 || len(led.settles) != 0 {
				t.Fatal("a refused attempt was dispatched, recorded or settled")
			}
			// The paid slot is free again after a refusal.
			led.refuse = nil
			if _, err := g.Admit(context.Background(), ReserveRequest{Capability: "embedding", Model: "paid/model", LogicalID: "l2", EstUSD: "0.0005"}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWithPaidSlots(t *testing.T) {
	paid := func(i int) ReserveRequest {
		return ReserveRequest{Capability: "embedding", Model: "paid/model", LogicalID: fmt.Sprintf("l%d", i), EstUSD: "0.0005"}
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	ctx := context.Background()
	for _, tc := range []struct{ set, want int }{{0, 1}, {-3, 1}, {1, 1}, {3, 3}} {
		led := &memLedger{}
		g, err := NewGate(led, PhaseCampaign, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g.WithPaidSlots(tc.set) != g {
			t.Fatal("WithPaidSlots must return the gate")
		}
		// Cancellation is checked before admission, even with an empty gate.
		if _, err := g.Admit(canceled, paid(98)); !errors.Is(err, context.Canceled) || len(led.reserves) != 0 {
			t.Fatalf("slots %d: canceled paid attempt reserved capacity: %v", tc.set, err)
		}
		// Use a live context for the nonblocking capacity test. A canceled
		// context alone no longer proves that every slot is occupied.
		assertFull := func(i int) {
			t.Helper()
			before := len(led.reserves)
			var refused *RefusedError
			if _, err := g.admit(ctx, paid(i), true); !errors.As(err, &refused) || !refused.Concurrency {
				t.Fatalf("slots %d: expected capacity refusal, got %v", tc.set, err)
			}
			if len(led.reserves) != before {
				t.Fatalf("slots %d: full gate created a reservation", tc.set)
			}
		}
		var tickets []*Ticket
		for i := 0; i < tc.want; i++ {
			tk, err := g.Admit(ctx, paid(i))
			if err != nil {
				t.Fatalf("slots %d: paid attempt %d not admitted: %v", tc.set, i, err)
			}
			tickets = append(tickets, tk)
		}
		// Every slot is taken: a nonblocking admission must be refused.
		assertFull(97)
		// A canceled blocking admission must also reserve nothing.
		if _, err := g.Admit(canceled, paid(99)); !errors.Is(err, context.Canceled) {
			t.Fatalf("slots %d: attempt beyond the slots: %v", tc.set, err)
		}
		if len(led.reserves) != tc.want {
			t.Fatalf("slots %d: %d reservations", tc.set, len(led.reserves))
		}
		// Free attempts hold no slot: by model suffix or by request.
		for _, r := range []ReserveRequest{
			{Capability: "rerank", Model: "some/model:free", LogicalID: "f1", EstUSD: "0"},
			{Capability: "vision", Model: "paid/model", LogicalID: "f2", EstUSD: "0.0005", Free: true},
		} {
			before := len(led.reserves)
			if _, err := g.Admit(canceled, r); !errors.Is(err, context.Canceled) || len(led.reserves) != before {
				t.Fatalf("slots %d: canceled free attempt reserved capacity: %v", tc.set, err)
			}
			// A valid free request must not wait for a paid slot. Bound the
			// context so a regression cannot hang the test.
			freeCtx, freeCancel := context.WithTimeout(ctx, time.Second)
			tk, err := g.Admit(freeCtx, r)
			freeCancel()
			if err != nil || !tk.Free {
				t.Fatalf("slots %d: free attempt: %v", tc.set, err)
			}
			if err := tk.Settle(ctx, SettleRequest{ActualUSD: "0", Status: SettleOK}); err != nil {
				t.Fatal(err)
			}
		}
		// Settling one paid ticket frees exactly one slot.
		if err := tickets[0].Settle(ctx, SettleRequest{ActualUSD: "0.0001", Status: SettleOK}); err != nil {
			t.Fatal(err)
		}
		if err := tickets[0].Settle(ctx, SettleRequest{ActualUSD: "0.0001", Status: SettleOK}); err == nil {
			t.Fatal("a ticket settled twice")
		}
		tk, err := g.Admit(ctx, paid(100))
		if err != nil {
			t.Fatalf("slots %d: slot not released: %v", tc.set, err)
		}
		assertFull(101)
		_ = tk.Settle(ctx, SettleRequest{ActualUSD: "0", Status: SettleFailed})
	}
}

func TestCheckReserveAndSettle(t *testing.T) {
	ok := ReserveRequest{Capability: "embedding", Model: "google/gemini-embedding-2", LogicalID: "embedding-0011", EstUSD: "0.0005",
		Phase: PhaseCampaign, Upstream: "google-ai-studio", Purpose: "search text query", PriceSnapshot: "openrouter-2026-12-07", Free: true}
	if err := CheckReserve(ok); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*ReserveRequest){
		"no capability":    func(r *ReserveRequest) { r.Capability = "" },
		"model with space": func(r *ReserveRequest) { r.Model = "a b" },
		"no logical id":    func(r *ReserveRequest) { r.LogicalID = "" },
		"negative money":   func(r *ReserveRequest) { r.EstUSD = "-1" },
		"exponent money":   func(r *ReserveRequest) { r.EstUSD = "1e-3" },
		"unknown phase":    func(r *ReserveRequest) { r.Phase = "production" },
		"image in purpose": func(r *ReserveRequest) { r.Purpose = "data:image/png;base64,AAAA" },
		"newline in bound": func(r *ReserveRequest) { r.Bounds = "a=1\nb=2" },
	} {
		r := ok
		edit(&r)
		if err := CheckReserve(r); err == nil {
			t.Errorf("reserve %s accepted", name)
		}
	}
	good := SettleRequest{ReservationID: "res-0123456789abcdef", ActualUSD: "0", Status: SettleOK, ProviderRequestID: "gen-1"}
	if err := CheckSettle(good); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*SettleRequest){
		"bad id":     func(s *SettleRequest) { s.ReservationID = "res-1" },
		"bad amount": func(s *SettleRequest) { s.ActualUSD = "free" },
		"bad status": func(s *SettleRequest) { s.Status = "done" },
	} {
		s := good
		edit(&s)
		if err := CheckSettle(s); err == nil {
			t.Errorf("settle %s accepted", name)
		}
	}
}
