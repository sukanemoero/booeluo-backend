package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

func TestIntegrationCapacityDeferrals(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	ledger := budgetAccount(t, f.pool, "capacity", budget.AccountSpec{CapUSD: "5.00", MaxConcurrentPaid: 1})
	held, err := ledger.Reserve(ctx, reserveReq("occupying-slot", "0.01"))
	if err != nil {
		t.Fatal(err)
	}
	j, st := f.createJob(t, "capacity-defer", 2)
	l := f.claim(t, f.queue(t, st.ID), "worker", time.Minute)
	if l.RetryUsed != 1 {
		t.Fatalf("first claim: %+v", l)
	}
	if state, err := f.steps.DeferCapacity(ctx, l, "capacity"); err != nil || state != jobs.StateRetryWait {
		t.Fatalf("defer: %s %v", state, err)
	}
	got := f.step(t, st.ID)
	if got.Attempt != 1 || got.CapacityDeferrals != 1 || got.RetryUsed() != 0 || got.ErrorCode != "" || got.CapacityWaitSince == nil || got.LeaseOwner != "" {
		t.Fatalf("wait: %+v", got)
	}
	if _, err := f.steps.DeferCapacity(ctx, l, "capacity"); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("duplicate defer: %v", err)
	}
	due := func() {
		t.Helper()
		if _, err := f.pool.Exec(ctx, `UPDATE job_steps SET due_at=clock_timestamp()-interval '1 second' WHERE id=$1`, st.ID); err != nil {
			t.Fatal(err)
		}
	}
	due()
	sched := NewSchedulerStore(f.pool)
	if changes, err := sched.QueueDue(ctx, 50); err != nil || len(changes) != 0 {
		t.Fatalf("dispatched despite full account: %+v %v", changes, err)
	}
	if err := ledger.Settle(ctx, budget.SettleRequest{ReservationID: held.ID, ActualUSD: "0.01", Status: budget.SettleOK}); err != nil {
		t.Fatal(err)
	}
	// Three additional deferrals with max_attempts=2 cannot exhaust the
	// execution budget. Each re-claim has a new fencing token and identity.
	for i := 0; i < 3; i++ {
		due()
		d := f.queue(t, st.ID)
		next := f.claim(t, d, "worker", time.Minute)
		if next.Attempt != l.Attempt+1 || next.FencingToken <= l.FencingToken || next.RetryUsed != 1 {
			t.Fatalf("claim: %+v previous %+v", next, l)
		}
		l = next
		if _, err := f.steps.DeferCapacity(ctx, l, "capacity"); err != nil {
			t.Fatal(err)
		}
	}
	got = f.step(t, st.ID)
	if got.CapacityDeferrals != 4 || got.RetryUsed() != 0 || got.Attempt != 4 {
		t.Fatalf("credited: %+v", got)
	}
	if n := f.count(t, `SELECT count(*) FROM job_step_failures WHERE job_id=$1`, j.ID); n != 0 {
		t.Fatalf("capacity wait recorded %d failures", n)
	}
	if st := mustStatus(t, ledger); st.Attempts != 1 {
		t.Fatalf("budget attempts changed: %+v", st)
	}
	for i := 1; i <= 2; i++ {
		due()
		l = f.claim(t, f.queue(t, st.ID), "worker", time.Minute)
		if l.RetryUsed != i {
			t.Fatalf("charge: %+v", l)
		}
		want := jobs.StateRetryWait
		if i == 2 {
			want = jobs.StateFailed
		}
		if state, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryTransient, Class: jobs.ClassTransient, Code: "test_failure", Message: "test failure"}, 0); err != nil || state != want {
			t.Fatalf("failure %d: %s %v", i, state, err)
		}
	}
	got = f.step(t, st.ID)
	if got.RetryUsed() != 2 || got.Attempt != 6 || got.CapacityAccount != "" || got.CapacityWaitSince != nil {
		t.Fatalf("final: %+v", got)
	}
}

func TestIntegrationCapacityDispatchCredits(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	ledger := budgetAccount(t, f.pool, "capacity", budget.AccountSpec{CapUSD: "5.00", MaxConcurrentPaid: 1})
	held, err := ledger.Reserve(ctx, reserveReq("occupying-slot", "0.01"))
	if err != nil {
		t.Fatal(err)
	}
	var first string
	for _, key := range []string{"older", "newer"} {
		_, st := f.createJob(t, key, 2)
		l := f.claim(t, f.queue(t, st.ID), "worker", time.Minute)
		if _, err := f.steps.DeferCapacity(ctx, l, "capacity"); err != nil {
			t.Fatal(err)
		}
		if first == "" {
			first = st.ID
		}
	}
	// Give the first waiter an unambiguous age, independent of clock precision.
	if _, err := f.pool.Exec(ctx, `UPDATE job_steps SET due_at=clock_timestamp()-interval '1 second',
        capacity_wait_since=CASE WHEN id=$1 THEN clock_timestamp()-interval '1 minute' ELSE clock_timestamp() END
        WHERE capacity_wait_account='capacity'`, first); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Settle(ctx, budget.SettleRequest{ReservationID: held.ID, ActualUSD: "0.01", Status: budget.SettleOK}); err != nil {
		t.Fatal(err)
	}
	sched := NewSchedulerStore(f.pool)
	changes, err := sched.QueueDue(ctx, 50)
	if err != nil || len(changes) != 1 || changes[0].StepID != first {
		t.Fatalf("dispatch credits: %+v %v", changes, err)
	}
	if changes, err := sched.QueueDue(ctx, 50); err != nil || len(changes) != 0 {
		t.Fatalf("queued past advisory capacity: %+v %v", changes, err)
	}
}
