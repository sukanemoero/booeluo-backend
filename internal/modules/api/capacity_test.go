package api

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"testing"
	"time"
)

func TestCapacityWaitProjection(t *testing.T) {
	now := time.Now()
	st := jobs.Step{State: jobs.StateRetryWait, Attempt: 7, MaxAttempts: 4, CapacityDeferrals: 6, CapacityAccount: "default", CapacityWaitSince: &now}
	view := runtimeStep(st)
	blocked := blockedReason(st, nil, nil)
	if view.RetryBudgetUsed != 1 || view.CapacityDeferrals != 6 || blocked == nil || blocked.Reason != "waiting_for_provider_capacity" || blocked.Since == nil {
		t.Fatalf("view=%+v blocked=%+v", view, blocked)
	}
	st.CapacityAccount = ""
	st.CapacityWaitSince = nil
	if b := blockedReason(st, nil, nil); b == nil || b.Reason != "retry_scheduled" {
		t.Fatalf("ordinary retry=%+v", b)
	}
}
