package budget

import (
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Regression (live c1-smoke, request ebef9e32): a failed call records the
// elapsed time carried by the provider error, so provider_requests shows
// how long a timed-out rerank took instead of duration_ms 0.
func TestDecideKeepsDurationOfFailedCall(t *testing.T) {
	pe := provider.NewError(jobs.ClassTransient, "timeout", "provider request exceeded its deadline", provider.OutcomeUnknown, nil)
	pe.Info.Duration = 15 * time.Second
	res := decide(provider.CallInfo{}, pe, true)
	if res.Duration != 15*time.Second || res.ErrorCode != "timeout" || res.Settlement != string(SettleUnknown) {
		t.Fatalf("got %+v", res)
	}
	if res := decide(provider.CallInfo{}, errors.New("plain"), true); res.Duration != 0 {
		t.Fatalf("plain error duration %v", res.Duration)
	}
}
