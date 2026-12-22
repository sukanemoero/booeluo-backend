package postgres

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
)

func TestPairState(t *testing.T) {
	for _, c := range []struct {
		judged            bool
		step, code        string
		wantState, reason string
	}{
		{false, "", "", comparison.StatePending, ""},
		{false, "pending", "", comparison.StatePending, ""},
		{false, "queued", "", comparison.StatePending, ""},
		{false, "running", "", comparison.StatePending, ""},
		{false, "retry_wait", "provider_unavailable", comparison.StatePending, ""},
		{false, "failed", "transfer_not_approved", comparison.StateRefused, "transfer_not_approved"},
		{false, "failed", "output_schema_invalid", comparison.StateFailed, "output_schema_invalid"},
		{false, "failed", "", comparison.StateFailed, "failed"},
		{false, "canceled", "", comparison.StateCanceled, "canceled"},
		{false, "superseded", "", comparison.StateCanceled, "superseded"},
		// A result wins over any step state.
		{true, "failed", "transfer_not_approved", comparison.StateJudged, ""},
		{true, "succeeded", "", comparison.StateJudged, ""},
	} {
		s, r := pairState(c.judged, c.step, c.code)
		if s != c.wantState || r != c.reason {
			t.Errorf("pairState(%v, %q, %q) = %q, %q; want %q, %q", c.judged, c.step, c.code, s, r, c.wantState, c.reason)
		}
	}
}
