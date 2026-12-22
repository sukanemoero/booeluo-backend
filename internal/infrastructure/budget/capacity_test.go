package budget

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

type capacityTestLedger struct{ *memLedger }

func (*capacityTestLedger) CapacityAccount() string { return "default" }

func TestNativeCapacityRefusals(t *testing.T) {
	for _, tc := range []struct {
		name       string
		local, job bool
		refusal    error
		wait       bool
	}{
		{name: "global", job: true, refusal: &RefusedError{Reason: "full", Concurrency: true}, wait: true},
		{name: "local", local: true, job: true, wait: true},
		{name: "permanent cap", job: true, refusal: &RefusedError{Reason: "cap"}},
		{name: "synchronous", refusal: &RefusedError{Reason: "full", Concurrency: true}},
		{name: "broken ledger", job: true, refusal: ErrLedger},
	} {
		t.Run(tc.name, func(t *testing.T) {
			led := &capacityTestLedger{&memLedger{refuse: tc.refusal}}
			g, err := NewGate(led, PhaseCampaign, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.local {
				g.paid <- struct{}{}
				defer func() { <-g.paid }()
			}
			rec := &memRecorder{}
			sp := spec("paid/model", "capacity-test")
			if tc.job {
				sp.Record.JobID = "job"
				sp.Record.StepID = "step"
				sp.Record.Attempt = 1
				sp.Record.FencingToken = 1
			}
			called := false
			_, err = g.Execute(context.Background(), rec, sp, func(context.Context) (provider.CallInfo, json.RawMessage, error) {
				called = true
				return provider.CallInfo{}, nil, nil
			})
			var wait *jobs.CapacityWait
			if err == nil || errors.As(err, &wait) != tc.wait || called || len(rec.begun) != 0 || len(led.reserves) != 0 || len(led.settles) != 0 {
				t.Fatalf("err=%v called=%v audit=%+v reservations=%+v settlements=%+v", err, called, rec.begun, led.reserves, led.settles)
			}
			if tc.wait && wait.Account != "default" {
				t.Fatalf("wrong account: %+v", wait)
			}
		})
	}
}
