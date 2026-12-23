package main

import (
	"testing"
	"time"

	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// TestS4HealthCheckNamesAreValid: the hosted p2-semantic-v3 runtimes
// register progress checks next to worker_slots; a malformed or duplicate
// name made worker-vision exit at startup (found by the mock c1 stack).
func TestS4HealthCheckNamesAreValid(t *testing.T) {
	now := func() time.Time { return time.Time{} }
	regs := []corehealth.Registration{{Checker: corehealth.Progress("worker_slots", now, time.Minute, now)}}
	for _, x := range s4Hosted {
		if x.durable == "" || x.name == "" {
			t.Fatalf("incomplete runtime %+v", x)
		}
		regs = append(regs, corehealth.Registration{Checker: corehealth.Progress(x.health, now, time.Minute, now)})
	}
	if _, err := corehealth.NewAggregator(corehealth.AggregatorOptions{}, regs...); err != nil {
		t.Fatal(err)
	}
}
