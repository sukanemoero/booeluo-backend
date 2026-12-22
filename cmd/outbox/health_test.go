package main

import (
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

func TestOutboxLiveness(t *testing.T) {
	o := config.OutboxConfig{PollInterval: time.Second, ClaimTTL: 2 * time.Minute}
	if got := outboxLiveness(o); got != 2*time.Minute+2*storeTimeout+time.Minute {
		t.Fatalf("liveness = %s", got)
	}
}
