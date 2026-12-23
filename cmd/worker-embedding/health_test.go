package main

import (
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

func TestWorkerLiveness(t *testing.T) {
	w := config.WorkerConfig{FetchMaxWait: 10 * time.Second, HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second}
	if got := workerLiveness(w); got != 10*time.Second+2*time.Minute+20*time.Second+30*time.Second+time.Minute {
		t.Fatalf("liveness = %s", got)
	}
}
