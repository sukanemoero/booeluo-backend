package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Optional so existing test stores and non-native adapters remain compatible.
type capacityDeferrer interface {
	DeferCapacity(context.Context, jobs.Lease, string) (jobs.State, error)
}

func (r *Runtime) deferCapacity(ctx context.Context, l jobs.Lease, w *jobs.CapacityWait, log *slog.Logger) Outcome {
	if store, ok := r.steps.(capacityDeferrer); ok {
		state, err := store.DeferCapacity(ctx, l, w.Account)
		if err == nil {
			log.Info("capacity deferral recorded", "state", state)
			return Outcome{Action: ActionAck, Reason: "capacity deferral recorded", State: state}
		}
		if !errors.Is(err, jobs.ErrInvalidTransition) && !errors.Is(err, jobs.ErrInvalidArgument) {
			return r.notDurable("record capacity deferral", err, log)
		}
		// If the store cannot prove pre-send safety, charge a real attempt.
	}
	return r.recordFailureAfter(ctx, l, jobs.Failure{Category: jobs.CategoryTransient, Class: jobs.ClassResourcePressure, Code: "budget_concurrency", Message: "paid capacity unavailable; safe deferral not supported"}, 30*time.Second, log)
}
