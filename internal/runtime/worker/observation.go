package worker

import (
	"context"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Optional store port. Existing fake/local handlers remain supported and
// diagnostics never become a prerequisite for processing.
type phaseStore interface {
	RecordPhase(context.Context, jobs.Lease, jobs.PhaseCheckpoint) error
}

func (r *Runtime) phaseContext(ctx context.Context, t Task) context.Context {
	store, ok := r.steps.(phaseStore)
	if !ok {
		return ctx
	}
	var mu sync.Mutex
	remaining := 2 * time.Second
	count := 0
	return jobs.WithPhaseReporter(ctx, func(ctx context.Context, p jobs.PhaseCheckpoint) {
		mu.Lock()
		defer mu.Unlock()
		if remaining <= 0 || count >= 64 || ctx.Err() != nil {
			return
		}
		count++
		started := time.Now()
		defer func() { remaining -= time.Since(started) }()
		// No provider body, arbitrary user strings, worker owner, or token
		// crosses the event boundary. Each checkpoint is fenced by the store.
		// Bound diagnostic I/O so an overloaded DB cannot stall inference.
		pctx, cancel := context.WithTimeout(ctx, min(remaining, 250*time.Millisecond))
		defer cancel()
		if err := store.RecordPhase(pctx, t.Lease, p); err != nil && t.Logger != nil {
			t.Logger.Debug("execution checkpoint not recorded", "phase", string(p.Phase))
		}
	})
}
