package execution

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
)

// AuthzEventSource polls Core's transactional authorization outbox.
type AuthzEventSource interface {
	ListAuthzEvents(ctx context.Context, afterID int64, limit int) ([]coreclient.AuthzEvent, string, error)
}

// JobFinder returns active or waiting job IDs whose persisted snapshot may be
// affected by an authorization-change event.
type JobFinder interface {
	FindAffectedJobs(ctx context.Context, ev coreclient.AuthzEvent) ([]string, error)
}

// RevocationWatcher polls Core's authorization outbox, re-checks effective
// permissions via DispatchGate, and cancels jobs ONLY when effective 'use' is
// actually lost (preserving jobs still authorized by another group/direct grant).
type RevocationWatcher struct {
	source AuthzEventSource
	finder JobFinder
	gate   *DispatchGate

	mu     sync.Mutex
	cursor int64
}

// NewRevocationWatcher constructs an idempotent authorization event watcher.
func NewRevocationWatcher(source AuthzEventSource, finder JobFinder, gate *DispatchGate) *RevocationWatcher {
	return &RevocationWatcher{
		source: source,
		finder: finder,
		gate:   gate,
	}
}

// PollOnce processes one batch of Core authorization outbox events.
func (w *RevocationWatcher) PollOnce(ctx context.Context) (int, error) {
	w.mu.Lock()
	after := w.cursor
	w.mu.Unlock()

	events, next, err := w.source.ListAuthzEvents(ctx, after, 100)
	if err != nil {
		return 0, err
	}
	cancelled := 0
	for _, ev := range events {
		jobs, err := w.finder.FindAffectedJobs(ctx, ev)
		if err != nil {
			return cancelled, err
		}
		for _, jobID := range jobs {
			if _, err := w.gate.AuthorizeJobDispatch(ctx, jobID); err != nil {
				cancelled++
			}
		}
		if ev.ID > after {
			after = ev.ID
		}
	}
	if n, err := strconv.ParseInt(next, 10, 64); err == nil && n > after {
		after = n
	}

	w.mu.Lock()
	if after > w.cursor {
		w.cursor = after
	}
	w.mu.Unlock()
	return cancelled, nil
}

// Run polls Core's authorization outbox until ctx is canceled. Transient poll
// errors are ignored because DispatchGate remains fail-closed on every
// outbound provider request.
func (w *RevocationWatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		_, _ = w.PollOnce(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
