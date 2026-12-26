package aiwire

import (
	"context"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// CoreStep enforces live Core authorization and resolves pinned snapshot
// credentials before dispatching any job step backed by a Core execution
// snapshot. If a job has no Core snapshot (standalone/legacy mode), it
// delegates directly to Next.
type CoreStep struct {
	Name     string
	Gate     *execution.DispatchGate
	Resolver *execution.SnapshotCredentialResolver
	Next     worker.Handler
}

func (s *CoreStep) Step() string { return s.Name }

func (s *CoreStep) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if s.Gate != nil {
		if _, _, err := execution.AuthorizeAndResolveCredentials(ctx, s.Gate, s.Resolver, t.Job.ID); err != nil {
			// If the job is not snapshot-backed, allow legacy/managed fallback;
			// otherwise fail closed on revocation or authority outage.
			if !errors.Is(err, federation.ErrSnapshotNotFound) && !errors.Is(err, execution.ErrExecutionAuthorizationRevoked) {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_credential_unavailable", "pinned Core credential unavailable", nil)
			}
			if errors.Is(err, execution.ErrExecutionAuthorizationRevoked) {
				// Distinguish missing snapshot vs revoked authorization.
				if !errors.Is(err, federation.ErrSnapshotNotFound) {
					return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "authorization_revoked", "Core execution authorization revoked or unavailable", nil)
				}
			}
		}
	}
	if s.Next == nil {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "provider_not_configured", "no provider runtime configured for this step", nil)
	}
	return s.Next.Handle(ctx, t)
}
