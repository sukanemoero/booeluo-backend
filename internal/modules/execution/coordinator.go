// Package execution coordinates Backend's verified Security delegation,
// Core single-use execution-snapshot redemption, durable local receipt
// reconciliation, and scoped OpenBao provider credential resolution.
//
// Invariants enforced (PLAN.md §2–§3, REQUIREMENTS.md):
//   - Always inspect durable local snapshot storage BEFORE calling Security or Core.
//   - Persist the immutable execution snapshot BEFORE execution begins.
//   - HTTP 409 (execution_grant_consumed) is NEVER treated as proof that Backend
//     received or stored the snapshot.
//   - Uncertain redemption outcomes (timeout/network error or unverified 409)
//     are recorded in the durable attempt audit ledger; a fresh execution grant
//     (new jti) is requested ONLY under a valid human delegation token and never
//     exceeds bounded attempts.
//   - A revision change (Core 404 or mismatched local revision) fails closed and
//     never silently substitutes another revision.
//   - Provider secret bytes are resolved in-memory from Security (OpenBao) and
//     never persisted in snapshots, job tables, NATS messages, or logs.
package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Options bounds uncertain redemption recovery.
type Options struct {
	// MaxFreshGrantRetries caps how many replacement grants (new jti) may be
	// minted under a still-valid human delegation after an ambiguous or
	// unverified-409 attempt. Default 1, maximum 2.
	MaxFreshGrantRetries int
	Now                  func() time.Time
}

// AcquireRequest identifies the exact job and Core Profile or Strategy revision whose
// execution snapshot must be durably obtained before execution.
type AcquireRequest struct {
	JobID          string
	CoreResourceID int64
	CoreRevisionID int64
	// SubjectToken is required only when no immutable snapshot is already
	// persisted locally for JobID. Once persisted, crash recovery and retries
	// resume from durable local state without requiring a human token.
	SubjectToken secrets.Secret
}

// Coordinator manages durable execution-snapshot acquisition and credential
// resolution across Security, Core, and Backend PostgreSQL.
type Coordinator struct {
	delegator federation.ExecutionDelegator
	core      federation.CoreClient
	store     federation.SnapshotStore
	creds     federation.CredentialResolver
	opts      Options
}

// NewCoordinator constructs an execution coordinator. delegator/core may be nil
// only when serving purely already-persisted snapshots (e.g. offline recovery);
// missing dependencies fail closed when a new redemption is needed.
func NewCoordinator(
	delegator federation.ExecutionDelegator,
	core federation.CoreClient,
	store federation.SnapshotStore,
	creds federation.CredentialResolver,
	opts Options,
) (*Coordinator, error) {
	if store == nil {
		return nil, errors.New("execution: snapshot store is required")
	}
	if opts.MaxFreshGrantRetries < 0 {
		opts.MaxFreshGrantRetries = 0
	}
	if opts.MaxFreshGrantRetries == 0 {
		opts.MaxFreshGrantRetries = 1
	}
	if opts.MaxFreshGrantRetries > 2 {
		opts.MaxFreshGrantRetries = 2
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Coordinator{
		delegator: delegator,
		core:      core,
		store:     store,
		creds:     creds,
		opts:      opts,
	}, nil
}

// AcquireSnapshot ensures an immutable Core execution snapshot is durably
// committed in Backend PostgreSQL for req.JobID before returning it.
func (c *Coordinator) AcquireSnapshot(ctx context.Context, req AcquireRequest) (federation.StoredSnapshot, error) {
	if err := federation.ValidateJobID(req.JobID); err != nil {
		return federation.StoredSnapshot{}, err
	}
	if req.CoreResourceID < 1 || req.CoreRevisionID < 1 {
		return federation.StoredSnapshot{}, errors.New("execution: core_resource_id and core_revision_id must be positive")
	}

	// 1. Always inspect durable local receipt first (crash-after-redemption and
	// Core/Security outage resilience).
	existing, ok, err := c.checkLocalReceipt(ctx, req)
	if err != nil {
		return federation.StoredSnapshot{}, err
	}
	if ok {
		return existing, nil
	}

	// 2. No local receipt -> fresh redemption requires valid human delegation
	// and reachable Security/Core clients.
	if req.SubjectToken.Empty() {
		return federation.StoredSnapshot{}, federation.ErrDelegationRequired
	}
	if c.delegator == nil {
		return federation.StoredSnapshot{}, federation.ErrSecurityUnavailable
	}
	if c.core == nil {
		return federation.StoredSnapshot{}, federation.ErrCoreUnavailable
	}

	maxAttempts := 1 + c.opts.MaxFreshGrantRetries
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return federation.StoredSnapshot{}, ctx.Err()
		}

		// Re-check local receipt before minting any replacement grant so
		// concurrent workers or late commits are reused without extra grants.
		if attempt > 0 {
			existing, ok, err := c.checkLocalReceipt(ctx, req)
			if err != nil {
				return federation.StoredSnapshot{}, err
			}
			if ok {
				return existing, nil
			}
		}

		// Request a fresh short-lived (<=60s), single-use grant with unique jti.
		grant, err := c.delegator.RequestExecutionGrant(ctx, federation.DelegationRequest{
			SubjectToken:   req.SubjectToken,
			CoreResourceID: req.CoreResourceID,
			CoreRevisionID: req.CoreRevisionID,
			CoreJobID:      req.JobID,
		})
		if err != nil {
			// Human delegation expired/revoked/insufficient assurance or Security down:
			// fail closed immediately, never retry blindly.
			return federation.StoredSnapshot{}, err
		}

		// Persist pending redemption audit entry BEFORE calling Core.
		attemptID, err := c.store.RecordAttemptStart(ctx, federation.RedemptionAttempt{
			JobID:          req.JobID,
			CoreResourceID: req.CoreResourceID,
			CoreRevisionID: req.CoreRevisionID,
			GrantJTI:       grant.JTI,
			SubjectIssuer:  grant.Issuer,
			SubjectID:      grant.Subject,
			State:          federation.AttemptPending,
		})
		if err != nil {
			return federation.StoredSnapshot{}, err
		}

		snap, redeemErr := c.core.RedeemExecutionSnapshot(ctx, grant.AccessToken)
		if redeemErr == nil {
			// Verify exact returned bindings before committing, for either wire version.
			_, resourceID, revisionID, rootErr := snap.RootIdentity()
			if rootErr != nil || snap.Validate() != nil || snap.JobID != req.JobID ||
				resourceID != req.CoreResourceID || revisionID != req.CoreRevisionID {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptFailed, http.StatusOK, "snapshot_binding_mismatch", "")
				return federation.StoredSnapshot{}, fmt.Errorf("%w: core snapshot bindings do not match job/resource/revision", federation.ErrInvalidSnapshot)
			}
			raw, err := json.Marshal(snap)
			if err != nil {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptFailed, http.StatusOK, "marshal_error", "")
				return federation.StoredSnapshot{}, err
			}
			stored := federation.StoredSnapshot{
				JobID:            req.JobID,
				CoreResourceID:   req.CoreResourceID,
				CoreRevisionID:   req.CoreRevisionID,
				SnapshotID:       snap.SnapshotID,
				SubjectIssuer:    grant.Issuer,
				SubjectID:        grant.Subject,
				GrantJTI:         grant.JTI,
				WorkloadIdentity: grant.ActorSub,
				Snapshot:         snap,
				RawJSON:          raw,
				CreatedAt:        c.opts.Now().UTC(),
			}
			if err := c.store.CommitSnapshot(ctx, attemptID, stored); err != nil {
				if errors.Is(err, federation.ErrSnapshotAlreadyExists) {
					// Another concurrent attempt won the commit race.
					winner, found, lerr := c.checkLocalReceipt(ctx, req)
					if lerr != nil {
						_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptRevisionChanged, http.StatusOK, "concurrent_revision_mismatch", "")
						return federation.StoredSnapshot{}, lerr
					}
					if found {
						_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptReconciledExisting, http.StatusOK, "", winner.SnapshotID)
						return winner, nil
					}
				}
				return federation.StoredSnapshot{}, err
			}
			return stored, nil
		}

		// Handle non-200 / uncertain redemption outcomes per PLAN.md §3.
		switch {
		case errors.Is(redeemErr, federation.ErrGrantConsumed):
			// HTTP 409 is NEVER a receipt! Inspect durable local state first.
			winner, found, lerr := c.checkLocalReceipt(ctx, req)
			if lerr != nil {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptRevisionChanged, http.StatusConflict, "revision_mismatch", "")
				return federation.StoredSnapshot{}, lerr
			}
			if found {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptReconciledExisting, http.StatusConflict, "reconciled_after_409", winner.SnapshotID)
				return winner, nil
			}
			_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptReplay409Unverified, http.StatusConflict, "execution_grant_consumed_without_receipt", "")
			lastErr = redeemErr
			// Continue loop ONLY if bounded fresh-grant recovery remains; a brand-new
			// grant (new jti) is minted via Security under valid human delegation.

		case errors.Is(redeemErr, federation.ErrRedemptionUncertain):
			// Uncertain transport/timeout: inspect durable local state first.
			winner, found, lerr := c.checkLocalReceipt(ctx, req)
			if lerr != nil {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptRevisionChanged, 0, "revision_mismatch", "")
				return federation.StoredSnapshot{}, lerr
			}
			if found {
				_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptReconciledExisting, 0, "reconciled_after_uncertain", winner.SnapshotID)
				return winner, nil
			}
			_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptAmbiguous, 0, "redemption_uncertain", "")
			lastErr = redeemErr

		case errors.Is(redeemErr, federation.ErrRevisionOrResourceNotFound):
			// Active revision changed or ACL revoked -> fail closed; never silently
			// substitute another revision!
			_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptRevisionChanged, http.StatusNotFound, "revision_changed_or_denied", "")
			return federation.StoredSnapshot{}, fmt.Errorf("%w: %v", federation.ErrRevisionChanged, redeemErr)

		default:
			status := 0
			switch {
			case errors.Is(redeemErr, federation.ErrUnauthorized):
				status = http.StatusUnauthorized
			case errors.Is(redeemErr, federation.ErrCoreUnavailable):
				status = http.StatusServiceUnavailable
			case errors.Is(redeemErr, federation.ErrInvalidSnapshot):
				status = http.StatusUnprocessableEntity
			}
			_ = c.store.RecordAttemptOutcome(ctx, attemptID, federation.AttemptFailed, status, "redemption_failed", "")
			return federation.StoredSnapshot{}, redeemErr
		}
	}

	return federation.StoredSnapshot{}, lastErr
}

func (c *Coordinator) checkLocalReceipt(ctx context.Context, req AcquireRequest) (federation.StoredSnapshot, bool, error) {
	existing, err := c.store.GetSnapshotByJob(ctx, req.JobID)
	if err != nil {
		if errors.Is(err, federation.ErrSnapshotNotFound) {
			return federation.StoredSnapshot{}, false, nil
		}
		return federation.StoredSnapshot{}, false, err
	}
	if existing.CoreResourceID != req.CoreResourceID || existing.CoreRevisionID != req.CoreRevisionID {
		return federation.StoredSnapshot{}, false, fmt.Errorf("%w: local snapshot pinned to %d/%d, requested %d/%d",
			federation.ErrRevisionChanged, existing.CoreResourceID, existing.CoreRevisionID, req.CoreResourceID, req.CoreRevisionID)
	}
	return existing, true, nil
}

// ResolveCredentials resolves ONLY the opaque security:* references present in
// an already-persisted immutable execution snapshot via OpenBao (never returning
// or persisting raw secret bytes to Core, Frontend, NATS, logs, or DB).
func (c *Coordinator) ResolveCredentials(ctx context.Context, snap federation.StoredSnapshot, versionPins map[string]int) (map[string]federation.SecretMaterial, error) {
	if c.creds == nil {
		return nil, federation.ErrSecurityUnavailable
	}
	refs, err := snap.Snapshot.CredentialRefs()
	if err != nil {
		return nil, err
	}
	snapPins, err := snap.Snapshot.CredentialVersionPins()
	if err != nil {
		return nil, err
	}
	out := make(map[string]federation.SecretMaterial, len(refs))
	for _, ref := range refs {
		ver := snapPins[ref]
		if ver <= 0 && versionPins != nil {
			ver = versionPins[ref]
		}
		mat, err := c.creds.ResolvePinned(ctx, ref, ver)
		if err != nil {
			return nil, err
		}
		out[ref] = mat
	}
	return out, nil
}
