package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// CoreBuildFunc constructs the worker handler using the authorized immutable
// Core snapshot, resolved OpenBao credentials, and gated auto-TLS HTTP client.
type CoreBuildFunc func(ctx context.Context, snap federation.StoredSnapshot, creds map[string]federation.SecretMaterial, httpClient *http.Client) (worker.Handler, error)

// CoreStep enforces live Core authorization, resolves pinned OpenBao snapshot
// credentials, builds a gated auto-TLS HTTP client from CoreClientPool, and
// invokes the actual provider handler. In Integrated mode, a missing snapshot
// fails closed (never falling back to legacy/managed config).
type CoreStep struct {
	Name       string
	Binding    string
	Integrated bool
	Gate       *execution.DispatchGate
	Resolver   *execution.SnapshotCredentialResolver
	Pool       *execution.CoreClientPool
	BuildCore  CoreBuildFunc
	Next       worker.Handler
}

func (s *CoreStep) Step() string { return s.Name }

func (s *CoreStep) findConnectionRevision(snap federation.ExecutionSnapshot) (federation.RegistryRevision, bool) {
	byID := make(map[int64]federation.RegistryRevision, len(snap.Revisions))
	for _, rev := range snap.Revisions {
		byID[rev.ID] = rev
	}
	if s.Binding != "" {
		for _, b := range snap.EffectiveBindings {
			if b.Role == s.Binding {
				if modelRev, ok := byID[b.ModelRevisionID]; ok && modelRev.DependencyID != nil {
					if connRev, ok := byID[*modelRev.DependencyID]; ok && connRev.Kind == "connection" {
						return connRev, true
					}
				}
			}
		}
	}
	for _, rev := range snap.Revisions {
		if rev.Kind == "connection" {
			return rev, true
		}
	}
	return federation.RegistryRevision{}, false
}

func (s *CoreStep) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if s.Integrated && s.Gate == nil {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "authorization_unavailable", "Core dispatch gate is not configured in integrated mode", nil)
	}
	if s.Gate != nil {
		snap, creds, err := execution.AuthorizeAndResolveCredentials(ctx, s.Gate, s.Resolver, t.Job.ID)
		if err != nil {
			if errors.Is(err, federation.ErrSnapshotNotFound) {
				if s.Integrated {
					return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "snapshot_missing", "integrated mode requires a committed Core execution snapshot", nil)
				}
				if s.Next == nil {
					return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "provider_not_configured", "no provider runtime configured for this step", nil)
				}
				return s.Next.Handle(ctx, t)
			}
			if errors.Is(err, execution.ErrExecutionAuthorizationRevoked) {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "authorization_revoked", "Core execution authorization revoked or unavailable", nil)
			}
			return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_credential_unavailable", "pinned Core credential unavailable", nil)
		}

		// When BuildCore is configured, wire the exact pinned Connection revision
		// + gated auto-TLS HTTP client directly into the provider handler.
		if s.BuildCore != nil && s.Pool != nil {
			connRev, ok := s.findConnectionRevision(snap.Snapshot)
			if !ok {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "connection_missing", "execution snapshot lacks a pinned connection revision", nil)
			}
			var settings map[string]any
			if err := json.Unmarshal(connRev.Settings, &settings); err != nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "connection_invalid", "invalid connection settings JSON", nil)
			}
			endpoint, _ := settings["endpoint"].(string)
			credRef, _ := settings["credential_ref"].(string)
			credVer := 0
			switch v := settings["credential_version"].(type) {
			case float64:
				credVer = int(v)
			case int:
				credVer = v
			}
			timeout := 30 * time.Second
			if secs, ok := settings["read_timeout_seconds"].(float64); ok && secs > 0 && secs <= 120 {
				timeout = time.Duration(secs) * time.Second
			}
			key := execution.ClientPoolKey{
				ConnectionRevisionID: connRev.ID,
				CredentialRef:        credRef,
				CredentialVersion:    credVer,
				Endpoint:             endpoint,
			}
			httpClient, _, err := s.Pool.ClientForJob(ctx, t.Job.ID, key, providers.AutoTLSMaterial{}, timeout)
			if err != nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_transport_unavailable", "failed to build gated Core transport", nil)
			}
			handler, err := s.BuildCore(ctx, snap, creds, httpClient)
			if err != nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_handler_failed", "failed to construct Core snapshot handler", nil)
			}
			if handler == nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "provider_not_configured", "Core snapshot handler is nil", nil)
			}
			return handler.Handle(ctx, t)
		}
	}
	if s.Next == nil {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "provider_not_configured", "no provider runtime configured for this step", nil)
	}
	return s.Next.Handle(ctx, t)
}
