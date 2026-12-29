package aiwire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func (s *CoreStep) findConnectionRevision(snap federation.ExecutionSnapshot) (federation.RegistryRevision, federation.RegistryRevision, bool) {
	byID := make(map[int64]federation.RegistryRevision, len(snap.Revisions))
	for _, rev := range snap.Revisions {
		byID[rev.ID] = rev
	}
	if s.Binding == "" {
		return federation.RegistryRevision{}, federation.RegistryRevision{}, false
	}
	for _, b := range snap.EffectiveBindings {
		if b.Role == s.Binding {
			if modelRev, ok := byID[b.ModelRevisionID]; ok && modelRev.DependencyID != nil {
				if connRev, ok := byID[*modelRev.DependencyID]; ok && connRev.Kind == "connection" {
					return connRev, modelRev, true
				}
			}
		}
	}
	// Never implicitly fall back to the first connection revision when the
	// requested binding/role is absent (C01).
	return federation.RegistryRevision{}, federation.RegistryRevision{}, false
}

func tlsMaterialFromCred(cred federation.SecretMaterial) (providers.AutoTLSMaterial, string) {
	var mat providers.AutoTLSMaterial
	h := sha256.New()
	if !cred.CustomCAPEM.Empty() {
		ca := []byte(cred.CustomCAPEM.Reveal())
		mat.CustomCAPEM = ca
		_, _ = h.Write(ca)
	}
	_, _ = h.Write([]byte{0})
	if !cred.ClientCertPEM.Empty() {
		cert := []byte(cred.ClientCertPEM.Reveal())
		mat.ClientCertPEM = cert
		_, _ = h.Write(cert)
	}
	_, _ = h.Write([]byte{0})
	if !cred.ClientKeyPEM.Empty() {
		key := []byte(cred.ClientKeyPEM.Reveal())
		mat.ClientKeyPEM = key
		_, _ = h.Write(key)
	}
	return mat, hex.EncodeToString(h.Sum(nil))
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

		// In integrated mode (or whenever BuildCore is supplied), require a
		// real snapshot-backed builder and transport pool. Never silently fall
		// back to legacy Next (C01).
		if s.BuildCore == nil || s.Pool == nil {
			if s.Integrated {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_builder_missing", "integrated mode requires a snapshot-backed provider builder and client pool", nil)
			}
		} else {
			// Direct Profile jobs must already carry the exact compiled worker
			// identity. Never reinterpret a legacy step ID or a mutable selection.
			if snap.Snapshot.SchemaVersion == 2 {
				compiled, err := CompileCoreBinding(snap, s.Binding)
				if err != nil || compiled.Profile.ID != t.Step.ProfileID {
					return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "profile_pin_mismatch", "job step is not bound to the exact compiled Core profile", nil)
				}
			}
			connRev, _, ok := s.findConnectionRevision(snap.Snapshot)
			if !ok {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "connection_missing", "execution snapshot lacks a pinned connection revision for role "+s.Binding, nil)
			}
			var settings map[string]any
			if err := json.Unmarshal(connRev.Settings, &settings); err != nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "connection_invalid", "invalid connection settings JSON", nil)
			}
			endpoint, _ := settings["endpoint"].(string)
			scope, _ := settings["endpoint_policy"].(string)
			if _, err := s.Pool.Policy.ApproveScoped(endpoint, scope); err != nil {
				return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "endpoint_policy_denied", "Core endpoint does not match deployment policy", nil)
			}
			credRef, _ := settings["credential_ref"].(string)
			tlsPolicyRef, _ := settings["tls_policy_ref"].(string)
			credVer := connRev.CredentialVersion
			switch v := settings["credential_version"].(type) {
			case float64:
				if v > 0 {
					credVer = int(v)
				}
			case int:
				if v > 0 {
					credVer = v
				}
			}
			tlsPolicyVer := 0
			switch v := settings["tls_policy_version"].(type) {
			case float64:
				tlsPolicyVer = int(v)
			case int:
				tlsPolicyVer = v
			}
			connectTimeout := 10 * time.Second
			if secs, ok := settings["connect_timeout_seconds"].(float64); ok && secs > 0 && secs <= 30 {
				connectTimeout = time.Duration(secs) * time.Second
			}
			timeout := 30 * time.Second
			if secs, ok := settings["read_timeout_seconds"].(float64); ok && secs > 0 && secs <= 120 {
				timeout = time.Duration(secs) * time.Second
			}
			var tlsMat providers.AutoTLSMaterial
			var tlsHash string
			if credRef != "" {
				cred, ok := creds[credRef]
				if !ok {
					return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, "core_credential_unavailable", "pinned credential missing from resolved bundle", nil)
				}
				tlsMat, tlsHash = tlsMaterialFromCred(cred)
			}
			key := execution.ClientPoolKey{
				ConnectionRevisionID: connRev.ID,
				CredentialRef:        credRef,
				CredentialVersion:    credVer,
				TLSPolicyRef:         tlsPolicyRef,
				TLSPolicyVersion:     tlsPolicyVer,
				TLSMaterialHash:      tlsHash,
				Endpoint:             endpoint,
				EndpointPolicy:       scope,
				ConnectTimeout:       connectTimeout,
				ReadTimeout:          timeout,
			}
			httpClient, _, err := s.Pool.ClientForJob(ctx, t.Job.ID, key, tlsMat, timeout)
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
