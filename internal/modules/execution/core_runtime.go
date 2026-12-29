package execution

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// GatedRoundTripper enforces DispatchGate.AuthorizeJobDispatch immediately
// before EVERY outbound HTTP request, including retries and fallbacks.
type GatedRoundTripper struct {
	Gate  *DispatchGate
	JobID string
	Base  http.RoundTripper
}

func (g *GatedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if g == nil || g.Gate == nil {
		return nil, ErrExecutionAuthorizationRevoked
	}
	if _, err := g.Gate.AuthorizeJobDispatch(req.Context(), g.JobID); err != nil {
		return nil, err
	}
	base := g.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

// CoreClientPool caches per-Connection HTTP transports keyed strictly by
// immutable revision, credential version, TLS policy version, and endpoint.
// Clients are never reused across authorization boundaries and are evicted on
// revocation.
type CoreClientPool struct {
	Gate   *DispatchGate
	Policy aiendpoint.DynamicPolicy

	mu        sync.Mutex
	transports map[ClientPoolKey]*http.Transport
}

// NewCoreClientPool constructs a bounded Core snapshot HTTP transport pool.
func NewCoreClientPool(gate *DispatchGate, policy aiendpoint.DynamicPolicy) *CoreClientPool {
	return &CoreClientPool{
		Gate:       gate,
		Policy:     policy,
		transports: make(map[ClientPoolKey]*http.Transport),
	}
}

// ClientForJob returns an *http.Client whose RoundTripper re-checks Core live
// authorization before every outbound request, whose TLS config is derived
// strictly from the endpoint scheme and optional TLS material (never
// InsecureSkipVerify), and whose DialContext pins validated IPs.
func (p *CoreClientPool) ClientForJob(ctx context.Context, jobID string, key ClientPoolKey, tlsMat providers.AutoTLSMaterial, timeout time.Duration) (*http.Client, string, error) {
	if p == nil || p.Gate == nil {
		return nil, "", ErrExecutionAuthorizationRevoked
	}
	if _, err := p.Gate.AuthorizeJobDispatch(ctx, jobID); err != nil {
		return nil, "", err
	}
	ep, err := p.Policy.ApproveScoped(key.Endpoint, key.EndpointPolicy)
	if err != nil {
		return nil, "", fmt.Errorf("coreclientpool: endpoint denied: %w", err)
	}
	tlsCfg, mode, err := providers.DeriveTLSConfig(key.Endpoint, tlsMat)
	if err != nil {
		return nil, "", err
	}
	if timeout <= 0 {
		timeout = key.ReadTimeout
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	connectTimeout := key.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = 10 * time.Second
	}

	p.mu.Lock()
	tr, ok := p.transports[key]
	if !ok {
		var clonedTLS *tls.Config
		if tlsCfg != nil {
			clonedTLS = tlsCfg.Clone()
		}
		tr = &http.Transport{
			Proxy:               nil,
			DialContext:         ep.DialContext(connectTimeout),
			TLSClientConfig:     clonedTLS,
			ForceAttemptHTTP2:   true,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     60 * time.Second,
		}
		p.transports[key] = tr
	}
	p.mu.Unlock()

	client := &http.Client{
		Timeout: timeout,
		Transport: &GatedRoundTripper{
			Gate:  p.Gate,
			JobID: jobID,
			Base:  tr,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("coreclientpool: redirects are disallowed")
		},
	}
	return client, mode, nil
}

// EvictCredential removes and closes idle connections for every cached
// transport referencing ref (and optional version; 0 evicts all versions).
func (p *CoreClientPool) EvictCredential(ref string, version int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	removed := 0
	for k, tr := range p.transports {
		if k.CredentialRef == ref && (version == 0 || k.CredentialVersion == version) {
			tr.CloseIdleConnections()
			delete(p.transports, k)
			removed++
		}
	}
	return removed
}

// Close closes idle connections for all pooled transports.
func (p *CoreClientPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, tr := range p.transports {
		tr.CloseIdleConnections()
		delete(p.transports, k)
	}
}

// AuthorizeAndResolveCredentials verifies live Core authorization before
// fetching exact pinned credentials from OpenBao via SnapshotCredentialResolver.
func AuthorizeAndResolveCredentials(ctx context.Context, gate *DispatchGate, resolver *SnapshotCredentialResolver, jobID string) (federation.StoredSnapshot, map[string]federation.SecretMaterial, error) {
	if gate == nil {
		return federation.StoredSnapshot{}, nil, ErrExecutionAuthorizationRevoked
	}
	snap, err := gate.AuthorizeJobDispatch(ctx, jobID)
	if err != nil {
		return federation.StoredSnapshot{}, nil, err
	}
	if resolver == nil {
		return snap, nil, nil
	}
	creds, err := resolver.ResolveForJob(ctx, jobID)
	if err != nil {
		return federation.StoredSnapshot{}, nil, err
	}
	return snap, creds, nil
}
