// Package coreclient implements Backend's verified HTTP client for
// booeluo-core (pinned baseline f73a7716c9021d024eee17ece14d021d39dcf2ab,
// docs/core/openapi.yml v1.1.0).
//
// Only verified versioned endpoints are called:
//   - POST /core/v1/execution-snapshot
//   - GET  /core/v1/capabilities
//   - GET  /core/v1/readiness
//
// No unverified or invented endpoints (such as scan-attestation bypasses) are
// implemented.
package coreclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

const (
	maxSnapshotBytes     = 256 << 10
	maxCapabilitiesBytes = 32 << 10
	maxErrorBytes        = 16 << 10
)

// Config configures the HTTPS/mTLS client talking to booeluo-core.
type Config struct {
	BaseURL   string
	Transport peertls.Config
}

// Validate enforces strict HTTPS and transport invariants.
func (c Config) Validate() error {
	if _, err := peertls.ValidateHTTPSURL(c.BaseURL); err != nil {
		return fmt.Errorf("coreclient: base_url: %w", err)
	}
	return c.Transport.Validate()
}

// Client implements federation.CoreClient against booeluo-core.
type Client struct {
	baseURL  string
	client   *http.Client
	reloader *peertls.Reloader
}

// New constructs a verified HTTPS/mTLS Core client.
func New(cfg Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	httpClient, reloader, err := peertls.NewHTTPClient(cfg.BaseURL, cfg.Transport)
	if err != nil {
		return nil, err
	}
	return &Client{
		baseURL:  strings.TrimRight(cfg.BaseURL, "/"),
		client:   httpClient,
		reloader: reloader,
	}, nil
}

type coreErrorEnvelope struct {
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
}

func parseCoreErrorCode(body []byte) string {
	var e coreErrorEnvelope
	if err := json.Unmarshal(body, &e); err != nil {
		return ""
	}
	return strings.TrimSpace(e.Error.Code)
}

// RedeemExecutionSnapshot redeems a single-use Security execution grant at
// POST /core/v1/execution-snapshot.
//
// Important contract semantics:
//   - HTTP 409 returns federation.ErrGrantConsumed; it does NOT prove Backend
//     received or stored the snapshot.
//   - Transport timeouts / dropped responses return federation.ErrRedemptionUncertain
//     so callers reconcile durable local state before requesting a fresh grant.
//   - HTTP 404 returns federation.ErrRevisionOrResourceNotFound (e.g. active
//     revision changed, ACL revoked, or resource archived).
func (c *Client) RedeemExecutionSnapshot(ctx context.Context, grantToken secrets.Secret) (federation.ExecutionSnapshot, error) {
	if grantToken.Empty() {
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: empty execution grant", federation.ErrUnauthorized)
	}
	endpoint := c.baseURL + federation.ExecutionSnapshotPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, http.NoBody)
	if err != nil {
		return federation.ExecutionSnapshot{}, err
	}
	req.Header.Set("Authorization", "Bearer "+grantToken.Reveal())
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		// Once the POST may have reached Core, any network/timeout failure
		// leaves the redemption outcome uncertain.
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core redemption transport error: %v", federation.ErrRedemptionUncertain, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
		if err != nil {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: read snapshot body failed", federation.ErrRedemptionUncertain)
		}
		if len(body) > maxSnapshotBytes {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: snapshot response exceeds %d bytes", federation.ErrInvalidSnapshot, maxSnapshotBytes)
		}
		var snap federation.ExecutionSnapshot
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&snap); err != nil {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: decode snapshot: %v", federation.ErrInvalidSnapshot, err)
		}
		if err := snap.Validate(); err != nil {
			return federation.ExecutionSnapshot{}, err
		}
		return snap, nil

	case http.StatusConflict:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		if code == "" {
			code = "execution_grant_consumed"
		}
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 409 (%s)", federation.ErrGrantConsumed, code)

	case http.StatusNotFound:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 404 (%s)", federation.ErrRevisionOrResourceNotFound, code)

	case http.StatusUnauthorized:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 401 (%s)", federation.ErrUnauthorized, code)

	case http.StatusUnprocessableEntity:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 422 (%s)", federation.ErrInvalidSnapshot, code)

	case http.StatusServiceUnavailable:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 503 (%s)", federation.ErrCoreUnavailable, code)

	default:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: unexpected core HTTP %d", federation.ErrRedemptionUncertain, resp.StatusCode)
	}
}

// Capabilities queries GET /core/v1/capabilities (configured feature flags,
// distinct from dependency readiness).
func (c *Client) Capabilities(ctx context.Context) (federation.CoreCapabilities, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+federation.CoreCapabilitiesPath, nil)
	if err != nil {
		return federation.CoreCapabilities{}, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: core capabilities request failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
		return federation.CoreCapabilities{}, fmt.Errorf("%w: core capabilities HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCapabilitiesBytes+1))
	if err != nil || len(body) > maxCapabilitiesBytes {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: invalid capabilities body", federation.ErrCoreUnavailable)
	}
	var caps federation.CoreCapabilities
	if err := json.Unmarshal(body, &caps); err != nil {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: decode capabilities: %v", federation.ErrCoreUnavailable, err)
	}
	if caps.Version != "1" {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: unsupported core capabilities version %q", federation.ErrCoreUnavailable, caps.Version)
	}
	return caps, nil
}

// Readiness checks GET /core/v1/readiness (Core registry DB reachability).
func (c *Client) Readiness(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+federation.CoreReadinessPath, nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: core readiness unreachable", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: core readiness HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	return nil
}

// UnsupportedMediaPublicationAdapter explicitly enforces the pinned Core
// f73a7716 boundary: Core currently owns its guarded direct-upload pipeline
// (POST /post/create.json) and does not accept Backend scan attestations or
// separated service-delegated tag writeback.
type UnsupportedMediaPublicationAdapter struct{}

func (UnsupportedMediaPublicationAdapter) ContractSupported() bool { return false }

func (UnsupportedMediaPublicationAdapter) ReadOriginalDigest(context.Context, int64) (string, error) {
	return "", errors.New("coreclient: separated media ingestion/publication peer contract is pending")
}
