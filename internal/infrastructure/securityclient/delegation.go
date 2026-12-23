package securityclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

const maxTokenResponseBytes = 64 << 10

// DelegationConfig configures Keycloak's execution-delegation SPI client
// (booeluo-security b5a4b446: grant urn:booeluo:params:oauth:grant-type:execution-delegation).
type DelegationConfig struct {
	Issuer           string
	TokenURL         string
	JWKSURL          string
	ClientID         string
	ExpectedAudience string
	ExpectedScope    string
	RequiredACR      string
	MaxGrantLifetime time.Duration
	ClockSkew        time.Duration
	Transport        peertls.Config
	Now              func() time.Time
}

// Validate checks mandatory security invariants for execution delegation.
func (c DelegationConfig) Validate() error {
	if _, err := peertls.ValidateHTTPSURL(c.Issuer); err != nil {
		return fmt.Errorf("securityclient: delegation issuer: %w", err)
	}
	if _, err := peertls.ValidateHTTPSURL(c.TokenURL); err != nil {
		return fmt.Errorf("securityclient: delegation token_url: %w", err)
	}
	if _, err := peertls.ValidateHTTPSURL(c.JWKSURL); err != nil {
		return fmt.Errorf("securityclient: delegation jwks_url: %w", err)
	}
	if c.Transport.CertFile == "" || c.Transport.KeyFile == "" {
		return errors.New("securityclient: execution delegation requires client-x509 mTLS cert_file and key_file")
	}
	if c.Transport.RequiredSPIFFESAN == "" {
		return errors.New("securityclient: execution delegation requires exact required_spiffe_san")
	}
	if c.MaxGrantLifetime > federation.MaxExecutionGrantLifetime {
		return fmt.Errorf("securityclient: max_grant_lifetime exceeds %s", federation.MaxExecutionGrantLifetime)
	}
	return c.Transport.Validate()
}

// DelegationClient requests and locally verifies short-lived single-use
// execution grants from Keycloak's execution-delegation SPI.
type DelegationClient struct {
	cfg      DelegationConfig
	client   *http.Client
	reloader *peertls.Reloader
	jwks     *JWKSStore
}

// NewDelegationClient constructs a verified mTLS execution-delegation client.
func NewDelegationClient(cfg DelegationConfig) (*DelegationClient, error) {
	if cfg.ClientID == "" {
		cfg.ClientID = federation.DefaultExecutionClientID
	}
	if cfg.ExpectedAudience == "" {
		cfg.ExpectedAudience = federation.DefaultExecutionAudience
	}
	if cfg.ExpectedScope == "" {
		cfg.ExpectedScope = federation.DefaultExecutionScope
	}
	if cfg.RequiredACR == "" {
		cfg.RequiredACR = federation.DefaultRequiredACR
	}
	if cfg.MaxGrantLifetime <= 0 {
		cfg.MaxGrantLifetime = federation.MaxExecutionGrantLifetime
	}
	if cfg.ClockSkew <= 0 {
		cfg.ClockSkew = 5 * time.Second
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	httpClient, reloader, err := peertls.NewHTTPClient(cfg.TokenURL, cfg.Transport)
	if err != nil {
		return nil, err
	}
	jwks, err := NewJWKSStore(cfg.JWKSURL, cfg.Transport, federation.MaxJWKSCacheTTL, federation.DefaultJWKSRefreshBackoff, cfg.Now)
	if err != nil {
		return nil, err
	}
	return &DelegationClient{
		cfg:      cfg,
		client:   httpClient,
		reloader: reloader,
		jwks:     jwks,
	}, nil
}

type tokenEndpointSuccess struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int64  `json:"expires_in"`
	Scope       string `json:"scope"`
}

type tokenEndpointError struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

// RequestExecutionGrant exchanges an authenticated human subject token (aud=core-api,
// scope=core.execution.delegate, acr=aal2) plus client-x509 workload identity for a
// single-use execution grant bound to exact (core_resource_id, core_revision_id, core_job_id).
func (d *DelegationClient) RequestExecutionGrant(ctx context.Context, req federation.DelegationRequest) (federation.ExecutionGrant, error) {
	if err := req.Validate(); err != nil {
		return federation.ExecutionGrant{}, err
	}

	// Strictly allowlisted parameters matching Keycloak SPI contract (b5a4b446).
	form := url.Values{}
	form.Set("grant_type", federation.GrantTypeExecutionDelegation)
	form.Set("client_id", d.cfg.ClientID)
	form.Set("subject_token", req.SubjectToken.Reveal())
	form.Set("subject_token_type", federation.SubjectTokenTypeAccessToken)
	form.Set("core_resource_id", strconv.FormatInt(req.CoreResourceID, 10))
	form.Set("core_revision_id", strconv.FormatInt(req.CoreRevisionID, 10))
	form.Set("core_job_id", req.CoreJobID)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return federation.ExecutionGrant{}, err
	}
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := d.client.Do(httpReq)
	if err != nil {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: token endpoint request failed", federation.ErrSecurityUnavailable)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes+1))
	if err != nil {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: read token response", federation.ErrSecurityUnavailable)
	}
	if len(body) > maxTokenResponseBytes {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: token response oversized", federation.ErrSecurityUnavailable)
	}

	if resp.StatusCode != http.StatusOK {
		return federation.ExecutionGrant{}, classifyDelegationError(resp.StatusCode, body)
	}

	var okBody tokenEndpointSuccess
	if err := json.Unmarshal(body, &okBody); err != nil || strings.TrimSpace(okBody.AccessToken) == "" {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: malformed token response", federation.ErrInvalidToken)
	}

	// Verify the returned execution grant locally against Security JWKS before
	// ever forwarding it to Core, confirming exact signed bindings.
	verified, err := d.jwks.VerifyJWT(ctx, okBody.AccessToken, TokenPolicy{
		Issuer:           d.cfg.Issuer,
		ExpectedAudience: d.cfg.ExpectedAudience,
		AllowedClients:   []string{d.cfg.ClientID},
		RequiredScopes:   []string{d.cfg.ExpectedScope},
		RequiredACR:      d.cfg.RequiredACR,
		MaxLifetime:      d.cfg.MaxGrantLifetime,
		ClockSkew:        d.cfg.ClockSkew,
		RequireJTI:       true,
	})
	if err != nil {
		return federation.ExecutionGrant{}, fmt.Errorf("delegation grant verification failed: %w", err)
	}
	if verified.CoreResourceID != req.CoreResourceID ||
		verified.CoreRevisionID != req.CoreRevisionID ||
		verified.CoreJobID != req.CoreJobID {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: signed execution bindings do not match requested job/resource/revision", federation.ErrInvalidToken)
	}
	if verified.ActorSub == "" {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: execution grant missing act.sub workload binding", federation.ErrInvalidToken)
	}
	if d.cfg.Transport.RequiredSPIFFESAN != "" && verified.ActorSub != d.cfg.Transport.RequiredSPIFFESAN {
		return federation.ExecutionGrant{}, fmt.Errorf("%w: execution grant act.sub %q does not match workload SPIFFE SAN", federation.ErrInvalidToken, verified.ActorSub)
	}

	return federation.ExecutionGrant{
		AccessToken:    secrets.New(okBody.AccessToken),
		JTI:            verified.JTI,
		Issuer:         verified.Issuer,
		Subject:        verified.Subject,
		Audience:       verified.Audience,
		ClientID:       verified.ClientID,
		Scope:          strings.Join(verified.Scopes, " "),
		ACR:            verified.ACR,
		ActorSub:       verified.ActorSub,
		CoreResourceID: verified.CoreResourceID,
		CoreRevisionID: verified.CoreRevisionID,
		CoreJobID:      verified.CoreJobID,
		IssuedAt:       verified.IssuedAt,
		ExpiresAt:      verified.ExpiresAt,
	}, nil
}

// CheckReadiness verifies Security JWKS reachability and client certificate validity.
func (d *DelegationClient) CheckReadiness(ctx context.Context) error {
	if _, err := d.reloader.ClientIdentity(); err != nil {
		return err
	}
	return d.jwks.CheckReadiness(ctx)
}

func classifyDelegationError(status int, body []byte) error {
	var e tokenEndpointError
	_ = json.Unmarshal(body, &e)
	code := strings.TrimSpace(e.Error)
	switch {
	case code == "insufficient_user_authentication":
		return fmt.Errorf("%w: step-up authentication (aal2) required", federation.ErrInsufficientAssurance)
	case status == http.StatusUnauthorized || code == "invalid_client" || code == "invalid_grant" || code == "invalid_token":
		return fmt.Errorf("%w: keycloak rejected delegation (%s)", federation.ErrUnauthorized, code)
	case status == http.StatusForbidden || code == "access_denied" || code == "unauthorized_client":
		return fmt.Errorf("%w: keycloak denied delegation (%s)", federation.ErrForbidden, code)
	case status == http.StatusBadRequest:
		return fmt.Errorf("%w: keycloak rejected delegation parameters (%s)", federation.ErrInvalidToken, code)
	default:
		return fmt.Errorf("%w: keycloak HTTP %d", federation.ErrSecurityUnavailable, status)
	}
}
