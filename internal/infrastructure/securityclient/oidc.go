// Package securityclient implements Backend's verified clients for
// booeluo-security (pinned baseline b5a4b44693b4409b721bcfd007b7790fc054bb62):
//   - RFC 9068 RS256 OIDC access-token verification against Keycloak 26.8.4 JWKS
//   - Keycloak execution-delegation SPI client (client-x509 + SPIFFE URI SAN)
//   - OpenBao 2.7.4 native cert auth + version-pinned KV v2 secret resolution
package securityclient

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

const (
	maxJWKSBytes  = 256 << 10
	maxJWTBytes   = 16 << 10
	minRSAModBits = 2048
)

// OIDCConfig configures RFC 9068 RS256 access-token verification against
// Security's Keycloak JWKS endpoint.
type OIDCConfig struct {
	Issuer           string
	JWKSURL          string
	ExpectedAudience string
	AllowedClients   []string
	RequiredScopes   []string
	RequiredACR      string
	MaxTokenLifetime time.Duration
	ClockSkew        time.Duration
	JWKSCacheTTL     time.Duration
	RefreshBackoff   time.Duration
	Transport        peertls.Config
	Now              func() time.Time
}

// Validate checks static OIDC configuration bounds.
func (c OIDCConfig) Validate() error {
	if _, err := peertls.ValidateHTTPSURL(c.Issuer); err != nil {
		return fmt.Errorf("securityclient: issuer: %w", err)
	}
	if _, err := peertls.ValidateHTTPSURL(c.JWKSURL); err != nil {
		return fmt.Errorf("securityclient: jwks_url: %w", err)
	}
	if strings.TrimSpace(c.ExpectedAudience) == "" {
		return errors.New("securityclient: expected_audience is required")
	}
	if c.JWKSCacheTTL > federation.MaxJWKSCacheTTL {
		return fmt.Errorf("securityclient: jwks_cache_ttl exceeds max %s", federation.MaxJWKSCacheTTL)
	}
	return c.Transport.Validate()
}

// TokenPolicy specifies claim rules enforced when verifying one JWT.
type TokenPolicy struct {
	Issuer           string
	ExpectedAudience string
	AllowedClients   []string
	RequiredScopes   []string
	RequiredACR      string
	MaxLifetime      time.Duration
	ClockSkew        time.Duration
	RequireJTI       bool
}

// JWKSStore caches RS256 verification keys with bounded TTL and refresh backoff.
type JWKSStore struct {
	jwksURL        string
	client         *http.Client
	cacheTTL       time.Duration
	refreshBackoff time.Duration
	now            func() time.Time

	mu            sync.Mutex
	keys          map[string]*rsa.PublicKey
	fetchedAt     time.Time
	lastRefreshAt time.Time
}

// NewJWKSStore builds a bounded JWKS cache talking over peertls.
func NewJWKSStore(jwksURL string, tcfg peertls.Config, cacheTTL, refreshBackoff time.Duration, now func() time.Time) (*JWKSStore, error) {
	if _, err := peertls.ValidateHTTPSURL(jwksURL); err != nil {
		return nil, err
	}
	if cacheTTL <= 0 || cacheTTL > federation.MaxJWKSCacheTTL {
		cacheTTL = federation.MaxJWKSCacheTTL
	}
	if refreshBackoff <= 0 {
		refreshBackoff = federation.DefaultJWKSRefreshBackoff
	}
	if now == nil {
		now = time.Now
	}
	client, _, err := peertls.NewHTTPClient(jwksURL, tcfg)
	if err != nil {
		return nil, err
	}
	return &JWKSStore{
		jwksURL:        jwksURL,
		client:         client,
		cacheTTL:       cacheTTL,
		refreshBackoff: refreshBackoff,
		now:            now,
		keys:           make(map[string]*rsa.PublicKey),
	}, nil
}

type jwksDocument struct {
	Keys []jwkEntry `json:"keys"`
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// CheckReadiness verifies that Security's JWKS endpoint is reachable and publishes
// at least one valid >=2048-bit RS256 verification key.
func (s *JWKSStore) CheckReadiness(ctx context.Context) error {
	keys, err := s.fetchKeys(ctx)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return fmt.Errorf("%w: jwks contains no valid RS256 keys", federation.ErrSecurityUnavailable)
	}
	s.mu.Lock()
	s.keys = keys
	now := s.now()
	s.fetchedAt = now
	s.lastRefreshAt = now
	s.mu.Unlock()
	return nil
}

func (s *JWKSStore) keyFor(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	if kid == "" {
		return nil, fmt.Errorf("%w: missing kid header", federation.ErrInvalidToken)
	}
	now := s.now()
	s.mu.Lock()
	if !s.fetchedAt.IsZero() && now.Sub(s.fetchedAt) < s.cacheTTL {
		if k, ok := s.keys[kid]; ok {
			s.mu.Unlock()
			return k, nil
		}
		// Unknown kid while cache is still fresh: allow a bounded refresh
		// only after refreshBackoff has elapsed to prevent JWKS flood DoS.
		if !s.lastRefreshAt.IsZero() && now.Sub(s.lastRefreshAt) < s.refreshBackoff {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: kid %q not in cache (refresh throttled)", federation.ErrUnknownKey, kid)
		}
	}
	s.lastRefreshAt = now
	s.mu.Unlock()

	keys, err := s.fetchKeys(ctx)
	if err != nil {
		// Fail closed on unknown key; only keys already cached within TTL may
		// have returned above.
		return nil, fmt.Errorf("%w: jwks refresh failed: %v", federation.ErrSecurityUnavailable, err)
	}
	s.mu.Lock()
	s.keys = keys
	s.fetchedAt = s.now()
	k, ok := s.keys[kid]
	s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: kid %q not published", federation.ErrUnknownKey, kid)
	}
	return k, nil
}

func (s *JWKSStore) fetchKeys(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.jwksURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jwks HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxJWKSBytes {
		return nil, errors.New("jwks payload exceeds size limit")
	}
	var doc jwksDocument
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("decode jwks: %w", err)
	}
	out := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, entry := range doc.Keys {
		if entry.Kty != "RSA" || entry.Kid == "" {
			continue
		}
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		if entry.Alg != "" && entry.Alg != "RS256" {
			continue
		}
		pub, err := parseRSAPublicKey(entry.N, entry.E)
		if err != nil {
			continue
		}
		out[entry.Kid] = pub
	}
	return out, nil
}

func parseRSAPublicKey(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nB64)
	if err != nil || len(nBytes) == 0 {
		return nil, errors.New("invalid RSA modulus")
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eB64)
	if err != nil || len(eBytes) == 0 || len(eBytes) > 4 {
		return nil, errors.New("invalid RSA exponent")
	}
	n := new(big.Int).SetBytes(nBytes)
	if n.BitLen() < minRSAModBits {
		return nil, fmt.Errorf("RSA key too short (%d bits < %d)", n.BitLen(), minRSAModBits)
	}
	var e int
	for _, b := range eBytes {
		e = (e << 8) | int(b)
	}
	if e < 3 || e%2 == 0 {
		return nil, errors.New("invalid RSA exponent value")
	}
	return &rsa.PublicKey{N: n, E: e}, nil
}

// VerifyJWT verifies an RFC 9068 RS256 access token against the JWKS store and
// enforces all claim restrictions in policy.
func (s *JWKSStore) VerifyJWT(ctx context.Context, rawToken string, policy TokenPolicy) (federation.VerifiedToken, error) {
	if rawToken == "" || len(rawToken) > maxJWTBytes {
		return federation.VerifiedToken{}, fmt.Errorf("%w: token empty or oversized", federation.ErrInvalidToken)
	}
	parts := strings.Split(rawToken, ".")
	if len(parts) != 3 {
		return federation.VerifiedToken{}, fmt.Errorf("%w: malformed compact JWS", federation.ErrInvalidToken)
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: decode header", federation.ErrInvalidToken)
	}
	var header map[string]any
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: parse header", federation.ErrInvalidToken)
	}
	// Reject forbidden JOSE header extensions (matching Keycloak SPI and Core rules).
	for _, forbidden := range []string{"crit", "jku", "jwk", "x5u", "x5c"} {
		if _, exists := header[forbidden]; exists {
			return federation.VerifiedToken{}, fmt.Errorf("%w: forbidden JOSE header %q", federation.ErrInvalidToken, forbidden)
		}
	}
	alg, _ := header["alg"].(string)
	if alg != "RS256" {
		return federation.VerifiedToken{}, fmt.Errorf("%w: unsupported alg %q", federation.ErrInvalidToken, alg)
	}
	typ, _ := header["typ"].(string)
	if !strings.EqualFold(typ, "at+jwt") && !strings.EqualFold(typ, "application/at+jwt") {
		return federation.VerifiedToken{}, fmt.Errorf("%w: token typ %q is not RFC 9068 at+jwt", federation.ErrInvalidToken, typ)
	}
	kid, _ := header["kid"].(string)

	pub, err := s.keyFor(ctx, kid)
	if err != nil {
		return federation.VerifiedToken{}, err
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: decode signature", federation.ErrInvalidToken)
	}
	signingInput := parts[0] + "." + parts[1]
	digest := sha256.Sum256([]byte(signingInput))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sigBytes); err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: signature verification failed", federation.ErrInvalidToken)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: decode payload", federation.ErrInvalidToken)
	}
	var claims map[string]any
	dec := json.NewDecoder(strings.NewReader(string(payloadBytes)))
	dec.UseNumber()
	if err := dec.Decode(&claims); err != nil {
		return federation.VerifiedToken{}, fmt.Errorf("%w: parse payload", federation.ErrInvalidToken)
	}

	iss, _ := claims["iss"].(string)
	if iss == "" || iss != policy.Issuer {
		return federation.VerifiedToken{}, fmt.Errorf("%w: issuer mismatch", federation.ErrInvalidToken)
	}
	sub, _ := claims["sub"].(string)
	if strings.TrimSpace(sub) == "" {
		return federation.VerifiedToken{}, fmt.Errorf("%w: missing sub", federation.ErrInvalidToken)
	}

	// Exact single audience check — prevents audience pollution and stops a
	// Core-only token (aud=core-api) from being accepted as a Backend token.
	aud, err := exactSingleAudience(claims["aud"])
	if err != nil || aud != policy.ExpectedAudience {
		return federation.VerifiedToken{}, fmt.Errorf("%w: want %q, got %q", federation.ErrWrongAudience, policy.ExpectedAudience, aud)
	}

	clientID, _ := claims["client_id"].(string)
	if len(policy.AllowedClients) > 0 && !slices.Contains(policy.AllowedClients, clientID) {
		return federation.VerifiedToken{}, fmt.Errorf("%w: client_id %q not allowed", federation.ErrInvalidToken, clientID)
	}

	jti, _ := claims["jti"].(string)
	if policy.RequireJTI && strings.TrimSpace(jti) == "" {
		return federation.VerifiedToken{}, fmt.Errorf("%w: missing jti", federation.ErrInvalidToken)
	}

	now := s.now()
	skew := policy.ClockSkew
	if skew < 0 {
		skew = 0
	}
	expUnix, ok := claimInt64(claims["exp"])
	if !ok {
		return federation.VerifiedToken{}, fmt.Errorf("%w: missing exp", federation.ErrInvalidToken)
	}
	iatUnix, ok := claimInt64(claims["iat"])
	if !ok {
		return federation.VerifiedToken{}, fmt.Errorf("%w: missing iat", federation.ErrInvalidToken)
	}
	expTime := time.Unix(expUnix, 0).UTC()
	iatTime := time.Unix(iatUnix, 0).UTC()
	if !now.Before(expTime.Add(skew)) {
		return federation.VerifiedToken{}, fmt.Errorf("%w: token expired", federation.ErrTokenExpired)
	}
	if iatTime.After(now.Add(skew)) {
		return federation.VerifiedToken{}, fmt.Errorf("%w: iat in future", federation.ErrTokenExpired)
	}
	if nbfRaw, exists := claims["nbf"]; exists {
		nbfUnix, ok := claimInt64(nbfRaw)
		if !ok {
			return federation.VerifiedToken{}, fmt.Errorf("%w: invalid nbf", federation.ErrInvalidToken)
		}
		if now.Add(skew).Before(time.Unix(nbfUnix, 0).UTC()) {
			return federation.VerifiedToken{}, fmt.Errorf("%w: token not yet valid", federation.ErrTokenExpired)
		}
	}
	lifetime := expTime.Sub(iatTime)
	if lifetime <= 0 {
		return federation.VerifiedToken{}, fmt.Errorf("%w: non-positive lifetime", federation.ErrInvalidToken)
	}
	if policy.MaxLifetime > 0 && lifetime > policy.MaxLifetime {
		return federation.VerifiedToken{}, fmt.Errorf("%w: lifetime %s exceeds max %s", federation.ErrInvalidToken, lifetime, policy.MaxLifetime)
	}

	scopeStr, _ := claims["scope"].(string)
	scopes := strings.Fields(scopeStr)
	for _, reqScope := range policy.RequiredScopes {
		if !slices.Contains(scopes, reqScope) {
			return federation.VerifiedToken{}, fmt.Errorf("%w: missing %q", federation.ErrInsufficientScope, reqScope)
		}
	}

	acr, _ := claims["acr"].(string)
	if policy.RequiredACR != "" && acr != policy.RequiredACR {
		return federation.VerifiedToken{}, fmt.Errorf("%w: want acr=%q, got %q", federation.ErrInsufficientAssurance, policy.RequiredACR, acr)
	}

	vt := federation.VerifiedToken{
		Issuer:    iss,
		Subject:   sub,
		Audience:  aud,
		ClientID:  clientID,
		JTI:       jti,
		Scopes:    scopes,
		ACR:       acr,
		IssuedAt:  iatTime,
		ExpiresAt: expTime,
	}
	if actMap, ok := claims["act"].(map[string]any); ok {
		vt.ActorSub, _ = actMap["sub"].(string)
	}
	if rid, ok := claimInt64(claims["core_resource_id"]); ok {
		vt.CoreResourceID = rid
	}
	if revID, ok := claimInt64(claims["core_revision_id"]); ok {
		vt.CoreRevisionID = revID
	}
	if jid, ok := claims["core_job_id"].(string); ok {
		vt.CoreJobID = jid
	}
	return vt, nil
}

func exactSingleAudience(v any) (string, error) {
	switch a := v.(type) {
	case string:
		if strings.TrimSpace(a) == "" {
			return "", errors.New("empty aud")
		}
		return a, nil
	case []any:
		if len(a) != 1 {
			return "", errors.New("aud must have exactly one value")
		}
		s, ok := a[0].(string)
		if !ok || strings.TrimSpace(s) == "" {
			return "", errors.New("invalid aud element")
		}
		return s, nil
	default:
		return "", errors.New("missing aud")
	}
}

func claimInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, false
		}
		return i, true
	case float64:
		return int64(n), true
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}

// OIDCVerifier implements federation.TokenVerifier for inbound Backend API
// access tokens using Security's JWKS endpoint.
type OIDCVerifier struct {
	jwks   *JWKSStore
	policy TokenPolicy
}

// NewOIDCVerifier creates an OIDC verifier bound to Backend's explicit audience.
func NewOIDCVerifier(cfg OIDCConfig) (*OIDCVerifier, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	jwks, err := NewJWKSStore(cfg.JWKSURL, cfg.Transport, cfg.JWKSCacheTTL, cfg.RefreshBackoff, cfg.Now)
	if err != nil {
		return nil, err
	}
	maxLife := cfg.MaxTokenLifetime
	if maxLife <= 0 {
		maxLife = federation.MaxAPITokenLifetime
	}
	skew := cfg.ClockSkew
	if skew <= 0 {
		skew = 5 * time.Second
	}
	return &OIDCVerifier{
		jwks: jwks,
		policy: TokenPolicy{
			Issuer:           cfg.Issuer,
			ExpectedAudience: cfg.ExpectedAudience,
			AllowedClients:   slices.Clone(cfg.AllowedClients),
			RequiredScopes:   slices.Clone(cfg.RequiredScopes),
			RequiredACR:      cfg.RequiredACR,
			MaxLifetime:      maxLife,
			ClockSkew:        skew,
			RequireJTI:       true,
		},
	}, nil
}

// VerifyAccessToken validates a presented Bearer token for Backend API access.
func (v *OIDCVerifier) VerifyAccessToken(ctx context.Context, rawToken string) (federation.VerifiedToken, error) {
	return v.jwks.VerifyJWT(ctx, rawToken, v.policy)
}

// CheckReadiness checks that Security JWKS is reachable and has active signing keys.
func (v *OIDCVerifier) CheckReadiness(ctx context.Context) error {
	return v.jwks.CheckReadiness(ctx)
}
