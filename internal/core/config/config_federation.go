package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

// FederationConfig configures Backend's integration with booeluo-security
// (Keycloak OIDC + execution delegation SPI + OpenBao native cert/KV v2) and
// booeluo-core (execution-snapshot redemption and capability/readiness probes).
//
// In integrated mode ("integrated"):
//   - Static admin/client bearer token fallback is strictly forbidden.
//   - Legacy static-token browser cookie sessions are forbidden (Frontend BFF
//     owns the browser OIDC session boundary).
//   - All peer URLs must use HTTPS with verified CA trust bundles.
type FederationConfig struct {
	Mode       string                    `yaml:"mode"`
	OIDC       FederationOIDCConfig      `yaml:"oidc"`
	Delegation FederationDelegationConfig `yaml:"delegation"`
	OpenBao    FederationOpenBaoConfig   `yaml:"openbao"`
	Core       FederationCoreConfig      `yaml:"core"`
}

// IsIntegrated reports whether integrated four-service Security/Core mode is active.
func (f FederationConfig) IsIntegrated() bool {
	return federation.AuthMode(f.Mode) == federation.AuthModeIntegrated
}

// AuthMode returns the normalized auth mode ("standalone" or "integrated").
func (f FederationConfig) AuthMode() federation.AuthMode {
	if f.IsIntegrated() {
		return federation.AuthModeIntegrated
	}
	return federation.AuthModeStandalone
}

// PeerTransportConfig configures native TLS vs explicit proxy transport to a peer.
type PeerTransportConfig struct {
	Mode       string `yaml:"mode"` // native_tls (default) or explicit_proxy
	ProxyURL   string `yaml:"proxy_url"`
	CAFile     string `yaml:"ca_file"`
	CertFile   string `yaml:"cert_file"`
	KeyFile    string `yaml:"key_file"`
	ServerName string `yaml:"server_name"`
}

func (t PeerTransportConfig) TransportMode() federation.TransportMode {
	if t.Mode == "" {
		return federation.TransportModeNativeTLS
	}
	return federation.TransportMode(t.Mode)
}

func (t PeerTransportConfig) validate(prefix string, requireMTLS bool) []error {
	var errs []error
	mode := t.TransportMode()
	switch mode {
	case federation.TransportModeNativeTLS:
		if t.ProxyURL != "" {
			errs = append(errs, fmt.Errorf("%s.proxy_url is forbidden when mode is native_tls", prefix))
		}
	case federation.TransportModeExplicitProxy:
		if t.ProxyURL == "" {
			errs = append(errs, fmt.Errorf("%s.proxy_url is required when mode is explicit_proxy", prefix))
		} else {
			u, err := url.Parse(t.ProxyURL)
			if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
				errs = append(errs, fmt.Errorf("%s.proxy_url %q is invalid", prefix, t.ProxyURL))
			}
		}
	default:
		errs = append(errs, fmt.Errorf("%s.mode %q must be native_tls or explicit_proxy", prefix, t.Mode))
	}
	if (t.CertFile == "") != (t.KeyFile == "") {
		errs = append(errs, fmt.Errorf("%s.cert_file and %s.key_file must be set together", prefix, prefix))
	}
	if requireMTLS && (t.CertFile == "" || t.KeyFile == "") {
		errs = append(errs, fmt.Errorf("%s requires cert_file and key_file for mTLS authentication", prefix))
	}
	return errs
}

// FederationOIDCConfig configures Backend API OIDC access-token verification.
type FederationOIDCConfig struct {
	Issuer           string              `yaml:"issuer"`
	JWKSURL          string              `yaml:"jwks_url"`
	Audience         string              `yaml:"audience"`
	AllowedClients   []string            `yaml:"allowed_clients"`
	RequiredScopes   []string            `yaml:"required_scopes"`
	AdminScopes      []string            `yaml:"admin_scopes"`
	RequiredACR      string              `yaml:"required_acr"`
	MaxTokenLifetime time.Duration       `yaml:"max_token_lifetime"`
	JWKSCacheTTL     time.Duration       `yaml:"jwks_cache_ttl"`
	Transport        PeerTransportConfig `yaml:"transport"`
}

// Enabled reports whether OIDC token verification is configured.
func (o FederationOIDCConfig) Enabled() bool {
	return o.Issuer != "" || o.JWKSURL != "" || o.Audience != ""
}

// FederationDelegationConfig configures Keycloak's execution-delegation SPI client.
type FederationDelegationConfig struct {
	Enabled           bool                `yaml:"enabled"`
	Issuer            string              `yaml:"issuer"`
	TokenURL          string              `yaml:"token_url"`
	JWKSURL           string              `yaml:"jwks_url"`
	ClientID          string              `yaml:"client_id"`
	ExpectedAudience  string              `yaml:"expected_audience"`
	ExpectedScope     string              `yaml:"expected_scope"`
	RequiredACR       string              `yaml:"required_acr"`
	RequiredSPIFFESAN string              `yaml:"required_spiffe_san"`
	Transport         PeerTransportConfig `yaml:"transport"`
}

// FederationOpenBaoConfig configures OpenBao native cert auth + KV v2 secret resolution.
type FederationOpenBaoConfig struct {
	Enabled        bool                `yaml:"enabled"`
	Address        string              `yaml:"address"`
	CertMount      string              `yaml:"cert_mount"`
	CertRole       string              `yaml:"cert_role"`
	KVMount        string              `yaml:"kv_mount"`
	KVPrefix       string              `yaml:"kv_prefix"`
	SecretKey      string              `yaml:"secret_key"`
	AllowedRefs    []string            `yaml:"allowed_refs"`
	PinnedVersions map[string]int      `yaml:"pinned_versions"`
	Transport      PeerTransportConfig `yaml:"transport"`
}

// FederationCoreConfig configures the booeluo-core HTTPS/mTLS client.
type FederationCoreConfig struct {
	Enabled   bool                `yaml:"enabled"`
	BaseURL   string              `yaml:"base_url"`
	Transport PeerTransportConfig `yaml:"transport"`
}

func validateHTTPSConfigURL(key, raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || !strings.EqualFold(u.Scheme, "https") || u.User != nil {
		return fmt.Errorf("%s must be a valid https URL without embedded credentials", key)
	}
	return nil
}

func (f FederationConfig) validate(role Role, api APIConfig) []error {
	var errs []error
	switch f.Mode {
	case "", string(federation.AuthModeStandalone), string(federation.AuthModeIntegrated):
	default:
		errs = append(errs, fmt.Errorf("federation.mode %q must be standalone or integrated", f.Mode))
	}

	if f.IsIntegrated() && role == RoleAPI {
		if len(api.Principals) > 0 {
			errs = append(errs, errors.New("federation.mode=integrated forbids static api.principals (no static admin bearer fallback)"))
		}
		if api.Session.Enabled {
			errs = append(errs, errors.New("federation.mode=integrated forbids legacy static-token api.session (Frontend BFF owns browser OIDC sessions)"))
		}
		if !f.OIDC.Enabled() {
			errs = append(errs, errors.New("federation.mode=integrated requires federation.oidc configuration"))
		}
	}

	if f.OIDC.Enabled() {
		if err := validateHTTPSConfigURL("federation.oidc.issuer", f.OIDC.Issuer); err != nil {
			errs = append(errs, err)
		}
		if err := validateHTTPSConfigURL("federation.oidc.jwks_url", f.OIDC.JWKSURL); err != nil {
			errs = append(errs, err)
		}
		if strings.TrimSpace(f.OIDC.Audience) == "" {
			errs = append(errs, errors.New("federation.oidc.audience is required when OIDC is enabled"))
		}
		if f.OIDC.Audience == federation.DefaultSubjectAudience {
			errs = append(errs, errors.New("federation.oidc.audience must be a Backend-specific audience, never Core-only 'core-api'"))
		}
		if f.OIDC.JWKSCacheTTL < 0 || f.OIDC.JWKSCacheTTL > federation.MaxJWKSCacheTTL {
			errs = append(errs, fmt.Errorf("federation.oidc.jwks_cache_ttl must be <= %s", federation.MaxJWKSCacheTTL))
		}
		if f.OIDC.MaxTokenLifetime < 0 || f.OIDC.MaxTokenLifetime > federation.MaxAPITokenLifetime {
			errs = append(errs, fmt.Errorf("federation.oidc.max_token_lifetime must be <= %s", federation.MaxAPITokenLifetime))
		}
		errs = append(errs, f.OIDC.Transport.validate("federation.oidc.transport", false)...)
	}

	if f.Delegation.Enabled {
		if err := validateHTTPSConfigURL("federation.delegation.issuer", f.Delegation.Issuer); err != nil {
			errs = append(errs, err)
		}
		if err := validateHTTPSConfigURL("federation.delegation.token_url", f.Delegation.TokenURL); err != nil {
			errs = append(errs, err)
		}
		if err := validateHTTPSConfigURL("federation.delegation.jwks_url", f.Delegation.JWKSURL); err != nil {
			errs = append(errs, err)
		}
		if strings.TrimSpace(f.Delegation.RequiredSPIFFESAN) == "" {
			errs = append(errs, errors.New("federation.delegation.required_spiffe_san is required"))
		}
		errs = append(errs, f.Delegation.Transport.validate("federation.delegation.transport", true)...)
	}

	if f.OpenBao.Enabled {
		if err := validateHTTPSConfigURL("federation.openbao.address", f.OpenBao.Address); err != nil {
			errs = append(errs, err)
		}
		if strings.TrimSpace(f.OpenBao.CertRole) == "" {
			errs = append(errs, errors.New("federation.openbao.cert_role is required"))
		}
		for ref, ver := range f.OpenBao.PinnedVersions {
			if _, err := federation.ParseCredentialRef(ref); err != nil {
				errs = append(errs, fmt.Errorf("federation.openbao.pinned_versions[%q]: %w", ref, err))
			}
			if ver < 1 {
				errs = append(errs, fmt.Errorf("federation.openbao.pinned_versions[%q] must be >= 1", ref))
			}
		}
		for _, ref := range f.OpenBao.AllowedRefs {
			if _, err := federation.ParseCredentialRef(ref); err != nil {
				errs = append(errs, fmt.Errorf("federation.openbao.allowed_refs %q: %w", ref, err))
			}
		}
		errs = append(errs, f.OpenBao.Transport.validate("federation.openbao.transport", true)...)
	}

	if f.Core.Enabled {
		if err := validateHTTPSConfigURL("federation.core.base_url", f.Core.BaseURL); err != nil {
			errs = append(errs, err)
		}
		errs = append(errs, f.Core.Transport.validate("federation.core.transport", false)...)
	}
	return errs
}

func federationEnv(f *FederationConfig) []envBinding {
	fedStr := func(dst *string) func(string) error {
		return func(v string) error { *dst = v; return nil }
	}
	fedBool := func(dst *bool) func(string) error {
		return func(v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return errors.New("must be true or false")
			}
			*dst = b
			return nil
		}
	}
	fedDur := func(dst *time.Duration) func(string) error {
		return func(v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return errors.New("must be a Go duration")
			}
			*dst = d
			return nil
		}
	}
	fedList := func(dst *[]string) func(string) error {
		return func(v string) error {
			var out []string
			for _, part := range strings.Split(v, ",") {
				if p := strings.TrimSpace(part); p != "" {
					out = append(out, p)
				}
			}
			*dst = out
			return nil
		}
	}
	return []envBinding{
		{"FEDERATION_MODE", fedStr(&f.Mode)},
		{"FEDERATION_OIDC_ISSUER", fedStr(&f.OIDC.Issuer)},
		{"FEDERATION_OIDC_JWKS_URL", fedStr(&f.OIDC.JWKSURL)},
		{"FEDERATION_OIDC_AUDIENCE", fedStr(&f.OIDC.Audience)},
		{"FEDERATION_OIDC_ALLOWED_CLIENTS", fedList(&f.OIDC.AllowedClients)},
		{"FEDERATION_OIDC_REQUIRED_SCOPES", fedList(&f.OIDC.RequiredScopes)},
		{"FEDERATION_OIDC_ADMIN_SCOPES", fedList(&f.OIDC.AdminScopes)},
		{"FEDERATION_OIDC_REQUIRED_ACR", fedStr(&f.OIDC.RequiredACR)},
		{"FEDERATION_OIDC_MAX_TOKEN_LIFETIME", fedDur(&f.OIDC.MaxTokenLifetime)},
		{"FEDERATION_OIDC_JWKS_CACHE_TTL", fedDur(&f.OIDC.JWKSCacheTTL)},
		{"FEDERATION_OIDC_TRANSPORT_MODE", fedStr(&f.OIDC.Transport.Mode)},
		{"FEDERATION_OIDC_PROXY_URL", fedStr(&f.OIDC.Transport.ProxyURL)},
		{"FEDERATION_OIDC_CA_FILE", fedStr(&f.OIDC.Transport.CAFile)},
		{"FEDERATION_OIDC_SERVER_NAME", fedStr(&f.OIDC.Transport.ServerName)},
		{"FEDERATION_DELEGATION_ENABLED", fedBool(&f.Delegation.Enabled)},
		{"FEDERATION_DELEGATION_ISSUER", fedStr(&f.Delegation.Issuer)},
		{"FEDERATION_DELEGATION_TOKEN_URL", fedStr(&f.Delegation.TokenURL)},
		{"FEDERATION_DELEGATION_JWKS_URL", fedStr(&f.Delegation.JWKSURL)},
		{"FEDERATION_DELEGATION_CLIENT_ID", fedStr(&f.Delegation.ClientID)},
		{"FEDERATION_DELEGATION_REQUIRED_SPIFFE_SAN", fedStr(&f.Delegation.RequiredSPIFFESAN)},
		{"FEDERATION_DELEGATION_TRANSPORT_MODE", fedStr(&f.Delegation.Transport.Mode)},
		{"FEDERATION_DELEGATION_PROXY_URL", fedStr(&f.Delegation.Transport.ProxyURL)},
		{"FEDERATION_DELEGATION_CA_FILE", fedStr(&f.Delegation.Transport.CAFile)},
		{"FEDERATION_DELEGATION_CERT_FILE", fedStr(&f.Delegation.Transport.CertFile)},
		{"FEDERATION_DELEGATION_KEY_FILE", fedStr(&f.Delegation.Transport.KeyFile)},
		{"FEDERATION_OPENBAO_ENABLED", fedBool(&f.OpenBao.Enabled)},
		{"FEDERATION_OPENBAO_ADDRESS", fedStr(&f.OpenBao.Address)},
		{"FEDERATION_OPENBAO_CERT_MOUNT", fedStr(&f.OpenBao.CertMount)},
		{"FEDERATION_OPENBAO_CERT_ROLE", fedStr(&f.OpenBao.CertRole)},
		{"FEDERATION_OPENBAO_KV_MOUNT", fedStr(&f.OpenBao.KVMount)},
		{"FEDERATION_OPENBAO_KV_PREFIX", fedStr(&f.OpenBao.KVPrefix)},
		{"FEDERATION_OPENBAO_SECRET_KEY", fedStr(&f.OpenBao.SecretKey)},
		{"FEDERATION_OPENBAO_ALLOWED_REFS", fedList(&f.OpenBao.AllowedRefs)},
		{"FEDERATION_OPENBAO_TRANSPORT_MODE", fedStr(&f.OpenBao.Transport.Mode)},
		{"FEDERATION_OPENBAO_PROXY_URL", fedStr(&f.OpenBao.Transport.ProxyURL)},
		{"FEDERATION_OPENBAO_CA_FILE", fedStr(&f.OpenBao.Transport.CAFile)},
		{"FEDERATION_OPENBAO_CERT_FILE", fedStr(&f.OpenBao.Transport.CertFile)},
		{"FEDERATION_OPENBAO_KEY_FILE", fedStr(&f.OpenBao.Transport.KeyFile)},
		{"FEDERATION_CORE_ENABLED", fedBool(&f.Core.Enabled)},
		{"FEDERATION_CORE_BASE_URL", fedStr(&f.Core.BaseURL)},
		{"FEDERATION_CORE_TRANSPORT_MODE", fedStr(&f.Core.Transport.Mode)},
		{"FEDERATION_CORE_PROXY_URL", fedStr(&f.Core.Transport.ProxyURL)},
		{"FEDERATION_CORE_CA_FILE", fedStr(&f.Core.Transport.CAFile)},
		{"FEDERATION_CORE_CERT_FILE", fedStr(&f.Core.Transport.CertFile)},
		{"FEDERATION_CORE_KEY_FILE", fedStr(&f.Core.Transport.KeyFile)},
		{"FEDERATION_CORE_SERVER_NAME", fedStr(&f.Core.Transport.ServerName)},
	}
}
