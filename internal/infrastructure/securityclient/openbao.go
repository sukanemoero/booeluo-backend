package securityclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

const maxOpenBaoResponseBytes = 64 << 10

var safeVaultSegmentRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,96}(/[a-zA-Z0-9_-]{1,96})*$`)

// OpenBaoConfig configures OpenBao 2.7.4 native certificate authentication and
// scoped, version-pinned KV v2 secret resolution.
type OpenBaoConfig struct {
	Address   string
	CertMount string // default "cert"
	CertRole  string // required exact OpenBao cert auth role
	KVMount   string // default "secret"
	KVPrefix  string // optional safe path prefix under KVMount, e.g. "providers"
	SecretKey string // KV v2 data field holding provider API key (default "api_key")
	// AllowedRefs optionally restricts which opaque security:<name> refs this
	// Backend process is permitted to request. Empty allows any valid ref that
	// OpenBao's role policy authorizes.
	AllowedRefs []string
	// PinnedVersions optionally maps opaque credential_ref -> pinned KV v2
	// version when the upstream Core snapshot does not yet carry an explicit
	// version number (pending peer contract: credential-reference version mapping).
	PinnedVersions map[string]int
	Transport      peertls.Config
	Now            func() time.Time
}

// Validate checks static OpenBao configuration invariants.
func (c OpenBaoConfig) Validate() error {
	if _, err := peertls.ValidateHTTPSURL(c.Address); err != nil {
		return fmt.Errorf("securityclient: openbao address: %w", err)
	}
	if strings.TrimSpace(c.CertRole) == "" {
		return errors.New("securityclient: openbao cert_role is required")
	}
	if c.CertMount != "" && !safeVaultSegmentRe.MatchString(c.CertMount) {
		return fmt.Errorf("securityclient: invalid openbao cert_mount %q", c.CertMount)
	}
	if c.KVMount != "" && !safeVaultSegmentRe.MatchString(c.KVMount) {
		return fmt.Errorf("securityclient: invalid openbao kv_mount %q", c.KVMount)
	}
	if c.KVPrefix != "" && !safeVaultSegmentRe.MatchString(c.KVPrefix) {
		return fmt.Errorf("securityclient: invalid openbao kv_prefix %q", c.KVPrefix)
	}
	if c.Transport.CertFile == "" || c.Transport.KeyFile == "" {
		return errors.New("securityclient: openbao native cert auth requires cert_file and key_file")
	}
	for ref, ver := range c.PinnedVersions {
		if _, err := federation.ParseCredentialRef(ref); err != nil {
			return fmt.Errorf("securityclient: openbao pinned_versions[%q]: %w", ref, err)
		}
		if ver < 1 {
			return fmt.Errorf("securityclient: openbao pinned_versions[%q] must be >= 1", ref)
		}
	}
	for _, ref := range c.AllowedRefs {
		if _, err := federation.ParseCredentialRef(ref); err != nil {
			return fmt.Errorf("securityclient: openbao allowed_refs %q: %w", ref, err)
		}
	}
	return c.Transport.Validate()
}

// OpenBaoClient resolves ONLY authorized, version-pinned provider secrets via
// OpenBao native certificate authentication and KV v2. It intentionally omits
// listing, writing, or arbitrary path lookup methods.
type OpenBaoClient struct {
	cfg      OpenBaoConfig
	baseURL  string
	client   *http.Client
	reloader *peertls.Reloader
	now      func() time.Time

	mu      sync.Mutex
	token   secrets.Secret
	expires time.Time
}

// NewOpenBaoClient constructs a hardened mTLS OpenBao credential resolver.
func NewOpenBaoClient(cfg OpenBaoConfig) (*OpenBaoClient, error) {
	if cfg.CertMount == "" {
		cfg.CertMount = "cert"
	}
	if cfg.KVMount == "" {
		cfg.KVMount = "secret"
	}
	if cfg.SecretKey == "" {
		cfg.SecretKey = "api_key"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	client, reloader, err := peertls.NewHTTPClient(cfg.Address, cfg.Transport)
	if err != nil {
		return nil, err
	}
	return &OpenBaoClient{
		cfg:      cfg,
		baseURL:  strings.TrimRight(cfg.Address, "/"),
		client:   client,
		reloader: reloader,
		now:      cfg.Now,
	}, nil
}

type certLoginResponse struct {
	Auth struct {
		ClientToken   string `json:"client_token"`
		LeaseDuration int64  `json:"lease_duration"`
		Renewable     bool   `json:"renewable"`
	} `json:"auth"`
}

type kvV2Response struct {
	Data struct {
		Data     map[string]any `json:"data"`
		Metadata struct {
			Version      int    `json:"version"`
			Destroyed    bool   `json:"destroyed"`
			DeletionTime string `json:"deletion_time"`
		} `json:"metadata"`
	} `json:"data"`
}

func (c *OpenBaoClient) ensureToken(ctx context.Context, forceRefresh bool) (secrets.Secret, error) {
	c.mu.Lock()
	if !forceRefresh && !c.token.Empty() && c.now().Before(c.expires) {
		tok := c.token
		c.mu.Unlock()
		return tok, nil
	}
	c.mu.Unlock()

	payload, err := json.Marshal(map[string]string{"name": c.cfg.CertRole})
	if err != nil {
		return secrets.Secret{}, err
	}
	endpoint := fmt.Sprintf("%s/v1/auth/%s/login", c.baseURL, c.cfg.CertMount)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return secrets.Secret{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return secrets.Secret{}, fmt.Errorf("%w: openbao cert auth unreachable", federation.ErrSecurityUnavailable)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoResponseBytes+1))
	if err != nil {
		return secrets.Secret{}, fmt.Errorf("%w: read openbao auth response", federation.ErrSecurityUnavailable)
	}
	if len(body) > maxOpenBaoResponseBytes {
		return secrets.Secret{}, fmt.Errorf("%w: openbao auth response oversized", federation.ErrSecurityUnavailable)
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusForbidden, http.StatusUnauthorized:
		return secrets.Secret{}, fmt.Errorf("%w: openbao cert auth denied (HTTP %d)", federation.ErrSecretDenied, resp.StatusCode)
	case http.StatusBadRequest:
		lower := strings.ToLower(string(body))
		if strings.Contains(lower, "invalid") || strings.Contains(lower, "denied") ||
			strings.Contains(lower, "certificate") || strings.Contains(lower, "role") ||
			strings.Contains(lower, "not authorized") || strings.Contains(lower, "matching") {
			return secrets.Secret{}, fmt.Errorf("%w: openbao cert auth denied (HTTP 400)", federation.ErrSecretDenied)
		}
		return secrets.Secret{}, fmt.Errorf("%w: openbao cert auth HTTP 400", federation.ErrSecurityUnavailable)
	default:
		return secrets.Secret{}, fmt.Errorf("%w: openbao cert auth HTTP %d", federation.ErrSecurityUnavailable, resp.StatusCode)
	}

	var login certLoginResponse
	if err := json.Unmarshal(body, &login); err != nil || strings.TrimSpace(login.Auth.ClientToken) == "" {
		return secrets.Secret{}, fmt.Errorf("%w: malformed openbao auth response", federation.ErrSecurityUnavailable)
	}
	ttl := time.Duration(login.Auth.LeaseDuration) * time.Second
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	// Refresh proactively at half lease lifetime (minimum 5s).
	cacheFor := max(5*time.Second, ttl/2)
	tok := secrets.New(login.Auth.ClientToken)

	c.mu.Lock()
	c.token = tok
	c.expires = c.now().Add(cacheFor)
	c.mu.Unlock()
	return tok, nil
}

func (c *OpenBaoClient) invalidateToken(tok secrets.Secret) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.token.Empty() && c.token.Reveal() == tok.Reveal() {
		c.token = secrets.Secret{}
		c.expires = time.Time{}
	}
}

// ResolvePinned fetches one exact pinned KV v2 version of an authorized opaque
// credential reference ("security:<name>"). Secret bytes are wrapped in
// secrets.Secret and never logged or placed in errors.
func (c *OpenBaoClient) ResolvePinned(ctx context.Context, ref string, pinnedVersion int) (federation.SecretMaterial, error) {
	name, err := federation.ParseCredentialRef(ref)
	if err != nil {
		return federation.SecretMaterial{}, err
	}
	if len(c.cfg.AllowedRefs) > 0 && !slices.Contains(c.cfg.AllowedRefs, ref) {
		return federation.SecretMaterial{}, fmt.Errorf("%w: credential reference not in workload allowlist", federation.ErrSecretDenied)
	}
	if pinnedVersion <= 0 {
		if v, ok := c.cfg.PinnedVersions[ref]; ok && v > 0 {
			pinnedVersion = v
		} else {
			return federation.SecretMaterial{}, fmt.Errorf("%w: exact KV v2 version pin is required for %q", federation.ErrSecretVersionMissing, ref)
		}
	}

	secretPath := name
	if c.cfg.KVPrefix != "" {
		secretPath = c.cfg.KVPrefix + "/" + name
	}
	endpoint := fmt.Sprintf("%s/v1/%s/data/%s?version=%s",
		c.baseURL, c.cfg.KVMount, secretPath, url.QueryEscape(strconv.Itoa(pinnedVersion)))

	for attempt := 0; attempt < 2; attempt++ {
		tok, err := c.ensureToken(ctx, attempt > 0)
		if err != nil {
			return federation.SecretMaterial{}, err
		}
		mat, retryAuth, err := c.fetchVersion(ctx, endpoint, ref, pinnedVersion, tok)
		if err == nil {
			return mat, nil
		}
		if retryAuth && attempt == 0 {
			c.invalidateToken(tok)
			continue
		}
		return federation.SecretMaterial{}, err
	}
	return federation.SecretMaterial{}, federation.ErrSecretDenied
}

func (c *OpenBaoClient) fetchVersion(ctx context.Context, endpoint, ref string, wantVersion int, tok secrets.Secret) (federation.SecretMaterial, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return federation.SecretMaterial{}, false, err
	}
	req.Header.Set("X-Vault-Token", tok.Reveal())
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: openbao secret read failed", federation.ErrSecurityUnavailable)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoResponseBytes+1))
	if err != nil {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: read openbao secret response", federation.ErrSecurityUnavailable)
	}
	if len(body) > maxOpenBaoResponseBytes {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: openbao secret response oversized", federation.ErrSecurityUnavailable)
	}

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusForbidden:
		// Could be an expired/revoked Vault token (worth one cert re-login) or
		// a policy denial on this specific path.
		return federation.SecretMaterial{}, true, fmt.Errorf("%w: openbao denied access to pinned secret", federation.ErrSecretDenied)
	case http.StatusNotFound:
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: secret or pinned version %d not found", federation.ErrSecretVersionMissing, wantVersion)
	case http.StatusServiceUnavailable:
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: openbao sealed or unavailable", federation.ErrSecurityUnavailable)
	default:
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: openbao HTTP %d", federation.ErrSecurityUnavailable, resp.StatusCode)
	}

	var parsed kvV2Response
	if err := json.Unmarshal(body, &parsed); err != nil {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: decode kv v2 response", federation.ErrSecurityUnavailable)
	}
	meta := parsed.Data.Metadata
	if meta.Destroyed || strings.TrimSpace(meta.DeletionTime) != "" {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: pinned version %d is deleted or destroyed", federation.ErrSecretVersionMissing, wantVersion)
	}
	if meta.Version != wantVersion {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: openbao returned version %d, want pinned version %d", federation.ErrSecretVersionMissing, meta.Version, wantVersion)
	}
	var apiKey string
	if rawVal, ok := parsed.Data.Data[c.cfg.SecretKey]; ok {
		strVal, ok := rawVal.(string)
		if !ok || strings.TrimSpace(strVal) == "" {
			return federation.SecretMaterial{}, false, fmt.Errorf("%w: secret value empty in pinned version %d", federation.ErrSecretVersionMissing, wantVersion)
		}
		apiKey = strVal
	}
	var customCA, clientCert, clientKey string
	if v, ok := parsed.Data.Data["custom_ca_pem"].(string); ok && strings.TrimSpace(v) != "" {
		customCA = v
	}
	if v, ok := parsed.Data.Data["client_cert_pem"].(string); ok && strings.TrimSpace(v) != "" {
		clientCert = v
	}
	if v, ok := parsed.Data.Data["client_key_pem"].(string); ok && strings.TrimSpace(v) != "" {
		clientKey = v
	}
	if (clientCert != "") != (clientKey != "") {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: partial mTLS keypair in pinned version %d", federation.ErrSecretVersionMissing, wantVersion)
	}
	if apiKey == "" && customCA == "" && clientCert == "" {
		return federation.SecretMaterial{}, false, fmt.Errorf("%w: secret key field %q missing in pinned version %d", federation.ErrSecretVersionMissing, c.cfg.SecretKey, wantVersion)
	}

	mat := federation.SecretMaterial{
		Ref:     ref,
		Version: meta.Version,
	}
	if apiKey != "" {
		mat.Value = secrets.New(apiKey)
	}
	if customCA != "" {
		mat.CustomCAPEM = secrets.New(customCA)
	}
	if clientCert != "" {
		mat.ClientCertPEM = secrets.New(clientCert)
		mat.ClientKeyPEM = secrets.New(clientKey)
	}
	return mat, false, nil
}

// CheckReadiness checks OpenBao /v1/sys/health (HTTP 200 = initialized & unsealed).
func (c *OpenBaoClient) CheckReadiness(ctx context.Context) error {
	if _, err := c.reloader.ClientIdentity(); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/sys/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: openbao health check failed", federation.ErrSecurityUnavailable)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: openbao not ready/unsealed (HTTP %d)", federation.ErrSecurityUnavailable, resp.StatusCode)
	}
	return nil
}

// SecretMetadata holds non-secret KV v2 version metadata returned to management APIs.
type SecretMetadata struct {
	Ref            string `json:"credential_ref"`
	CurrentVersion int    `json:"current_version"`
	CreatedTime    string `json:"created_time,omitempty"`
	UpdatedTime    string `json:"updated_time,omitempty"`
	Versions       []struct {
		Version     int    `json:"version"`
		CreatedTime string `json:"created_time,omitempty"`
		Destroyed   bool   `json:"destroyed"`
		Deleted     bool   `json:"deleted"`
	} `json:"versions"`
}

func (c *OpenBaoClient) secretPathFor(name string) string {
	if c.cfg.KVPrefix != "" {
		return c.cfg.KVPrefix + "/" + name
	}
	return name
}

// WriteSecret creates a new KV v2 version under the configured prefix (write-only).
// Returns the new version number and never returns secret bytes.
func (c *OpenBaoClient) WriteSecret(ctx context.Context, name string, data map[string]any) (int, error) {
	return c.WriteSecretCAS(ctx, name, data, nil)
}

// WriteSecretCAS creates a new KV v2 version with optional check-and-set version
// fencing (cas != nil). Returns federation.ErrCredentialVersionConflict on CAS mismatch.
func (c *OpenBaoClient) WriteSecretCAS(ctx context.Context, name string, data map[string]any, cas *int) (int, error) {
	if !safeVaultSegmentRe.MatchString(name) || strings.Contains(name, "/") {
		return 0, fmt.Errorf("%w: invalid credential name", federation.ErrSecretDenied)
	}
	if len(data) == 0 {
		return 0, errors.New("securityclient: secret payload must not be empty")
	}
	endpoint := fmt.Sprintf("%s/v1/%s/data/%s", c.baseURL, c.cfg.KVMount, c.secretPathFor(name))
	payload := map[string]any{"data": data}
	if cas != nil {
		if *cas < 0 {
			return 0, errors.New("securityclient: cas version must be >= 0")
		}
		payload["options"] = map[string]any{"cas": *cas}
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := c.ensureToken(ctx, attempt > 0)
		if err != nil {
			return 0, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return 0, err
		}
		req.Header.Set("X-Vault-Token", tok.Reveal())
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")

		resp, err := c.client.Do(req)
		if err != nil {
			return 0, fmt.Errorf("%w: openbao secret write failed", federation.ErrSecurityUnavailable)
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoResponseBytes))
		resp.Body.Close()

		if resp.StatusCode == http.StatusForbidden && attempt == 0 {
			c.invalidateToken(tok)
			continue
		}
		if resp.StatusCode == http.StatusForbidden {
			return 0, fmt.Errorf("%w: openbao denied secret write", federation.ErrSecretDenied)
		}
		if resp.StatusCode == http.StatusBadRequest && cas != nil && strings.Contains(strings.ToLower(string(raw)), "check-and-set") {
			return 0, fmt.Errorf("%w: openbao check-and-set mismatch", federation.ErrCredentialVersionConflict)
		}
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("%w: openbao write HTTP %d", federation.ErrSecurityUnavailable, resp.StatusCode)
		}
		var out struct {
			Data struct {
				Version int `json:"version"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &out); err != nil || out.Data.Version < 1 {
			return 0, fmt.Errorf("%w: malformed openbao write response", federation.ErrSecurityUnavailable)
		}
		return out.Data.Version, nil
	}
	return 0, federation.ErrSecretDenied
}

// OpenBaoWriter restricts an OpenBaoClient to write-only, metadata, and destroy
// methods so management/API surfaces cannot invoke ResolvePinned.
type OpenBaoWriter struct {
	inner *OpenBaoClient
}

func NewOpenBaoWriter(c *OpenBaoClient) *OpenBaoWriter {
	if c == nil {
		return nil
	}
	return &OpenBaoWriter{inner: c}
}

func (w *OpenBaoWriter) WriteSecret(ctx context.Context, name string, data map[string]any) (int, error) {
	return w.inner.WriteSecret(ctx, name, data)
}

func (w *OpenBaoWriter) WriteSecretCAS(ctx context.Context, name string, data map[string]any, cas *int) (int, error) {
	return w.inner.WriteSecretCAS(ctx, name, data, cas)
}

func (w *OpenBaoWriter) ReadMetadata(ctx context.Context, name string) (SecretMetadata, error) {
	return w.inner.ReadMetadata(ctx, name)
}

func (w *OpenBaoWriter) DestroyVersion(ctx context.Context, name string, version int) error {
	return w.inner.DestroyVersion(ctx, name, version)
}

// ReadMetadata fetches non-secret KV v2 metadata (versions/timestamps/destroyed state).
func (c *OpenBaoClient) ReadMetadata(ctx context.Context, name string) (SecretMetadata, error) {
	if !safeVaultSegmentRe.MatchString(name) || strings.Contains(name, "/") {
		return SecretMetadata{}, fmt.Errorf("%w: invalid credential name", federation.ErrSecretDenied)
	}
	endpoint := fmt.Sprintf("%s/v1/%s/metadata/%s", c.baseURL, c.cfg.KVMount, c.secretPathFor(name))
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := c.ensureToken(ctx, attempt > 0)
		if err != nil {
			return SecretMetadata{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return SecretMetadata{}, err
		}
		req.Header.Set("X-Vault-Token", tok.Reveal())
		req.Header.Set("Accept", "application/json")

		resp, err := c.client.Do(req)
		if err != nil {
			return SecretMetadata{}, fmt.Errorf("%w: openbao metadata read failed", federation.ErrSecurityUnavailable)
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoResponseBytes))
		resp.Body.Close()

		if resp.StatusCode == http.StatusForbidden && attempt == 0 {
			c.invalidateToken(tok)
			continue
		}
		if resp.StatusCode == http.StatusNotFound {
			return SecretMetadata{}, federation.ErrSecretVersionMissing
		}
		if resp.StatusCode == http.StatusForbidden {
			return SecretMetadata{}, federation.ErrSecretDenied
		}
		if resp.StatusCode != http.StatusOK {
			return SecretMetadata{}, fmt.Errorf("%w: openbao metadata HTTP %d", federation.ErrSecurityUnavailable, resp.StatusCode)
		}
		var parsed struct {
			Data struct {
				CurrentVersion int    `json:"current_version"`
				CreatedTime    string `json:"created_time"`
				UpdatedTime    string `json:"updated_time"`
				Versions       map[string]struct {
					CreatedTime  string `json:"created_time"`
					Destroyed    bool   `json:"destroyed"`
					DeletionTime string `json:"deletion_time"`
				} `json:"versions"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return SecretMetadata{}, fmt.Errorf("%w: decode openbao metadata", federation.ErrSecurityUnavailable)
		}
		meta := SecretMetadata{
			Ref:            "security:" + name,
			CurrentVersion: parsed.Data.CurrentVersion,
			CreatedTime:    parsed.Data.CreatedTime,
			UpdatedTime:    parsed.Data.UpdatedTime,
		}
		for k, v := range parsed.Data.Versions {
			ver, err := strconv.Atoi(k)
			if err != nil {
				continue
			}
			meta.Versions = append(meta.Versions, struct {
				Version     int    `json:"version"`
				CreatedTime string `json:"created_time,omitempty"`
				Destroyed   bool   `json:"destroyed"`
				Deleted     bool   `json:"deleted"`
			}{
				Version:     ver,
				CreatedTime: v.CreatedTime,
				Destroyed:   v.Destroyed,
				Deleted:     strings.TrimSpace(v.DeletionTime) != "",
			})
		}
		return meta, nil
	}
	return SecretMetadata{}, federation.ErrSecretDenied
}

// DestroyVersion permanently destroys a specific KV v2 version in OpenBao.
func (c *OpenBaoClient) DestroyVersion(ctx context.Context, name string, version int) error {
	if !safeVaultSegmentRe.MatchString(name) || strings.Contains(name, "/") {
		return fmt.Errorf("%w: invalid credential name", federation.ErrSecretDenied)
	}
	if version < 1 {
		return errors.New("securityclient: version must be >= 1")
	}
	endpoint := fmt.Sprintf("%s/v1/%s/destroy/%s", c.baseURL, c.cfg.KVMount, c.secretPathFor(name))
	bodyBytes, err := json.Marshal(map[string]any{"versions": []int{version}})
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := c.ensureToken(ctx, attempt > 0)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return err
		}
		req.Header.Set("X-Vault-Token", tok.Reveal())
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.client.Do(req)
		if err != nil {
			return fmt.Errorf("%w: openbao destroy failed", federation.ErrSecurityUnavailable)
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		if resp.StatusCode == http.StatusForbidden && attempt == 0 {
			c.invalidateToken(tok)
			continue
		}
		if resp.StatusCode == http.StatusForbidden {
			return federation.ErrSecretDenied
		}
		if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
			return fmt.Errorf("%w: openbao destroy HTTP %d", federation.ErrSecurityUnavailable, resp.StatusCode)
		}
		return nil
	}
	return federation.ErrSecretDenied
}
