// Package providers is the reusable, safe HTTP plumbing for external AI
// providers plus the capability adapters (vision, embeddings, rerank) for
// the OpenRouter and OpenAI-compatible dialects (S2).
//
// Security properties of every Connection:
//   - The endpoint (base URL, dialect, paths, headers, TLS, proxy) is
//     administrator configuration only. Nothing in a request, a profile or
//     model output can change the destination; redirects are refused, so a
//     provider cannot bounce a request (with its Authorization header) to
//     another origin.
//   - The API key is read from a secret file at connection construction
//     and lives only in a secrets.Secret; it never appears in logs, errors
//     or records. Custom headers cannot override security headers.
//   - TLS verification is always on (custom CA, mTLS client certificate,
//     server name override); plain http is only accepted for loopback
//     endpoints (local mocks, local Ollama/vLLM) when explicitly allowed.
//   - Environment proxies are ignored; a proxy is used only when
//     configured.
//   - Request and response bodies are bounded; upstream error text only
//     reaches errors through jobs.SafeMessage after the key is redacted.
package providers

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Dialect is the request/response shape family of a connection.
type Dialect string

// Dialects.
const (
	// DialectOpenRouter is OpenRouter's OpenAI-shaped API plus its
	// provider routing object and usage.cost.
	DialectOpenRouter Dialect = "openrouter"
	// DialectOpenAICompatible is a plain OpenAI-shaped API (Groq, LiteLLM,
	// Ollama /v1, vLLM, OpenAI, custom). It sends no routing object.
	DialectOpenAICompatible Dialect = "openai_compatible"
	// DialectOllamaNative uses non-streaming /api/chat and /api/embed.
	DialectOllamaNative Dialect = "ollama_native"
)

// Targets are the named BYOP targets. A target only selects defaults
// (declared capabilities); it never implies a capability is verified.
var Targets = []string{"openrouter", "groq", "litellm", "ollama", "vllm", "openai", "custom"}

// Capability names a request class a connection may serve.
type Capability string

// Request capabilities.
const (
	CapVision         Capability = "vision"
	CapEmbeddingText  Capability = "embedding.text"
	CapEmbeddingImage Capability = "embedding.image"
	CapEmbeddingMixed Capability = "embedding.mixed"
	CapRerankText     Capability = "rerank.text"
)

var allCaps = []Capability{CapVision, CapEmbeddingText, CapEmbeddingImage, CapEmbeddingMixed, CapRerankText}

// defaultCaps are the capabilities a target is assumed to offer when the
// configuration does not declare them. They are a ceiling for local
// refusal (no request for an undeclared modality is ever sent), not a
// proof: live probes verify them.
var defaultCaps = map[string][]Capability{
	"openrouter": {CapVision, CapEmbeddingText, CapEmbeddingImage, CapEmbeddingMixed, CapRerankText},
	"groq":       {CapVision},
	"openai":     {CapVision, CapEmbeddingText},
	"ollama":     {CapVision, CapEmbeddingText},
	"litellm":    {},
	"vllm":       {},
	"custom":     {},
}

// Defaults and hard bounds.
const (
	DefaultConnectTimeout   = 10 * time.Second
	DefaultRequestTimeout   = 120 * time.Second
	DefaultMaxResponseBytes = 8 << 20
	DefaultMaxRequestBytes  = 12 << 20
	MaxResponseBytesLimit   = 64 << 20
	MaxRequestBytesLimit    = 32 << 20
	maxAPIKeyBytes          = 4 << 10
)

// TLSConfig configures server verification and the optional client
// certificate. Verification cannot be disabled.
type TLSConfig struct {
	CAFile     string `yaml:"ca_file"`
	CertFile   string `yaml:"cert_file"`
	KeyFile    string `yaml:"key_file"`
	ServerName string `yaml:"server_name"`
}

// Paths are endpoint paths relative to the base URL.
type Paths struct {
	Chat       string `yaml:"chat"`
	Embeddings string `yaml:"embeddings"`
	Rerank     string `yaml:"rerank"`
}

// Connection is an administrator-configured provider connection.
type Connection struct {
	Name    string  `yaml:"name"`
	Dialect Dialect `yaml:"dialect"`
	Target  string  `yaml:"target"`
	// BaseURL is e.g. https://openrouter.ai/api/v1 (no query, fragment
	// or credentials).
	BaseURL string `yaml:"base_url"`
	Paths   Paths  `yaml:"paths"`
	// APIKeyFile is the secret file holding the bearer/header key ("" for an
	// unauthenticated local endpoint).
	APIKeyFile string `yaml:"api_key_file"`
	// AuthMode selects how the API key is transmitted ("bearer", "api_key_header",
	// or "none"). Empty defaults to "bearer" when a key is present.
	AuthMode string `yaml:"auth_mode,omitempty"`
	// AuthHeaderName is the validated HTTP header name used when AuthMode is
	// "api_key_header". Forbidden for all other auth modes.
	AuthHeaderName string `yaml:"auth_header_name,omitempty"`
	// Headers are extra static headers (e.g. HTTP-Referer, X-Title). They
	// cannot override security-relevant headers.
	Headers map[string]string `yaml:"headers"`
	TLS     TLSConfig         `yaml:"tls"`
	// ProxyURL is an explicit http(s) proxy; environment proxies are
	// ignored.
	ProxyURL string `yaml:"proxy_url"`
	// AllowLoopbackHTTP permits http:// for loopback hosts only.
	AllowLoopbackHTTP bool          `yaml:"allow_loopback_http"`
	ConnectTimeout    time.Duration `yaml:"connect_timeout"`
	RequestTimeout    time.Duration `yaml:"request_timeout"`
	MaxRequestBytes   int64         `yaml:"max_request_bytes"`
	MaxResponseBytes  int64         `yaml:"max_response_bytes"`
	// Capabilities declares the request classes this connection may
	// serve (empty: the target's defaults).
	Capabilities []Capability `yaml:"capabilities"`
}

var (
	connNameRe   = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	headerNameRe = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
	// forbiddenHeaders are set by the client or are security relevant.
	forbiddenHeaders = map[string]bool{
		"authorization": true, "proxy-authorization": true, "host": true, "content-type": true,
		"content-length": true, "transfer-encoding": true, "cookie": true, "connection": true,
		"accept-encoding": true, "te": true, "upgrade": true, "x-forwarded-for": true,
		"x-forwarded-host": true, "x-forwarded-proto": true, "forwarded": true, "x-real-ip": true,
	}
)

// withDefaults fills zero values.
func (c Connection) withDefaults() Connection {
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.MaxResponseBytes == 0 {
		c.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if c.MaxRequestBytes == 0 {
		c.MaxRequestBytes = DefaultMaxRequestBytes
	}
	if c.Dialect==DialectOllamaNative {
		if c.Paths.Chat==""{c.Paths.Chat="api/chat"}
		if c.Paths.Embeddings==""{c.Paths.Embeddings="api/embed"}
	}
	if c.Paths.Chat == "" {
		c.Paths.Chat = "chat/completions"
	}
	if c.Paths.Embeddings == "" {
		c.Paths.Embeddings = "embeddings"
	}
	if c.Paths.Rerank == "" {
		c.Paths.Rerank = "rerank"
	}
	if c.Capabilities == nil {
		c.Capabilities = append([]Capability(nil), defaultCaps[c.Target]...)
	}
	return c
}

// Validate checks the connection (with defaults applied) for sending
// requests: a non-loopback endpoint needs an api_key_file.
func (c Connection) Validate() error { return c.validate(true) }

// validate checks the connection; sending=false skips the credential
// requirement (plan-only clients never send).
func (c Connection) validate(sending bool) error {
	if errs := c.problems(sending); len(errs) > 0 {
		return fmt.Errorf("provider connection %q: %w", c.Name, errors.Join(errs...))
	}
	return nil
}

// problems lists every violation of the connection (see validate). The
// version-2 registry reports them under the connection's YAML path.
func (c Connection) problems(sending bool) []error {
	c = c.withDefaults()
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if !connNameRe.MatchString(c.Name) {
		bad("name must match %s", connNameRe)
	}
	switch c.Dialect {
	case DialectOpenRouter:
		if c.Target != "openrouter" {
			bad("dialect openrouter requires target openrouter")
		}
	case DialectOllamaNative:
		if c.Target!="ollama"{bad("ollama_native requires target ollama")}
		if c.Paths.Chat!="api/chat"||c.Paths.Embeddings!="api/embed"{bad("ollama_native requires the native chat/embed paths")}
		if u,e:=url.Parse(c.BaseURL);e==nil{last:=path.Base(strings.TrimSuffix(u.Path,"/"));if last=="api"||isVersionSegment(last){bad("ollama_native base_url must omit /api and /v1 suffixes")}}
	case DialectOpenAICompatible:
		if c.Target == "openrouter" {
			bad("target openrouter must use dialect openrouter (routing restrictions)")
		}
	default:
		bad("unknown dialect %q", c.Dialect)
	}
	if !oneOfStr(c.Target, Targets) {
		bad("unknown target %q", c.Target)
	}
	if u, err := c.baseURL(); err != nil {
		errs = append(errs, err)
	} else if sending && c.APIKeyFile == "" && !isLoopbackHost(u.Hostname()) {
		// An unauthenticated request to a remote endpoint is never sent:
		// it can only fail (401) after leaking the request body upstream.
		bad("api_key_file is required for a non-loopback endpoint (only loopback endpoints may be unauthenticated)")
	}
	for name, p := range map[string]string{"chat": c.Paths.Chat, "embeddings": c.Paths.Embeddings, "rerank": c.Paths.Rerank} {
		if err := validRelPath(p); err != nil {
			bad("paths.%s: %v", name, err)
		}
	}
	for k, v := range c.Headers {
		if !headerNameRe.MatchString(k) || forbiddenHeaders[strings.ToLower(k)] ||
			strings.HasPrefix(strings.ToLower(k), "proxy-") {
			bad("header %q is not allowed", k)
		}
		if len(v) > 256 || strings.ContainsAny(v, "\r\n\x00") {
			bad("header %q value is invalid", k)
		}
	}
	switch c.AuthMode {
	case "", "bearer":
		if c.AuthHeaderName != "" {
			bad("auth_header_name is only allowed when auth_mode is api_key_header")
		}
	case "none":
		if c.AuthHeaderName != "" {
			bad("auth_header_name is not allowed when auth_mode is none")
		}
	case "api_key_header":
		if err := federation.ValidateAuthHeaderName(c.AuthHeaderName); err != nil {
			bad("%v", err)
		}
		if u, err := c.baseURL(); err == nil && !strings.EqualFold(u.Scheme, "https") {
			bad("api_key_header requires an https base_url")
		}
		for k := range c.Headers {
			if strings.EqualFold(k, c.AuthHeaderName) {
				bad("auth_header_name %q collides with static header %q", c.AuthHeaderName, k)
			}
		}
	default:
		bad("unsupported auth_mode %q", c.AuthMode)
	}
	if c.ProxyURL != "" {
		u, err := url.Parse(c.ProxyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			bad("proxy_url must be an http(s) URL without credentials")
		}
	}
	if (c.TLS.CertFile == "") != (c.TLS.KeyFile == "") {
		bad("tls cert_file and key_file go together")
	}
	if c.ConnectTimeout < 0 || c.RequestTimeout <= 0 || c.RequestTimeout > 10*time.Minute {
		bad("timeouts out of range")
	}
	if c.MaxResponseBytes < 1024 || c.MaxResponseBytes > MaxResponseBytesLimit {
		bad("max_response_bytes out of range")
	}
	if c.MaxRequestBytes < 1024 || c.MaxRequestBytes > MaxRequestBytesLimit {
		bad("max_request_bytes out of range")
	}
	for _, cp := range c.Capabilities {
		if c.Dialect==DialectOllamaNative&&cp!=CapVision&&cp!=CapEmbeddingText{bad("ollama_native does not implement capability %q",cp)}
		if !oneOfCap(cp, allCaps) {
			bad("unknown capability %q", cp)
		}
	}
	return errs
}

// Supports reports whether the connection declares capability cp.
func (c Connection) Supports(cp Capability) bool {
	return oneOfCap(cp, c.withDefaults().Capabilities)
}

func (c Connection) baseURL() (*url.URL, error) {
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Host == "" || u.Opaque != "" {
		return nil, errors.New("base_url must be an absolute URL")
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return nil, errors.New("base_url must not carry credentials, a query or a fragment")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !c.AllowLoopbackHTTP || !isLoopbackHost(u.Hostname()) {
			return nil, errors.New("base_url must use https (http only for loopback with allow_loopback_http)")
		}
	default:
		return nil, errors.New("base_url scheme must be https")
	}
	return u, nil
}

// endpoint joins the base URL and a relative path without duplicating a
// version segment ("/v1" + "v1/embeddings" is rejected by validRelPath,
// "/api/v1" + "embeddings" gives "/api/v1/embeddings").
func (c Connection) endpoint(rel string) (string, error) {
	u, err := c.baseURL()
	if err != nil {
		return "", err
	}
	if err := validRelPath(rel); err != nil {
		return "", err
	}
	base := strings.TrimSuffix(u.Path, "/")
	if last := path.Base(base); isVersionSegment(last) && isVersionSegment(strings.SplitN(rel, "/", 2)[0]) {
		return "", errors.New("endpoint path duplicates the base URL's version segment")
	}
	out := *u
	out.Path = base + "/" + rel
	out.RawPath = ""
	return out.String(), nil
}

func validRelPath(p string) error {
	if p == "" || strings.HasPrefix(p, "/") || strings.Contains(p, "://") || strings.ContainsAny(p, "?#\\% ") {
		return errors.New("must be a relative path without query or scheme")
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return errors.New("must not contain empty, . or .. segments")
		}
	}
	return nil
}

func isVersionSegment(s string) bool {
	return len(s) >= 2 && s[0] == 'v' && strings.Trim(s[1:], "0123456789") == ""
}

func isLoopbackHost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// readAPIKey reads the bearer key from its secret file (bounded, single
// line). It returns an empty secret when no file is configured.
func (c Connection) readAPIKey() (secrets.Secret, error) {
	if c.APIKeyFile == "" {
		return secrets.Secret{}, nil
	}
	raw, err := secrets.ReadFileLimited(c.APIKeyFile, maxAPIKeyBytes)
	if err != nil {
		// The error names the file setting, never its content.
		return secrets.Secret{}, fmt.Errorf("provider connection %q: read api_key_file: %w", c.Name, err)
	}
	v, err := secrets.Normalize(raw, secrets.ModeLine)
	if err != nil || v == "" {
		return secrets.Secret{}, fmt.Errorf("provider connection %q: api_key_file must hold one non-empty line", c.Name)
	}
	return secrets.New(v), nil
}

// httpClient builds the pinned HTTP client: TLS verification, optional
// CA/mTLS, explicit proxy only, no redirects, bounded timeouts.
func (c Connection) httpClient() (*http.Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: c.TLS.ServerName}
	if c.TLS.CAFile != "" {
		pem, err := secrets.ReadFileLimited(c.TLS.CAFile, secrets.MaxPEMBytes)
		if err != nil {
			return nil, fmt.Errorf("provider connection %q: read tls ca_file: %w", c.Name, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("provider connection %q: tls ca_file holds no certificate", c.Name)
		}
		tlsCfg.RootCAs = pool
	}
	if c.TLS.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(c.TLS.CertFile, c.TLS.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("provider connection %q: load tls client certificate failed", c.Name)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	var proxy func(*http.Request) (*url.URL, error)
	if c.ProxyURL != "" {
		pu, err := url.Parse(c.ProxyURL)
		if err != nil {
			return nil, err
		}
		proxy = http.ProxyURL(pu)
	}
	dialer := &net.Dialer{Timeout: c.ConnectTimeout, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                  proxy,
		DialContext:            dialer.DialContext,
		TLSClientConfig:        tlsCfg,
		TLSHandshakeTimeout:    c.ConnectTimeout,
		ResponseHeaderTimeout:  c.RequestTimeout,
		MaxIdleConns:           8,
		MaxIdleConnsPerHost:    4,
		IdleConnTimeout:        90 * time.Second,
		ForceAttemptHTTP2:      true,
		MaxResponseHeaderBytes: 64 << 10,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   c.RequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errRedirect
		},
	}, nil
}

var errRedirect = errors.New("provider redirect refused")

func oneOfStr(s string, set []string) bool {
	for _, v := range set {
		if v == s {
			return true
		}
	}
	return false
}

func oneOfCap(c Capability, set []Capability) bool {
	for _, v := range set {
		if v == c {
			return true
		}
	}
	return false
}
