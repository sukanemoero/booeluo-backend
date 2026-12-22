// Package peertls provides strict, reloadable HTTPS/mTLS and explicit-proxy
// HTTP transports for Backend-to-Security and Backend-to-Core communication.
//
// Security invariants:
//   - Plaintext http:// target endpoints are unconditionally rejected.
//   - Certificate verification is never disabled (no InsecureSkipVerify).
//   - CA trust bundles and workload client certificates are reloaded from disk
//     when modified so live leaf/CA rotation works on fresh handshakes without
//     restarting Backend processes.
//   - Explicit proxy mode (TransportModeExplicitProxy) routes all traffic
//     strictly through the configured proxy URL and fails closed if the proxy
//     is unreachable; there is never an automatic direct fallback.
package peertls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

// Config configures a peer HTTPS client transport.
type Config struct {
	// Mode is native_tls (default) or explicit_proxy.
	Mode federation.TransportMode
	// ProxyURL is required when Mode == explicit_proxy and forbidden otherwise.
	ProxyURL string
	// CAFile is the PEM CA bundle used to verify the peer server certificate.
	// Required for private/mTLS peers (never falls back to insecure skip verify).
	CAFile string
	// CertFile and KeyFile are the workload mTLS client certificate and key.
	// Optional for server-TLS-only endpoints; required for mTLS endpoints.
	CertFile string
	KeyFile  string
	// ServerName optionally pins the TLS SNI / verification hostname.
	ServerName string
	// RequiredSPIFFESAN, when set, verifies that the loaded client certificate
	// carries this exact single SPIFFE URI SAN before sending it.
	RequiredSPIFFESAN string
	// Timeouts and pool bounds.
	DialTimeout           time.Duration
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration
	IdleConnTimeout       time.Duration
	MaxIdleConns          int
	MaxConnsPerHost       int
	// Now optionally overrides time.Now for certificate verification tests.
	Now func() time.Time
}

// Validate checks static transport invariants before constructing a client.
func (c Config) Validate() error {
	mode := c.Mode
	if mode == "" {
		mode = federation.TransportModeNativeTLS
	}
	switch mode {
	case federation.TransportModeNativeTLS:
		if c.ProxyURL != "" {
			return errors.New("peertls: proxy_url is forbidden in native_tls mode")
		}
	case federation.TransportModeExplicitProxy:
		if c.ProxyURL == "" {
			return errors.New("peertls: proxy_url is required in explicit_proxy mode")
		}
		u, err := url.Parse(c.ProxyURL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("peertls: invalid proxy_url %q", c.ProxyURL)
		}
		// Local explicit sidecar/proxy listeners (e.g. Envoy/Kuma on 127.0.0.1)
		// may use http:// CONNECT tunnel carrying end-to-end HTTPS/mTLS inside,
		// or https:// proxy. Non-loopback plaintext proxy URLs are rejected.
		if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
			return errors.New("peertls: non-loopback explicit proxy must use https")
		}
	default:
		return fmt.Errorf("peertls: unknown transport mode %q", c.Mode)
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New("peertls: cert_file and key_file must be configured together")
	}
	if c.RequiredSPIFFESAN != "" && c.CertFile == "" {
		return errors.New("peertls: required_spiffe_san requires cert_file and key_file")
	}
	return nil
}

// ValidateHTTPSURL ensures a target peer URL uses HTTPS with a non-empty host.
func ValidateHTTPSURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("peertls: invalid peer URL %q", raw)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return nil, fmt.Errorf("peertls: peer URL must use https (plaintext http is forbidden): %q", raw)
	}
	if u.User != nil {
		return nil, errors.New("peertls: credentials must not appear in peer URL")
	}
	return u, nil
}

type fileStamp struct {
	modTime time.Time
	size    int64
}

func statFile(path string) (fileStamp, error) {
	info, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	if info.IsDir() {
		return fileStamp{}, fmt.Errorf("%s is a directory", path)
	}
	return fileStamp{modTime: info.ModTime(), size: info.Size()}, nil
}

// Reloader maintains hot-reloadable CA trust pools and client leaf certs.
type Reloader struct {
	cfg Config

	mu         sync.Mutex
	caStamp    fileStamp
	caPool     *x509.CertPool
	certStamp  fileStamp
	keyStamp   fileStamp
	clientCert tls.Certificate
	hasClient  bool
}

// NewReloader validates and initially loads all configured TLS files so
// misconfigurations fail immediately at startup.
func NewReloader(cfg Config) (*Reloader, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := &Reloader{cfg: cfg}
	if cfg.CAFile != "" {
		if _, err := r.rootCAs(); err != nil {
			return nil, fmt.Errorf("peertls: load ca_file: %w", err)
		}
	}
	if cfg.CertFile != "" {
		if _, err := r.clientCertificate(); err != nil {
			return nil, fmt.Errorf("peertls: load client cert/key: %w", err)
		}
	}
	return r, nil
}

func (r *Reloader) rootCAs() (*x509.CertPool, error) {
	if r.cfg.CAFile == "" {
		return nil, nil
	}
	st, err := statFile(r.cfg.CAFile)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.caPool != nil && r.caStamp == st {
		return r.caPool, nil
	}
	pemBytes, err := os.ReadFile(r.cfg.CAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("CA bundle contains no valid PEM certificates")
	}
	r.caPool = pool
	r.caStamp = st
	return pool, nil
}

func (r *Reloader) clientCertificate() (*tls.Certificate, error) {
	if r.cfg.CertFile == "" {
		return nil, nil
	}
	cs, err := statFile(r.cfg.CertFile)
	if err != nil {
		return nil, err
	}
	ks, err := statFile(r.cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hasClient && r.certStamp == cs && r.keyStamp == ks {
		c := r.clientCert
		return &c, nil
	}
	cert, err := tls.LoadX509KeyPair(r.cfg.CertFile, r.cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	if len(cert.Certificate) == 0 {
		return nil, errors.New("empty client certificate chain")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("parse client certificate: %w", err)
	}
	cert.Leaf = leaf
	if r.cfg.RequiredSPIFFESAN != "" {
		if err := verifyExactSPIFFESAN(leaf, r.cfg.RequiredSPIFFESAN); err != nil {
			return nil, err
		}
	}
	r.clientCert = cert
	r.certStamp = cs
	r.keyStamp = ks
	r.hasClient = true
	c := cert
	return &c, nil
}

func verifyExactSPIFFESAN(leaf *x509.Certificate, want string) error {
	if len(leaf.URIs) != 1 || leaf.URIs[0].String() != want {
		return fmt.Errorf("peertls: client certificate URI SANs do not match exact required SPIFFE ID %q", want)
	}
	return nil
}

// ClientIdentity returns the loaded workload certificate's SPIFFE URI SAN or CN.
func (r *Reloader) ClientIdentity() (string, error) {
	c, err := r.clientCertificate()
	if err != nil {
		return "", err
	}
	if c == nil || c.Leaf == nil {
		return "", nil
	}
	if len(c.Leaf.URIs) == 1 {
		return c.Leaf.URIs[0].String(), nil
	}
	return c.Leaf.Subject.CommonName, nil
}

// TLSConfig builds a tls.Config that dynamically reloads rotated CA bundles
// and client certificates on every fresh TLS handshake while strictly verifying
// peer chains, hostnames, and validity windows.
func (r *Reloader) TLSConfig(targetHost string) (*tls.Config, error) {
	serverName := r.cfg.ServerName
	if serverName == "" {
		serverName = targetHost
	}
	pool, err := r.rootCAs()
	if err != nil {
		return nil, err
	}
	tc := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		RootCAs:    pool,
		Time:       r.cfg.Now,
	}
	if r.cfg.CertFile != "" {
		tc.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return r.clientCertificate()
		}
	}
	// When a custom CA file is configured, also re-verify each fresh handshake
	// against the latest on-disk CA bundle so CA rotation (overlap and old-CA
	// retirement) takes effect immediately on new connections without restart.
	if r.cfg.CAFile != "" {
		// Keep standard verification disabled ONLY in favor of our immediate
		// strict x509.Verify below using the freshly reloaded CA bundle.
		// Never skip chain, hostname, or expiry verification.
		tc.InsecureSkipVerify = true
		tc.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("peertls: peer presented no certificate")
			}
			roots, err := r.rootCAs()
			if err != nil {
				return fmt.Errorf("peertls: reload CA bundle: %w", err)
			}
			intermediates := x509.NewCertPool()
			for _, ic := range cs.PeerCertificates[1:] {
				intermediates.AddCert(ic)
			}
			verifyHost := cs.ServerName
			if verifyHost == "" {
				verifyHost = serverName
			}
			opts := x509.VerifyOptions{
				DNSName:       verifyHost,
				Roots:         roots,
				Intermediates: intermediates,
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			if r.cfg.Now != nil {
				opts.CurrentTime = r.cfg.Now()
			}
			_, err = cs.PeerCertificates[0].Verify(opts)
			return err
		}
	}
	return tc, nil
}

// NewHTTPClient creates a hardened *http.Client bound to targetURL with
// reloadable mTLS/CA verification and strict native_tls vs explicit_proxy isolation.
func NewHTTPClient(targetURL string, cfg Config) (*http.Client, *Reloader, error) {
	u, err := ValidateHTTPSURL(targetURL)
	if err != nil {
		return nil, nil, err
	}
	reloader, err := NewReloader(cfg)
	if err != nil {
		return nil, nil, err
	}
	tc, err := reloader.TLSConfig(u.Hostname())
	if err != nil {
		return nil, nil, err
	}

	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	tlsTimeout := cfg.TLSHandshakeTimeout
	if tlsTimeout <= 0 {
		tlsTimeout = 5 * time.Second
	}
	respTimeout := cfg.ResponseHeaderTimeout
	if respTimeout <= 0 {
		respTimeout = 15 * time.Second
	}
	idleTimeout := cfg.IdleConnTimeout
	if idleTimeout <= 0 {
		idleTimeout = 30 * time.Second
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 16
	}
	maxPerHost := cfg.MaxConnsPerHost
	if maxPerHost <= 0 {
		maxPerHost = 16
	}

	tr := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig:       tc,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdle,
		MaxConnsPerHost:       maxPerHost,
		IdleConnTimeout:       idleTimeout,
		TLSHandshakeTimeout:   tlsTimeout,
		ResponseHeaderTimeout: respTimeout,
		ExpectContinueTimeout: time.Second,
		// Explicit proxy only when configured; never read ambient env proxies
		// and never bypass an unreachable configured proxy.
		Proxy: nil,
	}

	mode := cfg.Mode
	if mode == "" {
		mode = federation.TransportModeNativeTLS
	}
	if mode == federation.TransportModeExplicitProxy {
		pu, err := url.Parse(cfg.ProxyURL)
		if err != nil {
			return nil, nil, err
		}
		tr.Proxy = http.ProxyURL(pu)
	}

	client := &http.Client{
		Transport: tr,
		// Never follow redirects automatically across origins/auth boundaries.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, reloader, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
