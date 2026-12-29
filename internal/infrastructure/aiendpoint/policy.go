// Package aiendpoint implements the destination allowlist for dynamic AI
// connections. Rules come from deployment policy, never management input.
package aiendpoint

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var ErrNotAllowed = errors.New("endpoint_not_allowed")

const maxAnswers = 16

// Rule approves one exact base URL. Public permits only public Internet
// addresses. PrivateIPs permits only listed private/loopback IPs. The two
// modes are exclusive. AllowUnauthenticated is private-only.
// Neither a successful check nor a dial authorizes an inference request.
type Rule struct {
	BaseURL              string
	Public               bool
	PrivateIPs           []netip.Addr
	AllowUnauthenticated bool
	// Upstream slugs are deployment-approved, not chosen by discovery.
	AllowedUpstreams []string
	AllowFreeBilling bool
}

type Policy struct{ rules map[string]Endpoint }

// Endpoint is an immutable approval. Its zero value cannot dial.
type Endpoint struct {
	base, host, port, scheme string
	public, unauthenticated  bool
	private                  []netip.Addr
	upstreams                []string
	freeBilling              bool
}

var (
	dnsLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	basePath = regexp.MustCompile(`^(/[A-Za-z0-9_~-][A-Za-z0-9._~-]*)*$`)
)

func canonical(raw string) (Endpoint, error) {
	if len(raw) == 0 || len(raw) > 1024 || strings.ContainsAny(raw, "\\%?#\r\n\t ") {
		return Endpoint{}, ErrNotAllowed
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Opaque != "" || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return Endpoint{}, ErrNotAllowed
	}
	host := strings.ToLower(u.Hostname())
	ip, ipErr := netip.ParseAddr(host)
	if ipErr == nil {
		if ip.Is4In6() || ip.Zone() != "" {
			return Endpoint{}, ErrNotAllowed
		}
		host = ip.String()
	} else {
		if len(host) > 253 || strings.HasSuffix(host, ".") {
			return Endpoint{}, ErrNotAllowed
		}
		for _, label := range strings.Split(host, ".") {
			if !dnsLabel.MatchString(label) {
				return Endpoint{}, ErrNotAllowed
			}
		}
		// Numeric-looking aliases are not DNS endpoint identities.
		if strings.Trim(host, "0123456789.") == "" {
			return Endpoint{}, ErrNotAllowed
		}
	}
	port := u.Port()
	if port == "" {
		if strings.HasSuffix(u.Host, ":") {
			return Endpoint{}, ErrNotAllowed
		}
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	} else {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
			return Endpoint{}, ErrNotAllowed
		}
	}
	p := strings.TrimSuffix(u.Path, "/")
	if !basePath.MatchString(p) || (p != "" && path.Clean(p) != p) {
		return Endpoint{}, ErrNotAllowed
	}
	h := net.JoinHostPort(host, port)
	if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
		h = host
		if ipErr == nil && ip.Is6() {
			h = "[" + host + "]"
		}
	}
	return Endpoint{base: u.Scheme + "://" + h + p, host: host, port: port, scheme: u.Scheme}, nil
}

var upstreamSlug=regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,3}$")

var prohibited = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("168.63.129.16/32"), netip.MustParsePrefix("fd00:ec2::254/128"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

var publicIPv6 = netip.MustParsePrefix("2000::/3")

func forbidden(ip netip.Addr) bool {
	if !ip.IsValid() || ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() {
		return true
	}
	for _, p := range prohibited {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

func privateAddress(ip netip.Addr) bool {
	return !forbidden(ip) && (ip.IsPrivate() || ip.IsLoopback())
}

func publicAddress(ip netip.Addr) bool {
	return !forbidden(ip) && ip.IsGlobalUnicast() && !ip.IsPrivate() && !ip.IsLoopback() && (ip.Is4() || publicIPv6.Contains(ip))
}

// New validates a bounded deployment allowlist without performing DNS or
// reading secrets. Empty policy denies every endpoint.
func New(rules []Rule) (Policy, error) {
	if len(rules) > 1024 {
		return Policy{}, ErrNotAllowed
	}
	p := Policy{rules: make(map[string]Endpoint, len(rules))}
	for _, r := range rules {
		e, err := canonical(r.BaseURL)
		if err != nil || r.Public == (len(r.PrivateIPs) > 0) || len(r.PrivateIPs) > maxAnswers || (r.Public && r.AllowUnauthenticated) {
			return Policy{}, ErrNotAllowed
		}
		e.public, e.unauthenticated = r.Public, r.AllowUnauthenticated
		if len(r.AllowedUpstreams)>64 { return Policy{}, ErrNotAllowed }
		for _, slug := range r.AllowedUpstreams { if !upstreamSlug.MatchString(slug) { return Policy{}, ErrNotAllowed } }
		e.upstreams=append([]string(nil),r.AllowedUpstreams...)
		e.freeBilling=r.AllowFreeBilling
		for _, ip := range r.PrivateIPs {
			if ip.Is4In6() || !privateAddress(ip) {
				return Policy{}, ErrNotAllowed
			}
			e.private = append(e.private, ip)
		}
		if e.scheme == "http" {
			// Plain HTTP is permitted only on a literal, explicitly approved
			// loopback address. Never send a credential over it.
			ip, err := netip.ParseAddr(e.host)
			if err != nil || !ip.IsLoopback() || !e.allows(ip) || !e.unauthenticated {
				return Policy{}, ErrNotAllowed
			}
		}
		if ip, err := netip.ParseAddr(e.host); err == nil && !e.allows(ip) {
			return Policy{}, ErrNotAllowed
		}
		if _, exists := p.rules[e.base]; exists {
			return Policy{}, ErrNotAllowed
		}
		p.rules[e.base] = e
	}
	return p, nil
}

// Approve is a static Save-time check. No provider or DNS call is made.
func (p Policy) Approve(raw string) (Endpoint, error) {
	e, err := canonical(raw)
	if err != nil {
		return Endpoint{}, err
	}
	rule, ok := p.rules[e.base]
	if !ok {
		return Endpoint{}, ErrNotAllowed
	}
	return rule, nil
}

// DynamicOptions configures policy-bounded dynamic endpoint approval without
// requiring every public HTTPS base URL to be pre-listed in static YAML.
type DynamicOptions struct {
	AllowPublicHTTPS  bool
	AllowLoopbackHTTP bool
	ApprovedPrivate   []Rule
}

// DynamicPolicy validates dynamic endpoints while preserving SSRF, metadata,
// private-range, URL userinfo, and DNS-rebinding defenses.
type DynamicPolicy struct {
	allowPublicHTTPS  bool
	allowLoopbackHTTP bool
	private           Policy
}

// NewDynamic constructs a DynamicPolicy from bounded deployment ceilings.
func NewDynamic(opts DynamicOptions) (DynamicPolicy, error) {
	priv, err := New(opts.ApprovedPrivate)
	if err != nil {
		return DynamicPolicy{}, err
	}
	return DynamicPolicy{
		allowPublicHTTPS:  opts.AllowPublicHTTPS,
		allowLoopbackHTTP: opts.AllowLoopbackHTTP,
		private:           priv,
	}, nil
}

// Approve validates a dynamic endpoint URL statically without performing DNS.
// ApproveProbe permits only an exact operator-listed destination. Dynamic
// public HTTPS approval for actual authorized jobs is not probe permission.
func (d DynamicPolicy) ApproveProbe(raw string) (Endpoint,error) {
	return d.private.Approve(raw)
}

func (d DynamicPolicy) Approve(raw string) (Endpoint, error) {
	e, err := canonical(raw)
	if err != nil {
		return Endpoint{}, err
	}
	if rule, ok := d.private.rules[e.base]; ok {
		return rule, nil
	}
	if e.scheme == "http" {
		if !d.allowLoopbackHTTP {
			return Endpoint{}, ErrNotAllowed
		}
		ip, err := netip.ParseAddr(e.host)
		if err != nil || !ip.IsLoopback() {
			return Endpoint{}, ErrNotAllowed
		}
		e.private = []netip.Addr{ip}
		e.unauthenticated = true
		return e, nil
	}
	if !d.allowPublicHTTPS {
		return Endpoint{}, ErrNotAllowed
	}
	e.public = true
	if ip, err := netip.ParseAddr(e.host); err == nil && !e.allows(ip) {
		return Endpoint{}, ErrNotAllowed
	}
	return e, nil
}

// ApproveScoped intersects a revision restriction with the deployment policy.
// A missing restriction preserves the historical deployment-only policy.
// A private_approved restriction requires an explicit operator-pinned rule.
func (d DynamicPolicy) ApproveScoped(raw, scope string) (Endpoint, error) {
	e, err := d.Approve(raw)
	if err != nil {
		return Endpoint{}, err
	}
	switch scope {
	case "":
		return e, nil
	case "public":
		if e.public && e.TLS() {
			return e, nil
		}
	case "private_approved":
		if pinned, err := d.private.Approve(raw); err == nil && !pinned.public {
			return pinned, nil
		}
	}
	return Endpoint{}, ErrNotAllowed
}

func (e Endpoint) BaseURL() string             { return e.base }
func (e Endpoint) AllowsUnauthenticated() bool { return e.unauthenticated }
func (e Endpoint) TLS() bool                   { return e.scheme == "https" }
func(e Endpoint) AllowsFreeBilling()bool{return e.freeBilling}
func(e Endpoint) AllowsUpstreams(values []string)bool{
	if len(values)==0||len(values)>4{return false}
	for _,v:=range values{allowed:=false;for _,a:=range e.upstreams{if v==a{allowed=true;break}};if !allowed{return false}}
	return true
}

func (e Endpoint) allows(ip netip.Addr) bool {
	ip = ip.Unmap()
	if e.public {
		return publicAddress(ip)
	}
	for _, approved := range e.private {
		if ip == approved && privateAddress(ip) {
			return true
		}
	}
	return false
}

type lookupFunc func(context.Context, string, string) ([]netip.Addr, error)
type dialFunc func(context.Context, string, string) (net.Conn, error)

// DialContext creates a dialer suitable for an HTTP transport with no
// proxy or redirects. TLS must still verify the original endpoint host.
// Resolve once per socket, validate ALL answers, and dial numeric IPs only;
// the HTTP transport must not perform another hostname lookup.
func (e Endpoint) DialContext(timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	d := &net.Dialer{KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if timeout <= 0 {
			return nil, ErrNotAllowed
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return e.dial(ctx, network, addr, net.DefaultResolver.LookupNetIP, d.DialContext)
	}
}

func (e Endpoint) dial(ctx context.Context, network, addr string, lookup lookupFunc, connect dialFunc) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || e.base == "" || strings.ToLower(host) != e.host || port != e.port || (network != "tcp" && network != "tcp4" && network != "tcp6") {
		return nil, ErrNotAllowed
	}
	var ips []netip.Addr
	if ip, err := netip.ParseAddr(e.host); err == nil {
		ips = []netip.Addr{ip}
	} else {
		ips, err = lookup(ctx, "ip", e.host)
		if err != nil {
			return nil, err
		}
	}
	if len(ips) == 0 || len(ips) > maxAnswers {
		return nil, ErrNotAllowed
	}
	for _, ip := range ips {
		if !e.allows(ip) {
			return nil, ErrNotAllowed
		}
	}
	var last error = ErrNotAllowed
	for _, ip := range ips {
		ip = ip.Unmap()
		if (network == "tcp4" && !ip.Is4()) || (network == "tcp6" && !ip.Is6()) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, err := connect(ctx, network, net.JoinHostPort(ip.String(), e.port))
		if err == nil {
			return c, nil
		}
		last = err
	}
	return nil, last
}
