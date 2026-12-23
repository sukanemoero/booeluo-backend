package config

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Booru HTTP client settings (P1 B2).
//
// The client settings are resolved and validated only for a role that
// requires DependencyBooru (resolveBooruClient, validateClient); every other
// role never looks up a BOOELUO_BOORU_* variable or reads a Booru secret.
// booru.postgres and booru.migration.postgres are never resolved here (see
// LoadBooruNative).

// BooruAdapterMoebooru is the only supported booru.adapter.
const BooruAdapterMoebooru = "moebooru"

// Defaults of the Booru client settings (applied to unset or zero values).
const (
	DefaultBooruConnectTimeout   = 5 * time.Second
	DefaultBooruRequestTimeout   = 30 * time.Second
	DefaultBooruUploadTimeout    = 5 * time.Minute
	DefaultBooruMaxUploadBytes   = 64 << 20
	DefaultBooruMaxOriginalBytes = 128 << 20
	DefaultBooruMaxResponseBytes = 4 << 20
)

// Bounds of the Booru client settings.
const (
	minBooruConnectTimeout   = 100 * time.Millisecond
	maxBooruConnectTimeout   = time.Minute
	minBooruRequestTimeout   = time.Second
	maxBooruRequestTimeout   = 10 * time.Minute
	minBooruUploadTimeout    = time.Second
	maxBooruUploadTimeout    = time.Hour
	maxBooruUploadBytes      = 1 << 30
	maxBooruOriginalBytes    = 1 << 30
	minBooruMaxResponseBytes = 4 << 10
	maxBooruMaxResponseBytes = 64 << 20
)

// booruInstanceIDRe is the format of booru.instance_id.
var booruInstanceIDRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

// Environment variables (without EnvPrefix) of the Booru client secrets
// given directly. File paths are ordinary settings bound below.
const (
	envBooruAPIKey = "BOORU_AUTH_API_KEY"
	envBooruTLSCA  = "BOORU_TLS_CA"
)

// resolveBooruClient applies BOOELUO_BOORU_* environment overrides to the
// client fields of b, fills defaults and resolves its secrets (auth API
// key: api_key_file > api_key, environment over YAML in each; TLS CA:
// ca_file > ca). It is called only for a role that requires
// DependencyBooru.
//
// With booru.enabled false (after the environment) nothing else is looked
// up or read and b is returned zeroed, so a role cannot use unvalidated
// Booru settings; the adapter refuses a disabled configuration.
func resolveBooruClient(b *BooruConfig, r *secrets.Resolver, lookup func(string) (string, bool)) error {
	enabled := []envBinding{{"BOORU_ENABLED", func(v string) error {
		x, err := strconv.ParseBool(v)
		if err != nil {
			return errors.New("must be true or false")
		}
		b.Enabled = x
		return nil
	}}}
	if err := applyBindings(enabled, lookup); err != nil {
		return err
	}
	if !b.Enabled {
		*b = BooruConfig{}
		return nil
	}
	str := func(dst *string) func(string) error {
		return func(v string) error { *dst = v; return nil }
	}
	dur := func(dst *time.Duration) func(string) error {
		return func(v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return errors.New("must be a Go duration such as 30s")
			}
			*dst = d
			return nil
		}
	}
	i64 := func(dst *int64) func(string) error {
		return func(v string) error {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return errors.New("must be an integer")
			}
			*dst = n
			return nil
		}
	}
	h, t := &b.HTTP, &b.TLS
	bindings := []envBinding{
		{"BOORU_ADAPTER", str(&b.Adapter)},
		{"BOORU_INSTANCE_ID", str(&b.InstanceID)},
		{"BOORU_ENDPOINT", str(&b.Endpoint)},
		{"BOORU_PUBLIC_URL", str(&b.PublicURL)},
		{"BOORU_AUTH_USERNAME", str(&b.Auth.Username)},
		{"BOORU_AUTH_API_KEY_FILE", str(&b.Auth.APIKeyFile)},
		{"BOORU_HTTP_CONNECT_TIMEOUT", dur(&h.ConnectTimeout)},
		{"BOORU_HTTP_REQUEST_TIMEOUT", dur(&h.RequestTimeout)},
		{"BOORU_HTTP_UPLOAD_TIMEOUT", dur(&h.UploadTimeout)},
		{"BOORU_HTTP_MAX_UPLOAD_BYTES", i64(&h.MaxUploadBytes)},
		{"BOORU_HTTP_MAX_ORIGINAL_BYTES", i64(&h.MaxOriginalBytes)},
		{"BOORU_HTTP_MAX_RESPONSE_BYTES", i64(&h.MaxResponseBytes)},
		{"BOORU_TLS_CA_FILE", str(&t.CAFile)},
		{"BOORU_TLS_SERVER_NAME", str(&t.ServerName)},
	}
	if err := applyBindings(bindings, lookup); err != nil {
		return err
	}

	if b.Adapter == "" {
		b.Adapter = BooruAdapterMoebooru
	}
	for _, d := range []struct {
		dst *time.Duration
		def time.Duration
	}{{&h.ConnectTimeout, DefaultBooruConnectTimeout}, {&h.RequestTimeout, DefaultBooruRequestTimeout}, {&h.UploadTimeout, DefaultBooruUploadTimeout}} {
		if *d.dst == 0 {
			*d.dst = d.def
		}
	}
	for _, d := range []struct {
		dst *int64
		def int64
	}{{&h.MaxUploadBytes, DefaultBooruMaxUploadBytes}, {&h.MaxOriginalBytes, DefaultBooruMaxOriginalBytes}, {&h.MaxResponseBytes, DefaultBooruMaxResponseBytes}} {
		if *d.dst == 0 {
			*d.dst = d.def
		}
	}

	key, err := r.Resolve(secrets.Source{Name: "booru.auth.api_key", Value: b.Auth.APIKey, Env: EnvPrefix + envBooruAPIKey,
		File: b.Auth.APIKeyFile}, secrets.ModeLine)
	if err != nil {
		return err
	}
	b.Auth.APIKey = key
	m, err := resolveTLS(r, "booru.tls", "",
		tlsItem{name: "booru.tls.ca", file: t.CAFile, value: t.CA, env: envBooruTLSCA, dirKey: secrets.TLSKeyCA},
		tlsItem{}, tlsItem{})
	if err != nil {
		return err
	}
	t.CA = Secret{}
	if len(m.CA) > 0 {
		t.CA = NewSecret(string(m.CA))
	}
	return nil
}

// applyBindings applies the environment variables of bindings (EnvPrefix +
// name); a variable that is set but empty is an error.
func applyBindings(bindings []envBinding, lookup func(string) (string, bool)) error {
	var errs []error
	for _, b := range bindings {
		name := EnvPrefix + b.name
		v, ok := lookup(name)
		if !ok {
			continue
		}
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is set but empty", name))
			continue
		}
		if err := b.set(v); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// validateClient validates the resolved client settings of a role that
// requires DependencyBooru. A disabled configuration (zeroed by
// resolveBooruClient) is valid. Errors name settings, never values of
// URLs (which could carry credentials) or secrets.
func (b BooruConfig) validateClient() []error {
	if !b.Enabled {
		// A role (or tool) that requires the Booru cannot run without it:
		// refuse instead of starting a role that would report work as
		// blocked forever.
		return []error{fmt.Errorf("booru.enabled must be true for a role that requires the Booru")}
	}
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if b.Adapter != BooruAdapterMoebooru {
		add("booru.adapter %q is not supported (only %q)", b.Adapter, BooruAdapterMoebooru)
	}
	if !booruInstanceIDRe.MatchString(b.InstanceID) {
		add("booru.instance_id is required and must match %s", booruInstanceIDRe)
	}
	endpointHTTPS := false
	if b.Endpoint == "" {
		add("booru.endpoint is required")
	} else if u, err := ValidateBooruURL(b.Endpoint); err != nil {
		add("booru.endpoint: %v", err)
	} else {
		endpointHTTPS = u.Scheme == "https"
	}
	if b.PublicURL != "" {
		if _, err := ValidateBooruURL(b.PublicURL); err != nil {
			add("booru.public_url: %v", err)
		}
	}
	if u := b.Auth.Username; u == "" {
		add("booru.auth.username is required")
	} else if n := utf8.RuneCountInString(u); n < 2 || n > 20 || strings.ContainsAny(u, ";,") ||
		strings.IndexFunc(u, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		// The account rules of deploy/moebooru/setup_accounts.rb (NAME_RE),
		// so Processing is never configured with a name the setup task
		// cannot create.
		add("booru.auth.username must be 2..20 characters without whitespace, control characters, ';' or ','")
	}
	if k := b.Auth.APIKey; k.Empty() {
		add("booru.auth.api_key is required (api_key_file or api_key)")
	} else if strings.IndexFunc(k.Reveal(), func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		add("booru.auth.api_key must not contain whitespace or control characters")
	}
	h := b.HTTP
	durs := []struct {
		name      string
		v, lo, hi time.Duration
	}{
		{"booru.http.connect_timeout", h.ConnectTimeout, minBooruConnectTimeout, maxBooruConnectTimeout},
		{"booru.http.request_timeout", h.RequestTimeout, minBooruRequestTimeout, maxBooruRequestTimeout},
		{"booru.http.upload_timeout", h.UploadTimeout, minBooruUploadTimeout, maxBooruUploadTimeout},
	}
	for _, d := range durs {
		if d.v < d.lo || d.v > d.hi {
			add("%s %s must be between %s and %s", d.name, d.v, d.lo, d.hi)
		}
	}
	sizes := []struct {
		name      string
		v, lo, hi int64
	}{
		{"booru.http.max_upload_bytes", h.MaxUploadBytes, 1, maxBooruUploadBytes},
		{"booru.http.max_original_bytes", h.MaxOriginalBytes, 1, maxBooruOriginalBytes},
		{"booru.http.max_response_bytes", h.MaxResponseBytes, minBooruMaxResponseBytes, maxBooruMaxResponseBytes},
	}
	for _, s := range sizes {
		if s.v < s.lo || s.v > s.hi {
			add("%s %d must be between %d and %d", s.name, s.v, s.lo, s.hi)
		}
	}
	if !endpointHTTPS && (!b.TLS.CA.Empty() || b.TLS.CAFile != "" || b.TLS.ServerName != "") {
		add("booru.tls settings require an https booru.endpoint")
	}
	if sn := b.TLS.ServerName; sn != "" && !secrets.ValidHost(sn) {
		add("booru.tls.server_name must be a host name")
	}
	return errs
}

// ValidateBooruURL parses and checks a Booru base URL (booru.endpoint,
// booru.public_url): absolute http or https with a host, optional path
// prefix, no user information, query or fragment. Errors never include the
// URL (it could carry credentials).
func ValidateBooruURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("must be an absolute http or https URL")
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		return nil, errors.New("must be an absolute http or https URL")
	case u.Opaque != "" || u.Host == "" || u.Hostname() == "":
		return nil, errors.New("must be an absolute http or https URL with a host")
	case u.User != nil:
		return nil, errors.New("must not contain credentials (user information)")
	case u.RawQuery != "" || u.ForceQuery:
		return nil, errors.New("must not contain a query")
	case u.Fragment != "" || strings.Contains(raw, "#"):
		return nil, errors.New("must not contain a fragment")
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return nil, errors.New("must have a port between 1 and 65535")
		}
	}
	return u, nil
}
