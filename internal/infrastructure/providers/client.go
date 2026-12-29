package providers

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptrace"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// MaxRetryAfter caps a provider's Retry-After hint.
const MaxRetryAfter = 10 * time.Minute

// Client sends bounded JSON requests over one Connection. It performs a
// single HTTP attempt per call: retries are decided by the caller (the
// worker runtime's durable retry, each under a new budget reservation),
// never hidden inside the client.
type Client struct {
	conn Connection
	http *http.Client
	key  secrets.Secret
	now  func() time.Time
	// planOnly clients never send (dry runs).
	planOnly bool
	managed bool
}

// NewClient validates conn, reads its API key file and builds the pinned
// HTTP client.
func NewClient(conn Connection) (*Client, error) { return newClient(conn, false) }

// NewPlanOnlyClient builds a client for dry runs and request plans: it
// never reads the key file and refuses to send anything.
func NewPlanOnlyClient(conn Connection) (*Client, error) {
	conn.APIKeyFile = ""
	return newClient(conn, true)
}

func newClient(conn Connection, planOnly bool) (*Client, error) {
	conn = conn.withDefaults()
	if err := conn.validate(!planOnly); err != nil {
		return nil, err
	}
	key, err := conn.readAPIKey()
	if err != nil {
		return nil, err
	}
	hc, err := conn.httpClient()
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, http: hc, key: key, now: time.Now, planOnly: planOnly}, nil
}

// newResolvedClient builds a client whose authentication was decided
// explicitly by the version-2 registry (auth: api_key with the resolved
// key, or auth: none with an empty one). It applies every connection check
// except the legacy inference "no api_key_file means loopback only", which
// the explicit auth mode replaces. A plan-only client never loads the TLS
// client certificate or CA files: it cannot send.
func newResolvedClient(conn Connection, key secrets.Secret, planOnly bool) (*Client, error) {
	conn = conn.withDefaults()
	if err := conn.validate(false); err != nil {
		return nil, err
	}
	transport := conn
	if planOnly {
		key = secrets.Secret{}
		transport.TLS = TLSConfig{ServerName: conn.TLS.ServerName}
	}
	hc, err := transport.httpClient()
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, http: hc, key: key, now: time.Now, planOnly: planOnly}, nil
}

// NewGatedCoreClient wraps an externally constructed, policy-gated *http.Client
// (from execution.CoreClientPool) for snapshot-backed provider execution.
// Callers are responsible for enforcing DispatchGate, SSRF pinning, and TLS
// verification on httpClient.
func NewGatedCoreClient(conn Connection, key secrets.Secret, httpClient *http.Client) (*Client, error) {
	if httpClient == nil {
		return nil, errors.New("providers: gated core http client is required")
	}
	conn = conn.withDefaults()
	if err := conn.validate(false); err != nil {
		return nil, err
	}
	return &Client{conn: conn, http: httpClient, key: key, now: time.Now, managed: true}, nil
}

// WithCoreInferenceCheck adds a mandatory final check to a snapshot client.
// It preserves the existing pinned TLS/SSRF and live Core authorization
// transport. A plan-only or transport-less client cannot be upgraded.
func (c *Client) WithCoreInferenceCheck(check func(context.Context) error) (*Client, error) {
	if c == nil || !c.managed || c.planOnly || c.http == nil || c.http.Transport == nil || check == nil {
		return nil, ErrManagedDispatch
	}
	paths := make(map[string]bool)
	for _, rel := range []string{c.conn.Paths.Chat, c.conn.Paths.Embeddings, c.conn.Paths.Rerank} {
		target, err := c.conn.endpoint(rel)
		if err != nil {
			return nil, err
		}
		paths[target] = true
	}
	hc := *c.http
	hc.Transport = &coreInferenceTransport{base: c.http.Transport, check: check, paths: paths}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return errRedirect }
	next := *c
	next.http = &hc
	return &next, nil
}

type coreInferenceTransport struct {
	base http.RoundTripper
	check func(context.Context) error
	paths map[string]bool
}

func (t *coreInferenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost || !t.paths[req.URL.String()] || t.check(req.Context()) != nil {
		return nil, ErrManagedDispatch
	}
	return t.base.RoundTrip(req)
}

// NewCorePlanClient constructs a credential-free client for compiling a Core
// execution graph. Unlike file-based plan clients, it creates no transport,
// reads no credential files, and performs no network I/O. postJSON refuses
// every send before touching the transport.
func NewCorePlanClient(conn Connection) (*Client, error) {
	conn = conn.withDefaults()
	if err := conn.validate(false); err != nil {
		return nil, err
	}
	return &Client{conn: conn, now: time.Now, planOnly: true}, nil
}

// Connection returns the validated connection (no secret).
func (c *Client) Connection() Connection { return c.conn }

// response is a 200 response body with timing.
type response struct {
	Body     []byte
	Status   int
	Duration time.Duration
}

// postJSON sends body to the relative path and returns the 200 body or a
// classified *provider.Error.
func (c *Client) postJSON(ctx context.Context, rel string, body any) (response, error) {
	if c.planOnly {
		return response{}, provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "plan_only_client",
			"this provider client only plans requests and never sends", provider.OutcomeNotSent, nil)
	}
	jobs.ReportPhase(ctx, jobs.PhaseProviderEncoding)
	start := c.now()
	if c.conn.Dialect==DialectOllamaNative {
		native,err:=ollamaRequest(c.conn,rel,body)
		if err!=nil{return response{},err}
		body=native
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return response{}, provider.NewError(jobs.ClassInvalidInput, "request_encoding", "request could not be encoded", provider.OutcomeNotSent, err)
	}
	if int64(len(payload)) > c.conn.MaxRequestBytes {
		return response{}, provider.NewError(jobs.ClassInvalidInput, "request_too_large",
			fmt.Sprintf("request body exceeds %d bytes", c.conn.MaxRequestBytes), provider.OutcomeNotSent, nil)
	}
	target, err := c.conn.endpoint(rel)
	if err != nil {
		return response{}, provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "endpoint_invalid", "provider endpoint configuration is invalid", provider.OutcomeNotSent, err)
	}
	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { wrote.Store(true) }}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, target, bytes.NewReader(payload))
	if err != nil {
		return response{}, provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "endpoint_invalid", "provider request could not be built", provider.OutcomeNotSent, nil)
	}
	for k, v := range c.conn.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if !c.key.Empty() {
		if c.conn.AuthMode == "api_key_header" {
			if !strings.EqualFold(req.URL.Scheme, "https") {
				return response{}, provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "insecure_credential_transport", "api_key_header credentials require HTTPS transport", provider.OutcomeNotSent, nil)
			}
			req.Header.Set(c.conn.AuthHeaderName, c.key.Reveal())
		} else {
			if !strings.EqualFold(req.URL.Scheme, "https") && !c.conn.AllowLoopbackHTTP {
				return response{}, provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "insecure_credential_transport", "credentials require HTTPS transport", provider.OutcomeNotSent, nil)
			}
			req.Header.Set("Authorization", "Bearer "+c.key.Reveal())
		}
	}
	jobs.ReportPhase(ctx, jobs.PhaseProviderHTTP)
	resp, err := c.http.Do(req)
	if err != nil {
		// Keep the elapsed time for failures without a response too
		// (timeouts), so provider_requests.duration_ms is not 0.
		e := c.transportError(ctx, err, wrote.Load())
		e.Info.Duration = c.now().Sub(start)
		return response{}, e
	}
	defer resp.Body.Close()
	jobs.ReportPhase(ctx, jobs.PhaseProviderRead)
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, c.conn.MaxResponseBytes+1))
	dur := c.now().Sub(start)
	if resp.StatusCode == http.StatusOK {
		if readErr != nil {
			e := provider.NewError(jobs.ClassTransient, "response_read_failed", "provider response could not be read", provider.OutcomeUnknown, c.redactErr(readErr))
			e.HTTPStatus = resp.StatusCode
			e.Info.Duration = dur
			return response{}, e
		}
		if int64(len(data)) > c.conn.MaxResponseBytes {
			e := provider.NewError(jobs.ClassInvalidInput, "response_too_large",
				fmt.Sprintf("provider response exceeds %d bytes", c.conn.MaxResponseBytes), provider.OutcomeUnknown, nil)
			e.HTTPStatus = resp.StatusCode
			e.Info.Duration = dur
			return response{}, e
		}
		jobs.ReportPhase(ctx, jobs.PhaseProviderValidation)
		if c.conn.Dialect==DialectOllamaNative {
			normalized,err:=ollamaResponse(c.conn,rel,data,provider.CallInfo{HTTPStatus:resp.StatusCode,Duration:dur})
			if err!=nil{return response{},err}
			data=normalized
		}
		return response{Body: data, Status: resp.StatusCode, Duration: dur}, nil
	}
	e := c.statusError(resp, data)
	e.Info.Duration = dur
	return response{}, e
}

// transportError classifies an error without an HTTP response.
func (c *Client) transportError(ctx context.Context, err error, sent bool) *provider.Error {
	outcome := provider.OutcomeNotSent
	if sent {
		outcome = provider.OutcomeUnknown
	}
	var (
		verr *tls.CertificateVerificationError
		uerr x509.UnknownAuthorityError
		herr x509.HostnameError
		cerr x509.CertificateInvalidError
		rerr tls.RecordHeaderError
	)
	switch {
	case errors.Is(err, ErrManagedDispatch):
		return provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "dispatch_blocked", "managed provider dispatch is not authorized", provider.OutcomeNotSent, nil)
	case errors.Is(err, errRedirect):
		// The provider answered with a redirect: refused, nothing executed.
		return provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "redirect_refused", "provider answered with a redirect; redirects are refused", provider.OutcomeRejected, nil)
	case errors.As(err, &verr), errors.As(err, &uerr), errors.As(err, &herr), errors.As(err, &cerr), errors.As(err, &rerr):
		return provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "tls_failed", "provider TLS verification failed", provider.OutcomeNotSent, c.redactErr(err))
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		// The caller's deadline ran out (e.g. the bounded optional rerank):
		// a timeout, not an operator cancellation.
		return provider.NewError(jobs.ClassTransient, "timeout", "provider request exceeded its deadline", outcome, ctx.Err())
	case ctx.Err() != nil:
		e := provider.NewError(jobs.ClassTransient, "canceled", "provider request canceled", outcome, ctx.Err())
		return e
	}
	var nerr net.Error
	if errors.As(err, &nerr) && nerr.Timeout() {
		return provider.NewError(jobs.ClassTransient, "timeout", "provider request timed out", outcome, c.redactErr(err))
	}
	return provider.NewError(jobs.ClassTransient, "network_error", "provider connection failed", outcome, c.redactErr(err))
}

// modalityRe recognizes upstream messages about unsupported input
// modalities or parameters (used only to choose a class; the text itself
// is never stored unless SafeMessage accepts it).
var modalityRe = regexp.MustCompile(`(?i)(support|accept|allow)\w*\W+(\w+\W+){0,4}(image|modalit|input type|multimodal|vision|dimension|parameter)|(image|modalit|multimodal|vision)\w*\W+(\w+\W+){0,4}(not|un)\W*support`)

// statusError classifies a non-200 response.
func (c *Client) statusError(resp *http.Response, body []byte) *provider.Error {
	msg := c.upstreamMessage(body)
	st := resp.StatusCode
	mk := func(class jobs.FailureClass, code, text string, outcome provider.Outcome) *provider.Error {
		safe := text
		if msg != "" {
			safe = text + ": " + msg
		}
		e := provider.NewError(class, code, safe, outcome, nil)
		if e.Message == "details withheld" {
			e.Message = text
		}
		e.HTTPStatus = st
		return e
	}
	switch {
	case st == http.StatusUnauthorized:
		return mk(jobs.ClassBlockedAuthPaymentConfig, "auth_failed", "provider rejected the credentials", provider.OutcomeRejected)
	case st == http.StatusPaymentRequired:
		return mk(jobs.ClassBlockedAuthPaymentConfig, "payment_required", "provider requires payment or credits", provider.OutcomeRejected)
	case st == http.StatusForbidden:
		return mk(jobs.ClassBlockedAuthPaymentConfig, "forbidden", "provider refused the request", provider.OutcomeRejected)
	case (st == http.StatusNotFound || st == http.StatusBadRequest || st == http.StatusUnprocessableEntity) && modalityRe.Match(body):
		return mk(jobs.ClassUnsupportedCapability, "capability_unsupported", "provider does not support the requested capability", provider.OutcomeRejected)
	case st == http.StatusNotFound:
		return mk(jobs.ClassBlockedAuthPaymentConfig, "no_endpoint", "no provider endpoint matches the model and routing policy", provider.OutcomeRejected)
	case st == http.StatusRequestEntityTooLarge:
		return mk(jobs.ClassInvalidInput, "payload_too_large", "provider rejected the request size", provider.OutcomeRejected)
	case st == http.StatusRequestTimeout:
		return withRetry(mk(jobs.ClassTransient, "request_timeout", "provider timed out reading the request", provider.OutcomeRejected), resp, c.now())
	case st == http.StatusTooManyRequests:
		return withRetry(mk(jobs.ClassTransient, "rate_limited", "provider rate limited the request", provider.OutcomeRejected), resp, c.now())
	case st == http.StatusGatewayTimeout || st == 524:
		// The upstream may have executed (and billed) the request.
		return withRetry(mk(jobs.ClassTransient, "upstream_timeout", "provider upstream timed out", provider.OutcomeUnknown), resp, c.now())
	case st >= 500 && st <= 599:
		return withRetry(mk(jobs.ClassTransient, "upstream_unavailable", "provider is temporarily unavailable", provider.OutcomeRejected), resp, c.now())
	case st >= 400 && st <= 499:
		return mk(jobs.ClassInvalidInput, "request_rejected", "provider rejected the request", provider.OutcomeRejected)
	}
	return mk(jobs.ClassBlockedAuthPaymentConfig, "unexpected_status", "provider returned an unexpected status", provider.OutcomeUnknown)
}

func withRetry(e *provider.Error, resp *http.Response, now time.Time) *provider.Error {
	e.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), now)
	return e
}

// parseRetryAfter parses delta-seconds or an HTTP date, capped.
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	var d time.Duration
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n <= 0 {
			return 0
		}
		if n > int64(MaxRetryAfter/time.Second) {
			return MaxRetryAfter
		}
		d = time.Duration(n) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		d = t.Sub(now)
	}
	return min(max(d, 0), MaxRetryAfter)
}

// upstreamMessage extracts a bounded, key-redacted error message.
func (c *Client) upstreamMessage(body []byte) string {
	var env struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &env) != nil || env.Error.Message == "" {
		return ""
	}
	m := c.redact(env.Error.Message)
	if len(m) > 200 {
		m = m[:200]
	}
	return jobs.SafeMessage(m)
}

func (c *Client) redact(s string) string {
	if k := c.key.Reveal(); k != "" {
		s = strings.ReplaceAll(s, k, "[REDACTED]")
	}
	return s
}

// redactErr returns an error whose text has the key removed (transport
// errors may echo URLs; they never contain the header, but be safe).
func (c *Client) redactErr(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(c.redact(err.Error()))
}

// ---- Response metadata --------------------------------------------------

// usageJSON is the union of usage shapes (chat, embeddings, rerank).
type usageJSON struct {
	PromptTokens            json.Number `json:"prompt_tokens"`
	CompletionTokens        json.Number `json:"completion_tokens"`
	TotalTokens             json.Number `json:"total_tokens"`
	SearchUnits             json.Number `json:"search_units"`
	Cost                    json.Number `json:"cost"`
	IsBYOK                  bool        `json:"is_byok"`
	CompletionTokensDetails *struct {
		ReasoningTokens json.Number `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	PromptTokensDetails *struct {
		CachedTokens json.Number `json:"cached_tokens"`
		ImageTokens  json.Number `json:"image_tokens"`
		TextTokens   json.Number `json:"text_tokens"`
	} `json:"prompt_tokens_details"`
}

// toUsage converts reported usage; invalid numbers (negative, fractional
// token counts, malformed cost) are an error so that a settlement never
// records garbage.
func (u *usageJSON) toUsage() (provider.Usage, error) {
	var out provider.Usage
	if u == nil {
		return out, nil
	}
	var errs []error
	n := func(v json.Number, dst *int64) {
		if v == "" {
			return
		}
		i, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil || i < 0 {
			errs = append(errs, errors.New("invalid token count"))
			return
		}
		*dst = i
	}
	n(u.PromptTokens, &out.PromptTokens)
	n(u.CompletionTokens, &out.CompletionTokens)
	n(u.TotalTokens, &out.TotalTokens)
	n(u.SearchUnits, &out.SearchUnits)
	if d := u.CompletionTokensDetails; d != nil {
		n(d.ReasoningTokens, &out.ReasoningTokens)
	}
	if d := u.PromptTokensDetails; d != nil {
		n(d.CachedTokens, &out.CachedTokens)
		n(d.ImageTokens, &out.ImageTokens)
		n(d.TextTokens, &out.TextTokens)
	}
	if u.Cost != "" {
		c, err := NormalizeUSD(string(u.Cost))
		if err != nil {
			errs = append(errs, err)
		} else {
			out.Cost = c
		}
	}
	out.IsBYOK = u.IsBYOK
	return out, errors.Join(errs...)
}

// NormalizeUSD converts a reported decimal amount (possibly in exponent
// form) to a fixed-point string with at most 9 fractional digits. It
// rejects negative, non-finite or malformed amounts.
func NormalizeUSD(s string) (string, error) {
	if len(s) > 64 {
		return "", errors.New("invalid cost")
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok || r.Sign() < 0 {
		return "", errors.New("invalid cost")
	}
	if r.Cmp(big.NewRat(1000, 1)) > 0 {
		return "", errors.New("implausible cost")
	}
	out := strings.TrimRight(r.FloatString(9), "0")
	out = strings.TrimSuffix(out, ".")
	if out == "" {
		out = "0"
	}
	return out, nil
}

var safeIDRe = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)

// safeField keeps a provider-reported identifier only when it is short
// printable ASCII without spaces.
func safeField(s string) string {
	if safeIDRe.MatchString(s) {
		return s
	}
	return ""
}

// invalidOutput is a billed response that failed local validation.
func invalidOutput(code, msg string, info provider.CallInfo, err error) *provider.Error {
	e := provider.NewError(jobs.ClassInvalidInput, code, msg, provider.OutcomeCompleted, err)
	e.Info = info
	e.HTTPStatus = info.HTTPStatus
	return e
}

// unsupported is a capability refusal; nothing was sent.
func unsupported(code, msg string) *provider.Error {
	return provider.NewError(jobs.ClassUnsupportedCapability, code, msg, provider.OutcomeNotSent, nil)
}

// invalidInput is a local input refusal; nothing was sent.
func invalidInput(code, msg string, err error) *provider.Error {
	return provider.NewError(jobs.ClassInvalidInput, code, msg, provider.OutcomeNotSent, err)
}
