// Package moebooru is the Moebooru HTTP adapter of the booru.Client port,
// verified against the pinned upstream revision
// fc5b4e2810d799075cfc28b350d6a819ea8f3100 (P1 B2 spike).
//
// Authentication is the service account's name and API key, sent as the
// request parameters username and api_key: multipart form fields on
// uploads, query parameters on reads (upstream post.json is GET-only and
// reads parameters only from the query or a form body). Upstream filters
// parameters matching "_key" from its Rails log ([FILTERED]); a reverse
// proxy in front of Moebooru may still log query strings, so such a proxy
// must not log them (or the Booru must be reached directly on a private
// network, as the deployment requires anyway). The adapter itself never
// logs, and its errors never contain, a URL with credentials, the API key,
// request bodies or response body bytes.
//
// Transport: TLS verification is always on (system roots or the configured
// CA, optional server name); environment proxy variables (HTTP_PROXY,
// HTTPS_PROXY, NO_PROXY) are ignored, the Booru is always reached
// directly at booru.endpoint. API requests never follow redirects. Reads
// of originals follow at most three redirects within the endpoint's origin
// and never send credentials. Uploads use a fresh connection each, so a
// stale pooled connection cannot turn into an uncertain outcome.
//
// Outcome classification follows the upstream behavior recorded in the
// spike: see Upload. The adapter never sends md5= (upstream hard-deletes
// the new post on a mismatch, which stripping JPEG metadata provokes) and
// never sends a source URL without a file.
package moebooru

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// userAgent identifies the adapter to the Booru.
const userAgent = "booeluo-moebooru-adapter/1"

// findLimit bounds FindByMD5 (upstream md5 is unique; extra rows would be
// filtered anyway).
const findLimit = 10

// maxRedirects bounds same-origin redirects of original reads.
const maxRedirects = 3

// Client is the Moebooru adapter. It is safe for concurrent use.
type Client struct {
	instance booru.InstanceID
	endpoint *url.URL
	username string
	apiKey   string

	api    *http.Client // reads: pooled connections, no redirects
	upload *http.Client // uploads: one fresh connection per request, no redirects
	files  *http.Client // originals: same-origin redirects only, no credentials

	requestTimeout, uploadTimeout       time.Duration
	maxUpload, maxOriginal, maxResponse int64
}

var _ booru.Client = (*Client)(nil)

var (
	errForeignRedirect  = errors.New("redirect to another origin refused")
	errTooManyRedirects = errors.New("too many redirects")
)

// New builds the adapter from validated client settings (config.Load with
// DependencyBooru). It re-checks the settings it relies on and refuses a
// disabled or non-moebooru configuration.
func New(cfg config.BooruConfig) (*Client, error) {
	if !cfg.Enabled {
		return nil, errors.New("moebooru: booru.enabled is false")
	}
	if cfg.Adapter != config.BooruAdapterMoebooru {
		return nil, fmt.Errorf("moebooru: booru.adapter %q is not supported", cfg.Adapter)
	}
	ep, err := config.ValidateBooruURL(cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("moebooru: booru.endpoint: %w", err)
	}
	if cfg.InstanceID == "" || cfg.Auth.Username == "" || cfg.Auth.APIKey.Empty() {
		return nil, errors.New("moebooru: booru.instance_id, booru.auth.username and booru.auth.api_key are required")
	}
	h := cfg.HTTP
	if h.ConnectTimeout <= 0 || h.RequestTimeout <= 0 || h.UploadTimeout <= 0 ||
		h.MaxUploadBytes <= 0 || h.MaxOriginalBytes <= 0 || h.MaxResponseBytes <= 0 {
		return nil, errors.New("moebooru: booru.http timeouts and limits must be positive")
	}
	var tc *tls.Config
	if ep.Scheme == "https" {
		tc = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.TLS.ServerName}
		if !cfg.TLS.CA.Empty() {
			m := config.TLSMaterial{CA: []byte(cfg.TLS.CA.Reveal())}
			pool, err := m.CertPool()
			if err != nil {
				return nil, fmt.Errorf("moebooru: booru.tls.ca: %w", err)
			}
			tc.RootCAs = pool
		}
	} else if !cfg.TLS.CA.Empty() || cfg.TLS.CAFile != "" || cfg.TLS.ServerName != "" {
		return nil, errors.New("moebooru: booru.tls settings require an https endpoint")
	}
	ep.Path = strings.TrimRight(ep.Path, "/")
	ep.RawPath = ""

	c := &Client{
		instance: booru.InstanceID(cfg.InstanceID), endpoint: ep,
		username: cfg.Auth.Username, apiKey: cfg.Auth.APIKey.Reveal(),
		requestTimeout: h.RequestTimeout, uploadTimeout: h.UploadTimeout,
		maxUpload: h.MaxUploadBytes, maxOriginal: h.MaxOriginalBytes, maxResponse: h.MaxResponseBytes,
	}
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.api = &http.Client{Transport: newTransport(h.ConnectTimeout, tc, false), CheckRedirect: noRedirect}
	c.upload = &http.Client{Transport: newTransport(h.ConnectTimeout, tc, true), CheckRedirect: noRedirect}
	c.files = &http.Client{Transport: c.api.Transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return errTooManyRedirects
		}
		if !sameOrigin(req.URL, c.endpoint) {
			return errForeignRedirect
		}
		return nil
	}}
	return c, nil
}

// newTransport builds a transport that dials only the endpoint (no
// environment proxy), bounded by connectTimeout for TCP connect and TLS
// handshake.
func newTransport(connectTimeout time.Duration, tc *tls.Config, fresh bool) *http.Transport {
	d := &net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}
	t := &http.Transport{
		Proxy:                  nil,
		DialContext:            d.DialContext,
		TLSClientConfig:        tc,
		TLSHandshakeTimeout:    connectTimeout,
		DisableCompression:     true,
		DisableKeepAlives:      fresh,
		MaxIdleConns:           8,
		MaxIdleConnsPerHost:    4,
		IdleConnTimeout:        30 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	}
	if tc != nil {
		t.TLSClientConfig = tc.Clone()
	}
	return t
}

// Close releases idle connections.
func (c *Client) Close() {
	for _, h := range []*http.Client{c.api, c.upload} {
		if t, ok := h.Transport.(*http.Transport); ok {
			t.CloseIdleConnections()
		}
	}
}

// Instance implements booru.Client.
func (c *Client) Instance() booru.InstanceID { return c.instance }

// redact removes the API key from s (defense in depth: no adapter message
// is built from a string that contains it).
func (c *Client) redact(s string) string {
	if c.apiKey == "" {
		return s
	}
	return strings.ReplaceAll(s, c.apiKey, "[REDACTED]")
}

func (c *Client) fail(class error, op string, status int, msg string, cause error) *Error {
	cause = stripURL(cause)
	if cause != nil {
		detail := c.redact(sanitize(cause.Error()))
		if msg == "" {
			msg = detail
		} else {
			msg += ": " + detail
		}
		// Keep the chain for errors.Is (context errors, net errors) but
		// never a *url.Error.
	}
	return newError(class, op, status, c.redact(msg), cause)
}

func (c *Client) apiURL(p string, q url.Values) *url.URL {
	u := *c.endpoint
	u.Path = c.endpoint.Path + p
	u.RawQuery = q.Encode()
	return &u
}

// ---- Upload ----------------------------------------------------------------

// Upload implements booru.Client: POST {endpoint}/post/create.json with a
// multipart body (username, api_key, post[tags], post[rating],
// post[source], post[file]) of exactly the declared length.
//
// Before sending: an invalid request is ErrInvalidInput, Size above
// booru.http.max_upload_bytes ErrTooLarge. Responses: 200 with success and
// post_id is a new post; 423 with post_id a duplicate (upstream merged the
// submitted tags into it); 403 ErrUnauthorized; 420 and 424
// ErrInvalidInput; 421 ErrThrottled; 413 ErrTooLarge. Any other response,
// an unparsable 200/423 body, or a transport failure (timeout, reset)
// after the transport began reading the request body is ErrUncertain. A
// failure before the transport tried to read the body (connection
// refused, DNS, TLS handshake) is ErrUnavailable. A body that yields fewer or more than Size
// bytes aborts the request before it is complete (Content-Length is
// exact, so upstream never processes it) and is ErrInvalidInput.
func (c *Client) Upload(ctx context.Context, req booru.UploadRequest) (booru.UploadResult, error) {
	const op = "upload"
	if err := ValidateUpload(req, c.maxUpload); err != nil {
		return booru.UploadResult{}, err
	}
	name, _ := fileName(req.Filename)

	var head bytes.Buffer
	mw := multipart.NewWriter(&head)
	fields := [][2]string{{"username", c.username}, {"api_key", c.apiKey}}
	if len(req.Tags) > 0 {
		fields = append(fields, [2]string{"post[tags]", strings.Join(req.Tags, " ")})
	}
	if req.Rating != "" {
		fields = append(fields, [2]string{"post[rating]", string(req.Rating)})
	}
	if req.Source != "" {
		fields = append(fields, [2]string{"post[source]", req.Source})
	}
	for _, f := range fields {
		if err := mw.WriteField(f[0], f[1]); err != nil {
			return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, 0, "build form", nil)
		}
	}
	ph := make(textproto.MIMEHeader)
	ph.Set("Content-Disposition", fmt.Sprintf(`form-data; name="post[file]"; filename="%s"`, name))
	ph.Set("Content-Type", "application/octet-stream")
	if _, err := mw.CreatePart(ph); err != nil {
		return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, 0, "build form", nil)
	}
	prefixLen := head.Len()
	if err := mw.Close(); err != nil {
		return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, 0, "build form", nil)
	}
	all := head.Bytes()
	prefix, suffix := all[:prefixLen], all[prefixLen:]

	src := &exactReader{r: req.Body, left: req.Size}
	body := &trackingReader{r: io.MultiReader(bytes.NewReader(prefix), src, bytes.NewReader(suffix))}

	ctx, cancel := context.WithTimeout(ctx, c.uploadTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL("/post/create.json", nil).String(), body)
	if err != nil {
		return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.ContentLength = int64(len(prefix)) + req.Size + int64(len(suffix))
	hr.GetBody = nil
	hr.Header.Set("Content-Type", mw.FormDataContentType())
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)

	resp, err := c.upload.Do(hr)
	if err != nil {
		// The transport may still read the body after Do returned: seal
		// it so the classification below cannot be overtaken.
		started := body.seal()
		switch srcErr := src.failure(); {
		case srcErr != nil:
			return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, 0, "request body", srcErr)
		case !started:
			return booru.UploadResult{}, c.fail(booru.ErrUnavailable, op, 0, "", err)
		default:
			return booru.UploadResult{}, c.fail(booru.ErrUncertain, op, 0, "request body may have been sent", err)
		}
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, c.maxResponse)

	switch resp.StatusCode {
	case http.StatusForbidden:
		return booru.UploadResult{}, c.fail(booru.ErrUnauthorized, op, resp.StatusCode, c.reason(raw), nil)
	case 420, 424:
		return booru.UploadResult{}, c.fail(booru.ErrInvalidInput, op, resp.StatusCode, c.reason(raw), nil)
	case 421:
		return booru.UploadResult{}, c.fail(booru.ErrThrottled, op, resp.StatusCode, c.reason(raw), nil)
	case http.StatusRequestEntityTooLarge:
		return booru.UploadResult{}, c.fail(booru.ErrTooLarge, op, resp.StatusCode, "", nil)
	case http.StatusOK, 423:
	default:
		return booru.UploadResult{}, c.fail(booru.ErrUncertain, op, resp.StatusCode, "unexpected status", nil)
	}
	if rerr != nil {
		return booru.UploadResult{}, c.fail(booru.ErrUncertain, op, resp.StatusCode, "response", rerr)
	}
	var cr struct {
		Success *bool `json:"success"`
		PostID  int64 `json:"post_id"`
	}
	if err := json.Unmarshal(raw, &cr); err != nil || cr.Success == nil || cr.PostID <= 0 {
		return booru.UploadResult{}, c.fail(booru.ErrUncertain, op, resp.StatusCode, "malformed response", nil)
	}
	if resp.StatusCode == http.StatusOK {
		if !*cr.Success {
			return booru.UploadResult{}, c.fail(booru.ErrUncertain, op, resp.StatusCode, "malformed response", nil)
		}
		return booru.UploadResult{PostID: cr.PostID}, nil
	}
	return booru.UploadResult{PostID: cr.PostID, Duplicate: true}, nil
}

// reason extracts the upstream "reason" of an error body (sanitized).
func (c *Client) reason(raw []byte) string {
	var r struct {
		Reason string `json:"reason"`
	}
	if json.Unmarshal(raw, &r) != nil || r.Reason == "" {
		return ""
	}
	return "upstream: " + c.redact(sanitize(r.Reason))
}

// exactReader yields exactly left bytes of r; a short or long source is an
// error (the request is then aborted before its last byte).
type exactReader struct {
	r    io.Reader
	left int64
	mu   sync.Mutex
	err  error
}

var (
	errShortBody = errors.New("body is shorter than the declared size")
	errLongBody  = errors.New("body is longer than the declared size")
)

func (e *exactReader) failure() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.err
}

func (e *exactReader) setFailure(err error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err == nil {
		e.err = err
	}
	return e.err
}

func (e *exactReader) Read(p []byte) (int, error) {
	if err := e.failure(); err != nil {
		return 0, err
	}
	if e.left <= 0 {
		var one [1]byte
		n, err := io.ReadFull(e.r, one[:])
		if n > 0 {
			return 0, e.setFailure(errLongBody)
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, e.setFailure(fmt.Errorf("read body: %w", err))
		}
		return 0, io.EOF
	}
	if int64(len(p)) > e.left {
		p = p[:e.left]
	}
	n, err := e.r.Read(p)
	e.left -= int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if e.left > 0 {
				return n, e.setFailure(errShortBody)
			}
			// Exactly Size bytes: extra bytes are checked on the next call.
			return n, nil
		}
		return n, e.setFailure(fmt.Errorf("read body: %w", err))
	}
	return n, nil
}

// errSealed ends a request body read after the upload was classified.
var errSealed = errors.New("request already finished")

// trackingReader records whether the transport has attempted to read the
// request body: before that nothing but headers could have reached the
// Booru, and upstream cannot act on a request without its body. Reads
// after seal fail.
type trackingReader struct {
	r       io.Reader
	mu      sync.Mutex
	started bool
	sealed  bool
}

func (t *trackingReader) Read(p []byte) (int, error) {
	t.mu.Lock()
	if t.sealed {
		t.mu.Unlock()
		return 0, errSealed
	}
	t.started = true
	t.mu.Unlock()
	return t.r.Read(p)
}

// seal stops further reads and reports whether any read was attempted.
func (t *trackingReader) seal() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sealed = true
	return t.started
}

// ---- Reads -------------------------------------------------------------------

// apiPost is one element of upstream post.json (v1 API).
type apiPost struct {
	ID        int64   `json:"id"`
	Tags      string  `json:"tags"`
	CreatedAt int64   `json:"created_at"`
	UpdatedAt int64   `json:"updated_at"`
	Change    int64   `json:"change"`
	Source    *string `json:"source"`
	MD5       string  `json:"md5"`
	FileSize  int64   `json:"file_size"`
	FileExt   string  `json:"file_ext"`
	FileURL   *string `json:"file_url"`
	Rating    string  `json:"rating"`
	Status    string  `json:"status"`
	Width     int     `json:"width"`
	Height    int     `json:"height"`
}

// splitTags splits Moebooru's space-separated tag string the way Moebooru
// does (Ruby scan(/\S+/), cached_tags joined with ' '): on ASCII whitespace
// only. strings.Fields would also split on Unicode spaces such as U+0085 or
// U+00A0, which Moebooru allows inside a tag, and record tags that do not
// exist upstream; such a tag is kept whole and validated by the caller.
func splitTags(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		switch r {
		case ' ', '\t', '\n', '\v', '\f', '\r':
			return true
		}
		return false
	})
}

func (p apiPost) post() (booru.Post, error) {
	if p.ID <= 0 {
		return booru.Post{}, errors.New("post without a positive id")
	}
	md5 := strings.ToLower(p.MD5)
	if !ValidMD5(md5) {
		return booru.Post{}, fmt.Errorf("post %d has no valid md5", p.ID)
	}
	out := booru.Post{
		ID: p.ID, MD5: md5, FileSize: p.FileSize, FileExt: p.FileExt,
		Width: p.Width, Height: p.Height, Rating: booru.Rating(p.Rating), Status: booru.PostStatus(p.Status),
		Tags: splitTags(p.Tags), Change: p.Change,
	}
	if p.Source != nil {
		out.Source = *p.Source
	}
	if p.FileURL != nil && out.Status != booru.PostDeleted {
		out.FileURL = *p.FileURL
	}
	if p.CreatedAt > 0 {
		out.CreatedAt = time.Unix(p.CreatedAt, 0).UTC()
	}
	if p.UpdatedAt > 0 {
		out.UpdatedAt = time.Unix(p.UpdatedAt, 0).UTC()
	}
	return out, nil
}

// getPosts runs an authenticated GET {endpoint}/post.json (v1 API: a JSON
// array of posts) and parses the result.
func (c *Client) getPosts(ctx context.Context, op string, tags string, limit int) ([]booru.Post, error) {
	raw, status, err := c.getPostJSON(ctx, op, tags, limit, nil)
	if err != nil {
		return nil, err
	}
	var list []apiPost
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	return c.parsePosts(op, status, list)
}

// parsePosts converts upstream posts (any malformed post fails the read).
func (c *Client) parsePosts(op string, status int, list []apiPost) ([]booru.Post, error) {
	out := make([]booru.Post, 0, len(list))
	for _, ap := range list {
		p, err := ap.post()
		if err != nil {
			return nil, c.fail(booru.ErrUnsupported, op, status, "malformed post", err)
		}
		out = append(out, p)
	}
	return out, nil
}

// getPostJSON runs an authenticated GET {endpoint}/post.json with the given
// tag query, limit and extra parameters and returns the bounded body of a
// 200 response. Credentials are query parameters (upstream is GET-only
// here).
func (c *Client) getPostJSON(ctx context.Context, op string, tags string, limit int, extra url.Values) ([]byte, int, error) {
	q := url.Values{}
	q.Set("username", c.username)
	q.Set("api_key", c.apiKey)
	if tags != "" {
		q.Set("tags", tags)
	}
	q.Set("limit", strconv.Itoa(limit))
	for k, v := range extra {
		q[k] = v
	}
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, c.apiURL("/post.json", q).String(), nil)
	if err != nil {
		return nil, 0, c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := c.api.Do(hr)
	if err != nil {
		return nil, 0, c.fail(booru.ErrUnavailable, op, 0, "", err)
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, c.maxResponse)
	if class := readStatusClass(resp.StatusCode); class != nil {
		return nil, resp.StatusCode, c.fail(class, op, resp.StatusCode, c.reason(raw), nil)
	}
	if rerr != nil {
		if errors.Is(rerr, errTooLarge) {
			return nil, resp.StatusCode, c.fail(booru.ErrTooLarge, op, resp.StatusCode, fmt.Sprintf("response exceeds %d bytes", c.maxResponse), nil)
		}
		return nil, resp.StatusCode, c.fail(booru.ErrUnavailable, op, resp.StatusCode, "response", rerr)
	}
	return raw, resp.StatusCode, nil
}

// readStatusClass classifies the status of a read; nil for 200.
func readStatusClass(status int) error {
	switch {
	case status == http.StatusOK:
		return nil
	case status == http.StatusForbidden || status == http.StatusUnauthorized:
		return booru.ErrUnauthorized
	case status == 421 || status == http.StatusTooManyRequests:
		return booru.ErrThrottled
	case status >= 500:
		return booru.ErrUnavailable
	default:
		// Includes 404 (post.json never answers 404 for missing posts:
		// the endpoint or format is wrong) and refused redirects.
		return booru.ErrUnsupported
	}
}

// Probe implements booru.Client: an authenticated GET post.json?limit=1.
// A rejected key is ErrUnauthorized (upstream answers 403 with an empty
// body; it never treats a bad key as anonymous).
func (c *Client) Probe(ctx context.Context) error {
	_, err := c.getPosts(ctx, "probe", "", 1)
	return err
}

// FindByMD5 implements booru.Client: post.json?tags=md5:<md5> deleted:all.
func (c *Client) FindByMD5(ctx context.Context, md5 string) ([]booru.Post, error) {
	if !ValidMD5(md5) {
		return nil, newError(booru.ErrInvalidInput, "find by md5", 0, "md5 must be 32 lower-case hex digits", nil)
	}
	posts, err := c.getPosts(ctx, "find by md5", "md5:"+md5+" deleted:all", findLimit)
	if err != nil {
		return nil, err
	}
	out := posts[:0]
	for _, p := range posts {
		if p.MD5 == md5 {
			out = append(out, p)
		}
	}
	return out, nil
}

// GetPosts implements booru.Client: post.json?tags=id:<a,b,...> deleted:all.
func (c *Client) GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error) {
	ids, err := ValidateIDs(ids)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	posts, err := c.getPosts(ctx, "get posts", idQuery(ids), len(ids))
	if err != nil {
		return nil, err
	}
	return keepRequested(posts, ids), nil
}

// idQuery is the tag query of a post ID list, deleted posts included.
func idQuery(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return "id:" + strings.Join(parts, ",") + " deleted:all"
}

// keepRequested keeps the first post of each requested ID (in response
// order) and drops everything else.
func keepRequested(posts []booru.Post, ids []int64) []booru.Post {
	want := make(map[int64]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	out := posts[:0]
	for _, p := range posts {
		if want[p.ID] {
			out = append(out, p)
			delete(want, p.ID)
		}
	}
	return out
}

// apiPostsV2 is the body of post.json?api_version=2&include_tags=1 at the
// pinned revision (PostController#index → Post.batch_api_data): the posts
// of the v1 API and, with include_tags=1, "tags": {name: type name} for the
// tags of those posts (Tag.batch_get_tag_types_for_posts). A tag type is
// null when upstream has no name for the stored type value. Pools and
// votes are only present when requested (never).
type apiPostsV2 struct {
	Posts *[]apiPost                  `json:"posts"`
	Tags  *map[string]json.RawMessage `json:"tags"`
}

// GetPostMetadata implements booru.Client: post.json?tags=id:<a,b,...>
// deleted:all&api_version=2&include_tags=1, with the bounds, credentials
// and error classes of GetPosts. The response must be the v2 object with
// both "posts" and "tags" (anything else is ErrUnsupported: an instance
// that ignores api_version or include_tags cannot report tag types). Tag
// types are returned exactly as reported, restricted to the tags of the
// returned posts: a null type is absent from the map (never inferred), a
// type that is neither a string nor null is a malformed response. Tag
// names and type names are passed through unchanged; they are untrusted
// data whose bounds the caller enforces. Upstream serves the types from
// its cache (up to one day old).
func (c *Client) GetPostMetadata(ctx context.Context, ids []int64) ([]booru.Post, booru.TagTypes, error) {
	const op = "get post metadata"
	ids, err := ValidateIDs(ids)
	if err != nil {
		return nil, nil, err
	}
	if len(ids) == 0 {
		return []booru.Post{}, booru.TagTypes{}, nil
	}
	raw, status, err := c.getPostJSON(ctx, op, idQuery(ids), len(ids),
		url.Values{"api_version": {"2"}, "include_tags": {"1"}})
	if err != nil {
		return nil, nil, err
	}
	var doc apiPostsV2
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Posts == nil || doc.Tags == nil {
		return nil, nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	posts, err := c.parsePosts(op, status, *doc.Posts)
	if err != nil {
		return nil, nil, err
	}
	posts = keepRequested(posts, ids)
	reported := make(map[string]string, len(*doc.Tags))
	for name, v := range *doc.Tags {
		var ty *string
		if err := json.Unmarshal(v, &ty); err != nil {
			return nil, nil, c.fail(booru.ErrUnsupported, op, status, "malformed tag type", nil)
		}
		if ty != nil {
			reported[name] = *ty
		}
	}
	types := booru.TagTypes{}
	for _, p := range posts {
		for _, t := range p.Tags {
			if ty, ok := reported[t]; ok {
				types[t] = ty
			}
		}
	}
	return posts, types, nil
}

// ---- Originals ---------------------------------------------------------------

// OpenOriginal implements booru.Client. p.FileURL is resolved against the
// configured endpoint; an absolute URL (or redirect) to any other origin is
// refused (ErrUnsupported). The request carries no credentials. A post
// without a file URL (deleted) and 404/410 are ErrNotFound; a body above
// booru.http.max_original_bytes is ErrTooLarge (up front from
// Content-Length, or while reading). The read is bounded by
// booru.http.request_timeout until the returned reader is closed.
func (c *Client) OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error) {
	const op = "GET original"
	if p.FileURL == "" {
		return nil, newError(booru.ErrNotFound, op, 0, "post has no file URL", nil)
	}
	u, err := c.resolveFileURL(p.FileURL)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		cancel()
		return nil, newError(booru.ErrUnsupported, op, 0, "invalid file URL", nil)
	}
	hr.Header.Set("User-Agent", userAgent)
	resp, err := c.files.Do(hr)
	if err != nil {
		cancel()
		for _, r := range []error{errForeignRedirect, errTooManyRedirects} {
			if errors.Is(err, r) {
				return nil, newError(booru.ErrUnsupported, op, 0, r.Error(), nil)
			}
		}
		return nil, c.fail(booru.ErrUnavailable, op, 0, "", err)
	}
	var class error
	switch s := resp.StatusCode; {
	case s == http.StatusOK:
	case s == http.StatusNotFound || s == http.StatusGone:
		class = booru.ErrNotFound
	case s == http.StatusForbidden || s == http.StatusUnauthorized:
		class = booru.ErrUnauthorized
	case s == 421 || s == http.StatusTooManyRequests:
		class = booru.ErrThrottled
	case s >= 500:
		class = booru.ErrUnavailable
	default:
		class = booru.ErrUnsupported
	}
	if class == nil && resp.ContentLength > c.maxOriginal {
		class = booru.ErrTooLarge
	}
	if class != nil {
		drainClose(resp.Body)
		cancel()
		return nil, newError(class, op, resp.StatusCode, "", nil)
	}
	return &originalBody{c: c, rc: resp.Body, left: c.maxOriginal, cancel: cancel}, nil
}

// resolveFileURL resolves a reported file URL against the endpoint and
// refuses other origins and user information.
func (c *Client) resolveFileURL(raw string) (*url.URL, error) {
	const op = "GET original"
	ref, err := url.Parse(raw)
	if err != nil || ref.User != nil || ref.Opaque != "" {
		return nil, newError(booru.ErrUnsupported, op, 0, "invalid file URL", nil)
	}
	u := c.endpoint.ResolveReference(ref)
	if !sameOrigin(u, c.endpoint) {
		return nil, newError(booru.ErrUnsupported, op, 0, "file URL is outside the configured endpoint origin", nil)
	}
	u.Fragment, u.RawFragment = "", ""
	return u, nil
}

// sameOrigin compares scheme, host and effective port.
func sameOrigin(a, b *url.URL) bool {
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			return p
		}
		if strings.EqualFold(u.Scheme, "https") {
			return "443"
		}
		return "80"
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Hostname(), b.Hostname()) && port(a) == port(b)
}

// originalBody bounds an original's body to maxOriginal bytes and releases
// the request context on Close.
type originalBody struct {
	c      *Client
	rc     io.ReadCloser
	left   int64
	cancel context.CancelFunc
	err    error
}

func (o *originalBody) Read(p []byte) (int, error) {
	if o.err != nil {
		return 0, o.err
	}
	if o.left <= 0 {
		var one [1]byte
		n, err := o.rc.Read(one[:])
		if n > 0 {
			o.err = newError(booru.ErrTooLarge, "GET original", 0, fmt.Sprintf("original exceeds %d bytes", o.c.maxOriginal), nil)
			return 0, o.err
		}
		if err == nil {
			// The source returned neither data nor an error at the
			// limit; report it instead of letting the caller spin.
			return 0, io.ErrNoProgress
		}
		if errors.Is(err, io.EOF) {
			return 0, io.EOF
		}
		o.err = o.c.fail(booru.ErrUnavailable, "GET original", 0, "read", err)
		return 0, o.err
	}
	if int64(len(p)) > o.left {
		p = p[:o.left]
	}
	n, err := o.rc.Read(p)
	o.left -= int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		o.err = o.c.fail(booru.ErrUnavailable, "GET original", 0, "read", err)
		return n, o.err
	}
	return n, err
}

func (o *originalBody) Close() error {
	err := o.rc.Close()
	o.cancel()
	return err
}

// ---- helpers -------------------------------------------------------------------

var errTooLarge = errors.New("response too large")

// readLimited reads r completely, failing with errTooLarge beyond limit.
func readLimited(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errTooLarge
	}
	return b, nil
}

// drainClose discards a bounded remainder (so the connection can be
// reused) and closes the body.
func drainClose(rc io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 64<<10))
	_ = rc.Close()
}
