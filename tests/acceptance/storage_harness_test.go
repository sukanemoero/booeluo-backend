package acceptance

// Process-level harness of the storage fault matrix (storage_faults_test.go,
// STORAGE.md). It extends the P0 harness (harness_test.go): the same
// disposable PostgreSQL/NATS, per-scenario database, real role processes,
// fault gates and TCP proxy, plus
//
//   - the worker-ingestion role (built here, next to the P0 binaries) and,
//     with storageOptions.metadata, the worker-metadata role (P1 B4; plans
//     p1-storage-v2 and p1-metadata-refresh-v1);
//   - a real Moebooru (pinned image, started by tests/acceptance/storage.sh)
//     reached only through booruProxy, an HTTP fault proxy that can drop,
//     hold, refuse or fake responses per request class (upload, post
//     lookup, original read);
//   - a direct Booru client (bypassing the proxy) for the evidence checks:
//     how many posts hold a given MD5, their status and served bytes;
//   - optional size-limited tmpfs staging (a real small filesystem) inside
//     an unprivileged user+mount namespace for the api and ingestion roles.
//
// Inputs (set by tests/acceptance/storage.sh), in addition to the P0 ones:
//
//	BOOELUO_TEST_STORAGE_ACCEPTANCE=1  gate (BOOELUO_TEST_ACCEPTANCE=1 is also required)
//	BOOELUO_ACC_BOORU_URL              Moebooru, direct (loopback), for evidence only
//	BOOELUO_ACC_BOORU_PROXY_ADDR       host:port the proxy listens on; Moebooru's
//	                                   url_base points here, so reported file URLs
//	                                   have the worker's endpoint origin
//	BOOELUO_ACC_BOORU_USER, BOOELUO_ACC_BOORU_API_KEY_FILE
//	                                   the Moebooru service account
//	BOOELUO_ACC_BOORU_CONTAINER        Moebooru container (outage scenarios; optional)
//
// The Moebooru instance is shared by all scenarios of a run (never reset):
// every scenario uploads images derived from a per-run random seed, so
// MD5 evidence never collides with another scenario's posts.

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
)

const (
	storagePlan     = "p1-storage-v1"
	storageV2Plan   = "p1-storage-v2"          // ingestion, then metadata (B4)
	refreshPlan     = "p1-metadata-refresh-v1" // POST /v1/jobs/{id}/metadata/refresh
	ingestionRole   = "worker-ingestion"
	ingestionApp    = "booeluo-worker-ingestion"
	metadataRole    = "worker-metadata"
	accBooruInst    = "acc-moebooru"
	ingestionMaxAtt = 8 // jobs.P1IngestionMaxAttempts
	metadataMaxAtt  = 6 // jobs.P1MetadataMaxAttempts
)

func storageEnabled() bool { return os.Getenv("BOOELUO_TEST_STORAGE_ACCEPTANCE") == "1" }

var (
	ingestionBuild    sync.Once
	ingestionBuildErr error
)

// storageRoles are the roles built by requireStorage besides the P0 ones.
var storageRoles = []string{ingestionRole, metadataRole}

// requireStorage skips without the storage gate and builds worker-ingestion
// and worker-metadata.
func requireStorage(t *testing.T) {
	t.Helper()
	if !storageEnabled() {
		t.Skip("BOOELUO_TEST_STORAGE_ACCEPTANCE=1 is required (run through tests/acceptance/storage.sh)")
	}
	requireAcc(t)
	for _, v := range []string{"BOOELUO_ACC_BOORU_URL", "BOOELUO_ACC_BOORU_PROXY_ADDR", "BOOELUO_ACC_BOORU_USER", "BOOELUO_ACC_BOORU_API_KEY_FILE"} {
		if os.Getenv(v) == "" {
			t.Fatalf("%s is required", v)
		}
	}
	// worker-ingestion clears every upload through the security gate
	// before the Booru (S2): the storage scenarios need a real clamd.
	if os.Getenv("BOOELUO_ACC_CLAMAV_ADDR") == "" {
		t.Fatal("BOOELUO_ACC_CLAMAV_ADDR (clamd host:port) is required: worker-ingestion scans every upload before storing it")
	}
	ingestionBuild.Do(func() {
		for _, role := range storageRoles {
			dst := filepath.Join(binDir, role)
			if _, err := os.Stat(dst); err == nil {
				continue
			}
			args := []string{"build"}
			if os.Getenv("BOOELUO_ACC_RACE") == "1" {
				args = append(args, "-race")
			}
			args = append(args, "-o", dst, "./cmd/"+role)
			cmd := exec.Command("go", args...)
			cmd.Dir = repoRoot()
			if out, err := cmd.CombinedOutput(); err != nil {
				ingestionBuildErr = fmt.Errorf("go build %s: %v\n%s", role, err, out)
				return
			}
		}
	})
	if ingestionBuildErr != nil {
		t.Fatal(ingestionBuildErr)
	}
}

// ---------------------------------------------------------------------------
// Unique images per run.

var (
	runSeedOnce sync.Once
	runSeed     uint64
	seedMu      sync.Mutex
	seedNext    uint64
)

// nextSeed returns a seed unique within this process and (with
// overwhelming probability) across runs against the same Moebooru.
func nextSeed() uint64 {
	runSeedOnce.Do(func() {
		var b [8]byte
		_, _ = rand.Read(b[:])
		runSeed = binary.LittleEndian.Uint64(b[:])
	})
	seedMu.Lock()
	defer seedMu.Unlock()
	seedNext++
	return runSeed ^ (seedNext * 0x9E3779B97F4A7C15)
}

// noiseImage returns w x h pixels of pseudo-random noise derived from seed.
func noiseImage(seed uint64, w, h int) *image.RGBA {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	x := seed | 1
	for i := 0; i < len(img.Pix); i += 4 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		img.Pix[i], img.Pix[i+1], img.Pix[i+2], img.Pix[i+3] = uint8(x), uint8(x>>8), uint8(x>>16), 255
	}
	return img
}

// uniquePNG returns a PNG (w x h noise) no other scenario uses.
func uniquePNG(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	must(t, png.Encode(&buf, noiseImage(nextSeed(), w, h)))
	return buf.Bytes()
}

// uniqueJPEGWithMetadata returns a baseline JPEG carrying a COM segment and
// a minimal EXIF APP1 segment (no orientation), which Moebooru strips: the
// stored original differs from the submitted bytes (transformed).
func uniqueJPEGWithMetadata(t *testing.T) []byte {
	t.Helper()
	img := noiseImage(nextSeed(), 24, 16)
	// Smooth it a little so the JPEG is not dominated by noise.
	for i := range img.Pix {
		if i%4 != 3 {
			img.Pix[i] = img.Pix[i]/4 + 96
		}
	}
	var enc bytes.Buffer
	must(t, jpeg.Encode(&enc, img, &jpeg.Options{Quality: 90}))
	raw := enc.Bytes()
	seg := func(marker byte, payload []byte) []byte {
		b := []byte{0xFF, marker, 0, 0}
		binary.BigEndian.PutUint16(b[2:], uint16(len(payload)+2))
		return append(b, payload...)
	}
	// TIFF header (little endian), IFD0 at offset 8 with zero entries.
	exif := append([]byte("Exif\x00\x00"), 'I', 'I', 42, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	out := append([]byte{}, raw[:2]...) // SOI
	out = append(out, seg(0xE1, exif)...)
	out = append(out, seg(0xFE, []byte("booeluo acceptance COM "+strconv.FormatUint(nextSeed(), 16)))...)
	return append(out, raw[2:]...)
}

func sha256Hex(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }
func md5Hex(b []byte) string    { s := md5.Sum(b); return hex.EncodeToString(s[:]) }

// ---------------------------------------------------------------------------
// Booru fault proxy.

type booruClass int

const (
	classUpload   booruClass = iota // POST /post/create(.json)
	classLookup                     // GET /post.json (FindByMD5, GetPosts, probe)
	classOriginal                   // GET /data/... (stored original read-back)
	classOther
	// classMetadata is the worker-metadata read (GET /post.json with
	// api_version=2&include_tags=1, GetPostMetadata); the ingestion worker
	// never sends include_tags, so its lookups stay classLookup.
	classMetadata
)

func (c booruClass) String() string {
	return [...]string{"upload", "lookup", "original", "other", "metadata"}[c]
}

type booruAction int

const (
	actPass         booruAction = iota
	actDropResponse             // forward, then close the connection without a response
	actHold                     // forward, hold the response until released (deliver or drop)
	actHoldRequest              // hold the request before forwarding until released (forward or drop)
	actRefuse                   // close the connection, nothing forwarded
	actUnavailable              // answer 503, nothing forwarded
	actNotFound                 // lookup: answer [], original: 404; nothing forwarded
	// actRewriteMD5 forwards and, for a 200 JSON answer, replaces every
	// post's "md5" with rewrittenMD5 (a post whose content was replaced in
	// the Booru, seen at the HTTP boundary; Moebooru itself is unchanged).
	actRewriteMD5
)

// rewrittenMD5 is the MD5 actRewriteMD5 reports (no stored image has it).
const rewrittenMD5 = "0123456789abcdef0123456789abcdef"

type booruRule struct {
	action booruAction
	once   bool // back to pass after one matching request
}

// heldRequest is one request (or response) the proxy holds.
type heldRequest struct {
	class   booruClass
	release chan bool // true: deliver/forward, false: drop
}

type booruProxy struct {
	t         *testing.T
	upstream  *url.URL
	ln        net.Listener
	srv       *http.Server
	hc        *http.Client
	mu        sync.Mutex
	rules     map[booruClass]booruRule
	seen      map[booruClass]int
	forwarded map[booruClass]int
	log       []string
	held      chan *heldRequest
}

// newBooruProxy listens on BOOELUO_ACC_BOORU_PROXY_ADDR (the origin
// Moebooru generates file URLs for) and forwards to BOOELUO_ACC_BOORU_URL.
func newBooruProxy(t *testing.T) *booruProxy {
	t.Helper()
	up, err := url.Parse(os.Getenv("BOOELUO_ACC_BOORU_URL"))
	must(t, err)
	var ln net.Listener
	waitFor(t, "booru proxy address free", 15*time.Second, func() bool {
		ln, err = net.Listen("tcp", os.Getenv("BOOELUO_ACC_BOORU_PROXY_ADDR"))
		return err == nil
	})
	p := &booruProxy{t: t, upstream: up, ln: ln, rules: map[booruClass]booruRule{}, seen: map[booruClass]int{},
		forwarded: map[booruClass]int{}, held: make(chan *heldRequest, 16),
		hc: &http.Client{Timeout: 5 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	p.srv = &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = p.srv.Serve(ln) }()
	t.Cleanup(func() {
		// Release anything still held, then stop.
		for {
			select {
			case h := <-p.held:
				close(h.release)
				continue
			default:
			}
			break
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.srv.Shutdown(ctx)
		_ = p.srv.Close()
		if t.Failed() {
			t.Logf("booru proxy log:\n%s", strings.Join(p.events(), "\n"))
		}
	})
	return p
}

func (p *booruProxy) endpoint() string { return "http://" + p.ln.Addr().String() }

func (p *booruProxy) set(c booruClass, a booruAction, once bool) {
	p.mu.Lock()
	p.rules[c] = booruRule{action: a, once: once}
	p.mu.Unlock()
	p.note("rule %s=%d once=%v", c, a, once)
}

// passAll resets every rule.
func (p *booruProxy) passAll() {
	p.mu.Lock()
	p.rules = map[booruClass]booruRule{}
	p.mu.Unlock()
	p.note("rules reset (pass)")
}

func (p *booruProxy) count(c booruClass) (seen, forwarded int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seen[c], p.forwarded[c]
}

func (p *booruProxy) events() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string{}, p.log...)
}

func (p *booruProxy) note(f string, a ...any) {
	p.mu.Lock()
	p.log = append(p.log, time.Now().UTC().Format("15:04:05.000")+" "+fmt.Sprintf(f, a...))
	p.mu.Unlock()
}

// methods returns the "METHOD /path" of every request seen (no queries:
// they carry the API key).
func (p *booruProxy) methods() []string {
	var out []string
	for _, l := range p.events() {
		if i := strings.Index(l, " req "); i >= 0 {
			out = append(out, l[i+5:])
		}
	}
	return out
}

// waitHeld waits for the next held request or response of class c.
func (p *booruProxy) waitHeld(c booruClass, timeout time.Duration) *heldRequest {
	p.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case h := <-p.held:
			if h.class == c {
				return h
			}
			// Not ours: let it through.
			h.release <- true
		case <-deadline:
			p.t.Fatalf("no %s held within %s; proxy log:\n%s", c, timeout, strings.Join(p.events(), "\n"))
			return nil
		}
	}
}

// rewriteMD5 replaces the "md5" of every post in a post.json answer (v1:
// a list; v2: {"posts": [...], ...}) with rewrittenMD5 and returns the new
// body and the number of posts changed. Numbers are kept verbatim.
func rewriteMD5(body []byte) ([]byte, int, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, 0, err
	}
	var posts []any
	switch t := v.(type) {
	case []any:
		posts = t
	case map[string]any:
		posts, _ = t["posts"].([]any)
	}
	n := 0
	for _, p := range posts {
		if m, ok := p.(map[string]any); ok {
			if _, ok := m["md5"]; ok {
				m["md5"] = rewrittenMD5
				n++
			}
		}
	}
	out, err := json.Marshal(v)
	return out, n, err
}

func classify(r *http.Request) booruClass {
	switch {
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/post/create"):
		return classUpload
	case r.Method == http.MethodGet && r.URL.Path == "/post.json" && r.URL.Query().Get("include_tags") == "1":
		return classMetadata
	case r.Method == http.MethodGet && r.URL.Path == "/post.json":
		return classLookup
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/data/"):
		return classOriginal
	}
	return classOther
}

func hijackClose(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if c, _, err := hj.Hijack(); err == nil {
			_ = c.Close()
			return
		}
	}
	panic(http.ErrAbortHandler)
}

func (p *booruProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c := classify(r)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		hijackClose(w)
		return
	}
	p.mu.Lock()
	p.seen[c]++
	n := p.seen[c]
	rule := p.rules[c]
	if rule.once && rule.action != actPass {
		delete(p.rules, c)
	}
	p.mu.Unlock()
	p.note("req %s %s", r.Method, r.URL.Path)
	switch rule.action {
	case actRefuse:
		p.note("%s#%d refused", c, n)
		hijackClose(w)
		return
	case actUnavailable:
		p.note("%s#%d answered 503", c, n)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	case actNotFound:
		p.note("%s#%d answered not found", c, n)
		if c == classLookup {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_, _ = w.Write([]byte("[]"))
			return
		}
		http.NotFound(w, r)
		return
	case actHoldRequest:
		h := &heldRequest{class: c, release: make(chan bool, 1)}
		p.note("%s#%d request HELD (not forwarded)", c, n)
		p.held <- h
		select {
		case ok := <-h.release:
			if !ok {
				p.note("%s#%d held request dropped", c, n)
				hijackClose(w)
				return
			}
			p.note("%s#%d held request forwarded", c, n)
		case <-r.Context().Done():
			p.note("%s#%d client went away while its request was held", c, n)
			return
		}
	}
	u := *p.upstream
	u.Path, u.RawQuery = r.URL.Path, r.URL.RawQuery
	req, err := http.NewRequest(r.Method, u.String(), bytes.NewReader(body))
	if err != nil {
		hijackClose(w)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := p.hc.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			// Nothing reached the Booru (it is down): answer like a
			// reverse proxy in front of a stopped service would.
			p.note("%s#%d upstream unreachable: 502", c, n)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		p.note("%s#%d upstream error after sending", c, n)
		hijackClose(w)
		return
	}
	rb, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	p.mu.Lock()
	p.forwarded[c]++
	p.mu.Unlock()
	p.note("%s#%d forwarded, upstream status %d", c, n, resp.StatusCode)
	switch rule.action {
	case actDropResponse:
		p.note("%s#%d response DROPPED", c, n)
		hijackClose(w)
		return
	case actRewriteMD5:
		if resp.StatusCode == http.StatusOK {
			if nb, k, err := rewriteMD5(rb); err == nil {
				rb = nb
				resp.Header.Del("Content-Length")
				p.note("%s#%d md5 of %d post(s) REWRITTEN", c, n, k)
			} else {
				p.note("%s#%d md5 rewrite failed: %v", c, n, err)
			}
		}
	case actHold:
		h := &heldRequest{class: c, release: make(chan bool, 1)}
		p.note("%s#%d response HELD", c, n)
		p.held <- h
		select {
		case ok := <-h.release:
			if !ok {
				p.note("%s#%d held response dropped", c, n)
				hijackClose(w)
				return
			}
			p.note("%s#%d held response delivered", c, n)
		case <-r.Context().Done():
			p.note("%s#%d client went away while its response was held", c, n)
			return
		}
	}
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(rb)
}

// ---------------------------------------------------------------------------
// Direct Booru evidence (bypasses the proxy).

type booruDirect struct {
	t    *testing.T
	c    *moebooru.Client
	base string
}

func newBooruDirect(t *testing.T) *booruDirect {
	t.Helper()
	key, err := os.ReadFile(os.Getenv("BOOELUO_ACC_BOORU_API_KEY_FILE"))
	must(t, err)
	c, err := moebooru.New(config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: accBooruInst,
		Endpoint: os.Getenv("BOOELUO_ACC_BOORU_URL"),
		Auth:     config.BooruAuthConfig{Username: os.Getenv("BOOELUO_ACC_BOORU_USER"), APIKey: config.NewSecret(strings.TrimSpace(string(key)))},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: 5 * time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: time.Minute,
			MaxUploadBytes: 64 << 20, MaxOriginalBytes: 64 << 20, MaxResponseBytes: 4 << 20}})
	must(t, err)
	t.Cleanup(c.Close)
	return &booruDirect{t: t, c: c, base: strings.TrimRight(os.Getenv("BOOELUO_ACC_BOORU_URL"), "/")}
}

// byMD5 returns the posts whose stored MD5 is m.
func (b *booruDirect) byMD5(m string) []booru.Post {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ps, err := b.c.FindByMD5(ctx, m)
	must(b.t, err)
	return ps
}

// post returns post id (fails when missing).
func (b *booruDirect) post(id int64) booru.Post {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ps, err := b.c.GetPosts(ctx, []int64{id})
	must(b.t, err)
	if len(ps) != 1 {
		b.t.Fatalf("post %d: %d results", id, len(ps))
	}
	return ps[0]
}

// original reads a post's original directly (path of the reported URL).
func (b *booruDirect) original(p booru.Post) []byte {
	b.t.Helper()
	u, err := url.Parse(p.FileURL)
	must(b.t, err)
	resp, err := http.Get(b.base + u.EscapedPath())
	must(b.t, err)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b.t.Fatalf("original of post %d: HTTP %d", p.ID, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	must(b.t, err)
	return body
}

// ---------------------------------------------------------------------------
// Storage stack.

type storageOptions struct {
	uploadsMax, uploadsQuota int64
	maxSends                 int
	visibility               time.Duration
	uploadTimeout            time.Duration
	requestTimeout           time.Duration
	backoffBase, backoffMax  time.Duration
	lease                    time.Duration
	retention                time.Duration
	// failedUnsentRetention is the discard window of a failed upload that
	// never sent anything; default: the retention (so scenarios observe
	// the discard within their run).
	failedUnsentRetention time.Duration
	releaseTransformed    bool
	// stagingTmpfs > 0 puts the staging root on a tmpfs of that many bytes
	// inside a user+mount namespace; the api and worker-ingestion run in
	// it (a real small filesystem without root).
	stagingTmpfs int64
	// natsURL overrides the URL the roles use.
	natsURL string
	// concurrency is ingestion.worker.concurrency (default 1).
	concurrency int
	// handlerTimeout is ingestion.worker.handler_timeout (default 40s; it
	// must exceed uploadTimeout + requestTimeout).
	handlerTimeout time.Duration
	// metadata starts worker-metadata with the other roles (plans
	// p1-storage-v2 and p1-metadata-refresh-v1). Its retry backoff is
	// metaBackoffBase..metaBackoffMax (default 500ms..2s instead of the
	// shipped 30s..5m, so the step's 6 attempts end within seconds).
	metadata                        bool
	metaBackoffBase, metaBackoffMax time.Duration
}

type sstack struct {
	*stack
	o       storageOptions
	px      *booruProxy
	bd      *booruDirect
	client2 *apiClient
	admin   *apiClient // admin token as the request token
	nsPID   int        // namespace holder (stagingTmpfs)
}

const storageConfigTemplate = `log:
  level: info
  format: json
shutdown:
  timeout: 20s
health:
  heartbeat_interval: 1s
  stale_after: 3s
postgres:
  host: {{PGHOST}}
  port: {{PGPORT}}
  database: {{DB}}
  user: {{PGUSER}}
  sslmode: disable
  max_conns: {{MAXCONNS}}
  password_file: {{PGPASS}}
nats:
  url: {{NATSURL}}
  user: {{NATSUSER}}
  password_file: {{NATSPASS}}
  connect_timeout: 2s
  reconnect_wait: 500ms
  max_reconnects: 240
outbox:
  batch_size: 4
  poll_interval: 200ms
  publish_timeout: 2s
  claim_ttl: 10s
  max_attempts: 100
  backoff_base: 200ms
  backoff_max: 2s
coordinator:
  poll_interval: 200ms
  batch_size: 16
  reclaim_batch_size: 16
  stale_dispatch_after: 30s
  max_redispatches: 3
  retry_backoff_base: 200ms
  retry_backoff_max: 1s
worker:
  concurrency: 1
  lease_duration: 10s
  renew_interval: 2s
  handler_timeout: 30s
  store_timeout: 6s
  fetch_max_wait: 2s
  nak_delay: 1s
  drain_deadline: 3s
  retry_backoff_base: 200ms
  retry_backoff_max: 1s
  fixture_root: {{FIXTURES}}
  staging_root: {{STAGING}}
  max_input_bytes: 16777216
ingestion:
  worker:
    concurrency: {{CONCURRENCY}}
    lease_duration: {{LEASE}}
    renew_interval: 2s
    handler_timeout: {{HANDLER}}
    store_timeout: 6s
    fetch_max_wait: 2s
    nak_delay: 1s
    drain_deadline: 3s
    retry_backoff_base: {{BACKOFF}}
    retry_backoff_max: {{BACKOFFMAX}}
    staging_root: {{STAGING}}
    max_input_bytes: 16777216
  visibility_window: {{VISIBILITY}}
  max_sends: {{MAXSENDS}}
metadata:
  worker:
    concurrency: 1
    lease_duration: 10s
    renew_interval: 2s
    handler_timeout: 30s
    store_timeout: 6s
    fetch_max_wait: 2s
    nak_delay: 1s
    drain_deadline: 3s
    retry_backoff_base: {{METABACKOFF}}
    retry_backoff_max: {{METABACKOFFMAX}}
# The upload security gate of worker-ingestion: a real clamd, bounded so
# the gate budget (scan + 2 x connect + decode = 24s) plus the Booru
# timeouts stays below the default handler timeout (40s).
security:
  clamav: {network: tcp, address: {{CLAMAV}}, connect_timeout: 2s, scan_timeout: 10s, stream_max_bytes: 33554432}
  decoder: {timeout: 10s, isolation: best_effort}
booru:
  enabled: true
  adapter: moebooru
  instance_id: ` + accBooruInst + `
  endpoint: {{BOORU}}
  auth:
    username: {{BOORUUSER}}
    api_key_file: {{BOORUKEY}}
  http:
    connect_timeout: 2s
    request_timeout: {{REQTIMEOUT}}
    upload_timeout: {{UPTIMEOUT}}
api:
  listen_address: {{APIADDR}}
  principals:
    - name: admin
      role: admin
      token_file: {{ADMINTOKEN}}
    - name: client
      role: client
      token_file: {{CLIENTTOKEN}}
    - name: client2
      role: client
      token_file: {{CLIENT2TOKEN}}
  request_timeout: 10s
  # The refresh cooldown (P1 B5) is covered by the unit and integration
  # tests; the scenarios here refresh right after a metadata attempt.
  metadata_refresh_min_interval: 0s
  sse:
    poll_interval: 100ms
    keepalive_interval: 5s
  uploads:
    enabled: true
    max_bytes: {{UPMAX}}
    staging_root: {{STAGING}}
    quota_bytes: {{UPQUOTA}}
    # One client fills the global quota in the quota scenario; the
    # per-principal share (P1 B5) is covered by the unit and integration
    # tests.
    max_bytes_per_principal: {{UPQUOTA}}
    allowed_formats: [png, jpeg, ppm]
    cleanup:
      interval: 1s
      retention: {{RETENTION}}
      failed_unsent_retention: {{FAILEDRETENTION}}
      orphan_grace: 10m
      batch_size: 100
      release_transformed: {{RELEASETRANSFORMED}}
`

func dur(d, def time.Duration) string {
	if d <= 0 {
		d = def
	}
	return d.String()
}

// newStorageStack prepares a scenario (database, config, proxy); roles are
// started with up() or start*.
func newStorageStack(t *testing.T, o storageOptions) *sstack {
	t.Helper()
	requireStorage(t)
	if o.uploadsMax == 0 {
		o.uploadsMax = 4 << 20
	}
	if o.uploadsQuota == 0 {
		o.uploadsQuota = 64 << 20
	}
	if o.maxSends == 0 {
		o.maxSends = 3
	}
	if o.concurrency == 0 {
		o.concurrency = 1
	}
	base := newStack(t, stackOptions{natsURL: o.natsURL, uploadsMax: o.uploadsMax, uploadsQuota: o.uploadsQuota})
	s := &sstack{stack: base, o: o}
	s.px = newBooruProxy(t)
	s.bd = newBooruDirect(t)
	s.health[ingestionRole] = freeAddr(t)
	s.health[metadataRole] = freeAddr(t)
	secrets := filepath.Join(s.dir, "secrets")
	token2 := "acc0client2" + strings.Repeat("d", 40)
	must(t, os.WriteFile(filepath.Join(secrets, "client2"), []byte(token2+"\n"), 0o600))
	u, _ := url.Parse(os.Getenv("BOOELUO_ACC_PG_ADMIN_DSN"))
	r := strings.NewReplacer(
		"{{PGHOST}}", s.pgHost, "{{PGPORT}}", s.pgPort, "{{DB}}", s.db, "{{PGUSER}}", u.User.Username(),
		"{{PGPASS}}", filepath.Join(secrets, "pg"), "{{NATSURL}}", s.natsURL, "{{NATSUSER}}", os.Getenv("BOOELUO_ACC_NATS_USER"),
		"{{NATSPASS}}", filepath.Join(secrets, "nats"), "{{FIXTURES}}", s.fixtures, "{{STAGING}}", s.staging,
		"{{LEASE}}", dur(o.lease, 10*time.Second), "{{BACKOFF}}", dur(o.backoffBase, time.Second),
		"{{BACKOFFMAX}}", dur(o.backoffMax, 3*time.Second), "{{VISIBILITY}}", dur(o.visibility, 2*time.Second),
		"{{MAXSENDS}}", strconv.Itoa(o.maxSends), "{{BOORU}}", s.px.endpoint(), "{{CLAMAV}}", os.Getenv("BOOELUO_ACC_CLAMAV_ADDR"),
		"{{BOORUUSER}}", os.Getenv("BOOELUO_ACC_BOORU_USER"), "{{BOORUKEY}}", os.Getenv("BOOELUO_ACC_BOORU_API_KEY_FILE"),
		"{{REQTIMEOUT}}", dur(o.requestTimeout, 5*time.Second), "{{UPTIMEOUT}}", dur(o.uploadTimeout, 6*time.Second),
		"{{APIADDR}}", s.apiAddr, "{{ADMINTOKEN}}", filepath.Join(secrets, "admin"), "{{CLIENTTOKEN}}", filepath.Join(secrets, "client"),
		"{{CLIENT2TOKEN}}", filepath.Join(secrets, "client2"), "{{UPMAX}}", strconv.FormatInt(o.uploadsMax, 10),
		"{{UPQUOTA}}", strconv.FormatInt(o.uploadsQuota, 10), "{{RETENTION}}", dur(o.retention, time.Minute),
		"{{FAILEDRETENTION}}", dur(o.failedUnsentRetention, max(o.retention, time.Minute)),
		"{{RELEASETRANSFORMED}}", strconv.FormatBool(o.releaseTransformed),
		"{{HANDLER}}", dur(o.handlerTimeout, 40*time.Second), "{{CONCURRENCY}}", strconv.Itoa(o.concurrency),
		"{{MAXCONNS}}", strconv.Itoa(2*o.concurrency+6),
		"{{METABACKOFF}}", dur(o.metaBackoffBase, 500*time.Millisecond), "{{METABACKOFFMAX}}", dur(o.metaBackoffMax, 2*time.Second))
	must(t, os.WriteFile(s.cfgPath, []byte(r.Replace(storageConfigTemplate)), 0o600))
	s.client2 = newAPIClient(t, "http://"+s.apiAddr, token2, s.tokens[1])
	s.admin = newAPIClient(t, "http://"+s.apiAddr, s.tokens[1], s.tokens[1])
	if o.stagingTmpfs > 0 {
		s.startNamespace(o.stagingTmpfs)
	}
	return s
}

// up migrates and starts api, coordinator, outbox and worker-ingestion
// (no embedding worker: the storage plans have no embedding step), plus
// worker-metadata with storageOptions.metadata.
func (s *sstack) up() {
	s.t.Helper()
	s.migrate()
	rs := []string{"api", "coordinator", "outbox", ingestionRole}
	if s.o.metadata {
		rs = append(rs, metadataRole)
	}
	for _, r := range rs {
		s.startRole(r)
	}
	for _, r := range rs {
		s.waitReady(r)
	}
}

// inNamespace reports whether role runs inside the tmpfs namespace.
func (s *sstack) inNamespace(role string) bool {
	return s.nsPID > 0 && (role == "api" || strings.HasPrefix(role, ingestionRole))
}

// startRole starts a role, inside the staging namespace when configured.
func (s *sstack) startRole(role string) *proc {
	s.t.Helper()
	if !s.inNamespace(role) {
		return s.start(role)
	}
	return s.startNamed(role, role, nil)
}

// startNamed starts an additional instance of role registered as name
// (e.g. a second ingestion worker), with its own readiness listener.
func (s *sstack) startNamed(role, name string, env []string) *proc {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.procs[name]; old != nil && !old.exited() {
		s.t.Fatalf("%s is still running", name)
	}
	if s.health[name] == "" && role != "api" {
		s.health[name] = freeAddr(s.t)
	}
	n := 0
	var logPath string
	for {
		n++
		logPath = filepath.Join(s.dir, fmt.Sprintf("%s.%d.log", name, n))
		if _, err := os.Stat(logPath); os.IsNotExist(err) {
			break
		}
	}
	f, err := os.Create(logPath)
	must(s.t, err)
	bin := filepath.Join(binDir, role)
	var cmd *exec.Cmd
	if s.inNamespace(role) {
		cmd = exec.Command("nsenter", "-t", strconv.Itoa(s.nsPID), "-U", "-m", "--preserve-credentials", bin, "-config", s.cfgPath)
	} else {
		cmd = exec.Command(bin, "-config", s.cfgPath)
	}
	cmd.Env = append(os.Environ(), "BOOELUO_CONFIG=")
	if a := s.health[name]; a != "" {
		cmd.Env = append(cmd.Env, "BOOELUO_HEALTH_LISTEN_ADDRESS="+a)
	}
	cmd.Env = append(cmd.Env, s.extraEnv[role]...)
	cmd.Env = append(cmd.Env, env...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(s.t, cmd.Start())
	p := &proc{role: role, cmd: cmd, log: logPath, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		_ = f.Close()
		close(p.done)
	}()
	s.procs[name] = p
	s.t.Cleanup(func() {
		if !p.exited() {
			_ = p.cmd.Process.Signal(syscall.SIGCONT)
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if b, _ := os.ReadFile(logPath); bytes.Contains(b, []byte("WARNING: DATA RACE")) {
			s.t.Errorf("%s reported a data race (see %s)", name, filepath.Base(logPath))
		}
		if s.t.Failed() {
			b, _ := os.ReadFile(logPath)
			if len(b) > 8000 {
				b = b[len(b)-8000:]
			}
			s.t.Logf("---- %s log (tail) ----\n%s", filepath.Base(logPath), b)
		}
	})
	return p
}

// waitReadyNamed waits for an additional instance's readiness listener.
func (s *sstack) waitReadyNamed(name string) {
	s.t.Helper()
	waitFor(s.t, name+" ready", 90*time.Second, func() bool {
		if p := s.procs[name]; p != nil && p.exited() {
			s.t.Fatalf("%s exited during startup: %v", name, p.err)
		}
		resp, err := http.Get("http://" + s.health[name] + "/health/ready")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
}

// killNamed sends SIGKILL to a named instance and terminates its sessions
// (see stack.crash).
func (s *sstack) crashNamed(name string) {
	s.t.Helper()
	p := s.procs[name]
	_ = p.cmd.Process.Signal(syscall.SIGCONT)
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		s.t.Fatalf("%s did not die", name)
	}
	if p.role == ingestionRole {
		// Only the sessions of this process are known to be dead: wait
		// until PostgreSQL notices (no other instance may be killed).
		time.Sleep(500 * time.Millisecond)
	}
}

// startNamespace creates the user+mount namespace with a tmpfs of size
// bytes mounted on the staging root (held by a sleeping process).
func (s *sstack) startNamespace(size int64) {
	s.t.Helper()
	if _, err := exec.LookPath("unshare"); err != nil {
		s.t.Skip("unshare (util-linux) is not available")
	}
	cmd := exec.Command("unshare", "--user", "--map-root-user", "--mount", "sh", "-c",
		`mount -t tmpfs -o size="$1",mode=0700 tmpfs "$0" && exec sleep 100000`, s.staging, strconv.FormatInt(size, 10))
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	must(s.t, cmd.Start())
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	s.t.Cleanup(func() { _ = cmd.Process.Kill(); <-done })
	s.nsPID = cmd.Process.Pid
	waitFor(s.t, "tmpfs staging namespace", 10*time.Second, func() bool {
		select {
		case <-done:
			s.t.Skipf("cannot create a user+mount namespace with tmpfs (unprivileged user namespaces disabled?): %s", out.String())
		default:
		}
		o, err := s.nsExec("sh", "-c", `stat -f -c %T "$0"`, s.staging)
		return err == nil && strings.TrimSpace(o) == "tmpfs"
	})
}

// nsExec runs a command inside the staging namespace.
func (s *sstack) nsExec(args ...string) (string, error) {
	full := append([]string{"-t", strconv.Itoa(s.nsPID), "-U", "-m", "--preserve-credentials"}, args...)
	out, err := exec.Command("nsenter", full...).CombinedOutput()
	return string(out), err
}

// stagedFiles lists finalized staged files ("<shard>/<key>.<ext>" -> size)
// and the temporary files, wherever the staging root lives.
func (s *sstack) stagedFiles() (files map[string]int64, temps []string) {
	s.t.Helper()
	files = map[string]int64{}
	var listing string
	if s.nsPID > 0 {
		o, err := s.nsExec("find", s.staging, "-type", "f", "-printf", "%P %s\n")
		if err != nil {
			s.t.Fatalf("list staging in namespace: %v %s", err, o)
		}
		listing = o
	} else {
		o, err := exec.Command("find", s.staging, "-type", "f", "-printf", "%P %s\n").CombinedOutput()
		if err != nil {
			s.t.Fatalf("list staging: %v %s", err, o)
		}
		listing = string(o)
	}
	for _, l := range strings.Split(strings.TrimSpace(listing), "\n") {
		if l == "" {
			continue
		}
		name, size, _ := strings.Cut(l, " ")
		n, _ := strconv.ParseInt(size, 10, 64)
		if strings.HasPrefix(name, ".tmp/") {
			temps = append(temps, name)
			continue
		}
		files[name] = n
	}
	return files, temps
}

// ---------------------------------------------------------------------------
// API helpers.

// storageJob is the job snapshot with its storage object.
type storageJob struct {
	ID                string  `json:"id"`
	State             string  `json:"state"`
	PlanVersion       string  `json:"plan_version"`
	RetryCount        int     `json:"retry_count"`
	CancelRequestedAt *string `json:"cancel_requested_at"`
	Asset             struct {
		ID       string `json:"id"`
		Revision int    `json:"revision"`
	} `json:"asset"`
	Steps []struct {
		Name        string `json:"name"`
		State       string `json:"state"`
		Attempt     int    `json:"attempt"`
		MaxAttempts int    `json:"max_attempts"`
		Error       *struct {
			Category string `json:"category"`
			Code     string `json:"code"`
		} `json:"error"`
	} `json:"steps"`
	Storage *struct {
		State            string  `json:"state"`
		BooruInstance    *string `json:"booru_instance"`
		PostID           *int64  `json:"post_id"`
		UploadSHA256     *string `json:"upload_sha256"`
		StoredSHA256     *string `json:"stored_sha256"`
		BooruMD5         *string `json:"booru_md5"`
		Transformed      *bool   `json:"transformed"`
		Provenance       *string `json:"provenance"`
		Staging          string  `json:"staging"`
		UnresolvedReason *string `json:"unresolved_reason"`
	} `json:"storage"`
	Input *struct {
		SourceType string `json:"source_type"`
		SHA256     string `json:"sha256"`
		Storage    string `json:"storage"`
		Permanent  bool   `json:"permanent"`
	} `json:"input"`
	// Metadata is the source metadata object (plans p1-storage-v2 and
	// p1-metadata-refresh-v1; absent for p1-storage-v1).
	Metadata *struct {
		State            string          `json:"state"`
		Version          *int            `json:"version"`
		LastSuccessAt    *string         `json:"last_success_at"`
		LastAttemptAt    *string         `json:"last_attempt_at"`
		ErrorCode        *string         `json:"error_code"`
		Digest           *string         `json:"digest"`
		ConflictBooruMD5 *string         `json:"conflict_booru_md5"`
		Snapshot         json.RawMessage `json:"snapshot"`
		SnapshotWithheld *string         `json:"snapshot_withheld"`
	} `json:"metadata"`
}

func (j storageJob) stepCode() string {
	if len(j.Steps) == 0 || j.Steps[0].Error == nil {
		return ""
	}
	return j.Steps[0].Error.Code
}

// step returns the state, attempt and error code of the named step ("" when
// the job has no such step).
func (j storageJob) step(name string) (state string, attempt int, code string) {
	for _, st := range j.Steps {
		if st.Name == name {
			if st.Error != nil {
				code = st.Error.Code
			}
			return st.State, st.Attempt, code
		}
	}
	return "", 0, ""
}

func (j storageJob) metadataState() string {
	if j.Metadata == nil {
		return ""
	}
	return j.Metadata.State
}

func (j storageJob) storageState() string {
	if j.Storage == nil {
		return ""
	}
	return j.Storage.State
}

func (j storageJob) String() string {
	b, _ := json.Marshal(j)
	return string(b)
}

func parseStorageJob(t *testing.T, r response) storageJob {
	t.Helper()
	var j storageJob
	if err := json.Unmarshal(r.body, &j); err != nil || j.ID == "" {
		t.Fatalf("job response %d %s: %v", r.code, r.body, err)
	}
	return j
}

func contentType(img []byte) string {
	if bytes.HasPrefix(img, []byte{0xFF, 0xD8}) {
		return "image/jpeg"
	}
	return "image/png"
}

// uploadStorage posts img with plan p1-storage-v1 and returns the raw
// response.
func (c *apiClient) uploadStorage(key string, img []byte) response {
	c.t.Helper()
	return c.uploadPlan(storagePlan, key, img)
}

// uploadPlan posts img with the given plan and returns the raw response.
func (c *apiClient) uploadPlan(plan, key string, img []byte) response {
	c.t.Helper()
	return c.do("POST", "/v1/uploads?plan="+plan, contentType(img), img, map[string]string{"Idempotency-Key": key})
}

// mustUploadV2 uploads with plan p1-storage-v2 and requires 202.
func (c *apiClient) mustUploadV2(key string, img []byte) storageJob {
	c.t.Helper()
	r := c.uploadPlan(storageV2Plan, key, img)
	if r.code != 202 {
		c.t.Fatalf("upload %s (%s) = %d %s", key, storageV2Plan, r.code, r.body)
	}
	j := parseStorageJob(c.t, r)
	if j.PlanVersion != storageV2Plan {
		c.t.Fatalf("upload %s: plan %q, want %s", key, j.PlanVersion, storageV2Plan)
	}
	return j
}

// refreshMetadata requests POST /v1/jobs/{id}/metadata/refresh.
func (c *apiClient) refreshMetadata(id, key string) response {
	c.t.Helper()
	return c.do("POST", "/v1/jobs/"+id+"/metadata/refresh", "", nil, map[string]string{"Idempotency-Key": key})
}

// mustUpload uploads with plan p1-storage-v1 and requires 202 (and the
// plan: the storage-only scenarios keep p1-storage-v1).
func (c *apiClient) mustUpload(key string, img []byte) storageJob {
	c.t.Helper()
	r := c.uploadStorage(key, img)
	if r.code != 202 {
		c.t.Fatalf("upload %s = %d %s", key, r.code, r.body)
	}
	j := parseStorageJob(c.t, r)
	if j.PlanVersion != storagePlan {
		c.t.Fatalf("upload %s: plan %q, want %s", key, j.PlanVersion, storagePlan)
	}
	return j
}

func (c *apiClient) storageJob(id string) storageJob {
	c.t.Helper()
	r := c.do("GET", "/v1/jobs/"+id, "", nil, nil)
	if r.code != 200 {
		c.t.Fatalf("GET job %s = %d %s", id, r.code, r.body)
	}
	return parseStorageJob(c.t, r)
}

// waitStorageJob polls until cond holds.
func (c *apiClient) waitStorageJob(id, what string, timeout time.Duration, cond func(storageJob) bool) storageJob {
	c.t.Helper()
	var j storageJob
	deadline := time.Now().Add(timeout)
	for {
		// Tolerate transient failures (a dependency restarting).
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		r, err := c.try(ctx, "GET", "/v1/jobs/"+id, c.token, "", nil, nil)
		cancel()
		switch {
		case err == nil && r.code == 200:
			j = parseStorageJob(c.t, r)
			if cond(j) {
				return j
			}
		case err == nil && r.code < 500:
			c.t.Fatalf("GET job %s = %d %s", id, r.code, r.body)
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("job %s: timed out after %s waiting for %s; last %s", id, timeout, what, j)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// waitTerminal waits for a terminal job state.
func (c *apiClient) waitTerminal(id string, timeout time.Duration) storageJob {
	c.t.Helper()
	return c.waitStorageJob(id, "terminal state", timeout, func(j storageJob) bool {
		return j.State == "succeeded" || j.State == "failed" || j.State == "canceled"
	})
}

func (c *apiClient) post(path string, body []byte) response {
	c.t.Helper()
	ct := ""
	if body != nil {
		ct = "application/json"
	}
	return c.do("POST", path, ct, body, nil)
}

// reconcile runs the admin storage reconcile (with the acknowledgement).
func (s *sstack) reconcile(id string) response {
	s.t.Helper()
	return s.admin.post("/v1/jobs/"+id+"/storage/reconcile", []byte(`{"acknowledge_duplicate_risk": true}`))
}

// ---------------------------------------------------------------------------
// Durable evidence.

type storageRow struct {
	state, uploadSHA, storedSHA, booruMD5, provenance, unresolved string
	transformed                                                   *bool
	released                                                      bool
	postID                                                        int64
	attempt                                                       int
	fencing                                                       int64
}

// same compares two rows by value (transformed is a pointer).
func (r storageRow) same(o storageRow) bool {
	rt, ot := r.transformed, o.transformed
	r.transformed, o.transformed = nil, nil
	return r == o && (rt == nil) == (ot == nil) && (rt == nil || *rt == *ot)
}

// waitPostgres waits until the scenario database accepts queries again
// (after a container restart the published port resets connections until
// the server is ready).
func (s *sstack) waitPostgres(timeout time.Duration) {
	s.t.Helper()
	waitFor(s.t, "PostgreSQL ready", timeout, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var one int
		return s.pool.QueryRow(ctx, "SELECT 1").Scan(&one) == nil
	})
	time.Sleep(time.Second)
}

// storageRowOf returns the asset_storage row of a job's revision (ok false
// when the ingestion never opened one).
func (s *sstack) storageRowOf(jobID string) (storageRow, bool) {
	s.t.Helper()
	if s.count(`SELECT count(*) FROM asset_storage st JOIN jobs j ON j.asset_id = st.asset_id AND j.asset_revision = st.asset_revision WHERE j.id = $1`, jobID) == 0 {
		return storageRow{}, false
	}
	var r storageRow
	var post *int64
	var attempt *int
	var fencing *int64
	var stored, m, prov, unres *string
	s.queryRow(`SELECT st.state, encode(st.upload_sha256, 'hex'), encode(st.stored_sha256, 'hex'), st.booru_md5, st.provenance,
	    st.unresolved_reason, st.transformed, st.staging_released, p.external_post_id, st.attempt, st.fencing_token
	  FROM asset_storage st JOIN jobs j ON j.asset_id = st.asset_id AND j.asset_revision = st.asset_revision
	  LEFT JOIN booru_posts p ON p.id = st.booru_post_id WHERE j.id = $1`, []any{jobID},
		&r.state, &r.uploadSHA, &stored, &m, &prov, &unres, &r.transformed, &r.released, &post, &attempt, &fencing)
	deref := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	r.storedSHA, r.booruMD5, r.provenance, r.unresolved = deref(stored), deref(m), deref(prov), deref(unres)
	if post != nil {
		r.postID = *post
	}
	if attempt != nil {
		r.attempt = *attempt
	}
	if fencing != nil {
		r.fencing = *fencing
	}
	return r, true
}

type opRow struct {
	state             string
	sendCount         int
	sinceReconcile    int
	reconcileCount    int
	externalPostID    int64
	provenance, errCd string
	fencing           int64
}

// opRowOf returns the upload operation of a job's revision.
func (s *sstack) opRowOf(jobID string) (opRow, bool) {
	s.t.Helper()
	if s.count(`SELECT count(*) FROM booru_upload_operations o JOIN jobs j ON j.asset_id = o.asset_id AND j.asset_revision = o.asset_revision WHERE j.id = $1`, jobID) == 0 {
		return opRow{}, false
	}
	var r opRow
	var post, fencing *int64
	var prov, code *string
	s.queryRow(`SELECT o.state, o.send_count, o.sends_since_reconcile, o.reconcile_count, o.external_post_id, o.provenance, o.error_code, o.last_fencing_token
	  FROM booru_upload_operations o JOIN jobs j ON j.asset_id = o.asset_id AND j.asset_revision = o.asset_revision WHERE j.id = $1`,
		[]any{jobID}, &r.state, &r.sendCount, &r.sinceReconcile, &r.reconcileCount, &post, &prov, &code, &fencing)
	if post != nil {
		r.externalPostID = *post
	}
	if prov != nil {
		r.provenance = *prov
	}
	if code != nil {
		r.errCd = *code
	}
	if fencing != nil {
		r.fencing = *fencing
	}
	return r, true
}

// stagedRef returns the staging reference (relative path) of a job's input.
func (s *sstack) stagedRef(jobID string) string {
	s.t.Helper()
	var ref string
	s.queryRow(`SELECT r.storage_ref FROM asset_revisions r JOIN jobs j ON j.asset_id = r.asset_id AND j.asset_revision = r.revision WHERE j.id = $1`,
		[]any{jobID}, &ref)
	return ref
}

// stagedPresent reports whether the job's staged file exists.
func (s *sstack) stagedPresent(jobID string) bool {
	s.t.Helper()
	files, _ := s.stagedFiles()
	_, ok := files[s.stagedRef(jobID)]
	return ok
}

// stepRow returns the ingestion step's state, attempt and fencing token.
func (s *sstack) stepRow(jobID string) (state string, attempt int, fencing int64) {
	s.t.Helper()
	var f *int64
	s.queryRow(`SELECT state, attempt, fencing_token FROM job_steps WHERE job_id = $1`, []any{jobID}, &state, &attempt, &f)
	if f != nil {
		fencing = *f
	}
	return
}

// assertStored checks the full storage evidence of a stored job: verified
// record, the post exists exactly once for its MD5, is active, and serves
// the bytes the record names; the upload hash is the submitted content.
func (s *sstack) assertStored(j storageJob, submitted []byte) storageRow {
	s.t.Helper()
	row, ok := s.storageRowOf(j.ID)
	if !ok || row.state != "stored" {
		s.t.Fatalf("job %s: storage row %+v (present %v), want stored", j.ID, row, ok)
	}
	if row.uploadSHA != sha256Hex(submitted) {
		s.t.Fatalf("upload_sha256 %s, submitted %s", row.uploadSHA, sha256Hex(submitted))
	}
	posts := s.bd.byMD5(row.booruMD5)
	if len(posts) != 1 || posts[0].ID != row.postID {
		s.t.Fatalf("posts with md5 %s: %+v, want exactly post %d", row.booruMD5, posts, row.postID)
	}
	if posts[0].Status != booru.PostActive {
		s.t.Fatalf("post %d status %s", row.postID, posts[0].Status)
	}
	orig := s.bd.original(posts[0])
	if sha256Hex(orig) != row.storedSHA || md5Hex(orig) != row.booruMD5 {
		s.t.Fatalf("served original sha256 %s md5 %s, record %s %s", sha256Hex(orig), md5Hex(orig), row.storedSHA, row.booruMD5)
	}
	if row.transformed == nil || *row.transformed != (row.storedSHA != row.uploadSHA) {
		s.t.Fatalf("transformed %v with upload %s stored %s", row.transformed, row.uploadSHA, row.storedSHA)
	}
	return row
}

// postsFor returns the posts holding the submitted bytes unchanged.
func (s *sstack) postsFor(submitted []byte) []booru.Post { return s.bd.byMD5(md5Hex(submitted)) }

// ingestionConsumer returns the worker-ingestion consumer state.
func (s *sstack) ingestionConsumer() *jetstream.ConsumerInfo {
	s.t.Helper()
	nc := s.natsConn()
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(s.t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := js.Consumer(ctx, natsjs.JobsStream, natsjs.IngestionConsumer)
	must(s.t, err)
	info, err := c.Info(ctx)
	must(s.t, err)
	return info
}

// jobsStreamExists reports whether the jobs stream exists.
func (s *sstack) jobsStreamExists() bool {
	s.t.Helper()
	nc := s.natsConn()
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(s.t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = js.Stream(ctx, natsjs.JobsStream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return false
	}
	must(s.t, err)
	return true
}

// logContains reports whether any log of the named instance contains substr.
func (s *sstack) logContains(name, substr string) bool {
	s.t.Helper()
	matches, _ := filepath.Glob(filepath.Join(s.dir, name+".*.log"))
	for _, m := range matches {
		if b, err := os.ReadFile(m); err == nil && bytes.Contains(b, []byte(substr)) {
			return true
		}
	}
	return false
}

// booruContainer returns the Moebooru container control (skips without it).
func booruContainer(t *testing.T) (containers, string) {
	t.Helper()
	c := containerControl(t)
	name := os.Getenv("BOOELUO_ACC_BOORU_CONTAINER")
	if name == "" {
		t.Skip("BOOELUO_ACC_BOORU_CONTAINER is not set; skipping the Moebooru outage scenario")
	}
	return c, name
}

// waitBooruUp waits until Moebooru answers directly (after a restart).
func waitBooruUp(t *testing.T, timeout time.Duration) {
	t.Helper()
	base := strings.TrimRight(os.Getenv("BOOELUO_ACC_BOORU_URL"), "/")
	waitFor(t, "Moebooru answering", timeout, func() bool {
		resp, err := http.Get(base + "/post.json?limit=1")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
}

// assertNoBooruWrites fails when anything but uploads and reads reached
// the Booru through the proxy (no deletion, no edit).
func (s *sstack) assertNoBooruWrites() {
	s.t.Helper()
	for _, m := range s.px.methods() {
		method, path, _ := strings.Cut(m, " ")
		if method == http.MethodGet || (method == http.MethodPost && strings.HasPrefix(path, "/post/create")) {
			continue
		}
		s.t.Fatalf("unexpected Booru request %q (only uploads and reads are allowed)", m)
	}
}

// ---------------------------------------------------------------------------
// Switchable TCP forwarder (e.g. one role's PostgreSQL connection): pass,
// black-hole (connections hang) or refuse (new connections are closed at
// once and existing ones dropped).

type tcpSwitch struct {
	*proxy
	refuse bool
}

func newTCPSwitch(t *testing.T, target string) *tcpSwitch {
	t.Helper()
	return &tcpSwitch{proxy: newProxy(t, target)}
}

// setRefuse drops every connection; while on, new connections are closed
// right after they were accepted (the upstream sees only a dial).
func (w *tcpSwitch) setRefuse(on bool) {
	w.mu.Lock()
	w.refuse = on
	w.mu.Unlock()
	w.dropAll()
	if on {
		go w.reaper()
	}
}

func (w *tcpSwitch) refusing() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.refuse
}

// reaper closes connections accepted while refusing (the base proxy has no
// refuse mode; closing them quickly makes clients fail fast).
func (w *tcpSwitch) reaper() {
	for w.refusing() {
		w.mu.Lock()
		for c := range w.conns {
			_ = c.Close()
		}
		w.conns = map[net.Conn]struct{}{}
		w.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
}
