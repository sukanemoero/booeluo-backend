// Package api is the HTTP API module of the processing engine (role api).
//
// It accepts fixture-backed jobs bound to the fixed P0 plan and staged
// uploads bound to the P0 plan or a P1 storage plan (p1-storage-v1, or
// p1-storage-v2 which also acquires source metadata), serves job
// snapshots (with storage and metadata objects), explicit metadata
// refreshes, bounded listings, authorized retry and cancel, server-sent
// event streams replayed from the durable job_events cursor, the worker
// status and the system health view (from the role heartbeats), health
// and Prometheus metrics. It depends only on the small
// store interfaces declared here and on internal/core; cmd/api wires the
// PostgreSQL adapter. PostgreSQL is the only dependency: status reads keep
// working while the broker is down.
//
// Safety rules applied to every route: bearer-token authentication with
// constant-time comparison (401 vs 403), per-principal job visibility
// (another principal's job is reported as not found), bounded and strictly
// decoded JSON bodies, per-request timeouts, bounded pages and streams, UTC
// RFC 3339 timestamps, and JSON errors carrying a code, a safe message and
// the request ID — never internal error text or file paths.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/events"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

// ScopeCreateJob is the idempotency scope of POST /v1/jobs. Idempotency keys
// are unique per (principal, scope). It contains no space because the job
// request identity is printable ASCII without spaces.
const ScopeCreateJob = "POST/v1/jobs"

// JobStore is the durable job state the API reads and changes.
type JobStore interface {
	Create(ctx context.Context, nj jobs.NewJob) (jobs.Job, bool, error)
	// FindByKey returns the job created under (principal, scope,
	// idempotency key), or jobs.ErrNotFound.
	FindByKey(ctx context.Context, principal, scope, key string) (jobs.Job, error)
	Get(ctx context.Context, id string) (jobs.Job, error)
	Steps(ctx context.Context, jobID string) ([]jobs.Step, error)
	List(ctx context.Context, q jobs.JobListQuery) ([]jobs.Job, error)
	Retry(ctx context.Context, jobID string) (jobs.Job, error)
	RequestCancel(ctx context.Context, jobID string) (jobs.Job, error)
	ListEvents(ctx context.Context, jobID string, after int64, limit int) ([]jobs.Event, error)
}

// AssetStore resolves registered fixture assets.
type AssetStore interface {
	GetBySourceKey(ctx context.Context, st jobs.SourceType, key string) (jobs.Asset, error)
}

// ResultStore reads effective results.
type ResultStore interface {
	EffectiveEmbedding(ctx context.Context, assetID string, revision int, profileID string) (jobs.EmbeddingRecord, error)
}

// StatusStore reads operational status.
type StatusStore interface {
	Stats(ctx context.Context) (jobs.Stats, error)
}

// HeartbeatStore reads the role heartbeats (service_heartbeats).
type HeartbeatStore interface {
	// Overview returns per-role counts and at most perRole instances of
	// each role.
	Overview(ctx context.Context, perRole int) (heartbeat.Overview, error)
	// Workers returns at most limit worker instances with their
	// step leases, and lease owners without a recorded instance.
	Workers(ctx context.Context, limit int) ([]heartbeat.Worker, []jobs.WorkerLease, error)
}

// Readiness reports the role's dependency checks (an
// internal/core/health aggregator in production). The role is ready when
// no required check fails.
type Readiness interface {
	Report(ctx context.Context) health.Report
}

// Stores bundles the module's collaborators.
type Stores struct {
	Jobs      JobStore
	Assets    AssetStore
	Results   ResultStore
	Status    StatusStore
	Readiness Readiness
	// Heartbeats serves GET /v1/system/health and GET /v1/workers.
	Heartbeats HeartbeatStore
	// Uploads and Staging serve POST /v1/uploads; required only when
	// Options.Uploads.Enabled.
	Uploads UploadStore
	Staging Staging
	// Storage serves the permanent storage (plans p1-storage-v1 and
	// p1-storage-v2): the storage object of job snapshots and the admin
	// reconcile endpoint. Optional; without it the storage plans cannot be
	// selected.
	Storage StorageStore
	// Metadata serves source metadata (P1 B4): the metadata object of job
	// snapshots and POST /v1/jobs/{id}/metadata/refresh. Optional; without
	// it (or without Storage) plan p1-storage-v2 cannot be selected.
	Metadata MetadataStore
	// Streams serves GET /v1/streams/{stream}/events (runtime S2,
	// non-job event streams). Optional; without it the route answers 404.
	Streams events.Reader
	// Security reads upload security verdicts (S2): the security
	// dimension of storage job snapshots. Optional; without it the
	// dimension is omitted.
	Security uploadsec.Reader
	// Knowledge serves the retrieval, rerank, semantic, graph, Atlas and
	// review routes (knowledge.go). Optional; without it those routes
	// answer 503 not_enabled.
	Knowledge KnowledgeService
	// Regions serves the region and comparison read routes (regions.go,
	// S4). Optional; without it those routes answer 503 not_enabled.
	Regions RegionService
	// Writeback and Lifecycle serve the S5 writeback review/export/status
	// and integrity watchdog routes (writeback.go). Optional; without them
	// those routes answer 503 not_enabled.
	Writeback WritebackService
	Lifecycle LifecycleService
	// Transfers grants and revokes external transfer approvals and
	// Analysis creates p2-semantic-v3-refresh jobs (transfer.go).
	// Optional; without them those routes answer 503 not_enabled.
	Transfers TransferService
	Analysis  AnalysisService
	// S7a BFF (all optional; their routes answer 503 not_enabled without
	// them). Booru serves /v1/booru reads through the Moebooru adapter and
	// BooruEditor its edits (nil: edits unsupported); BooruLinks adds the
	// Processing bindings of posts. Media resolves asset media sources and
	// Artifacts reads sample/crop bytes. AssetDetails, Receipts and System
	// serve the asset detail, upload receipts and admin system views.
	Booru        booru.Browser
	BooruEditor  booru.Editor
	BooruLinks   BooruLinks
	Media        AssetMediaStore
	Artifacts    ArtifactReader
	AssetDetails AssetDetailStore
	Receipts     ReceiptStore
	System       SystemViewStore
	// Catalog serves GET /v1/search/spaces (S7b; needs Knowledge too).
	Catalog SearchCatalogStore
	// AIDrafts is optional, admin-only offline draft management.
	AIDrafts         airegistry.DraftStore
	AICredentials    airegistry.CredentialManager
	AITests          airegistry.TestStore
	AIConfigurations airegistry.ConfigurationManager
	// CoreSnapshots serves GET /v1/jobs/{id}/execution-snapshot (R3).
	CoreSnapshots federation.SnapshotStore
	// ExecutionCoordinator coordinates Security delegation, Core single-use
	// execution-snapshot redemption, 409 non-receipt reconciliation, and
	// OpenBao credential resolution when federation is enabled.
	ExecutionCoordinator ExecutionCoordinator
	// CoreProfileCompiler is offline; CoreProfileAuthorize is the live
	// authority check. Both must be configured to admit profile apply.
	CoreProfileCompiler  func(federation.StoredSnapshot, string) (jobs.Plan, []federation.MaterializedBinding, error)
	CoreProfileAuthorize func(context.Context, federation.StoredSnapshot) error
	CoreRuntimeStatus    func(context.Context, string, int64, int64, secrets.Secret, bool) (federation.RuntimeStatus, error)
	NativeSimilarity     func(context.Context, string, int64, federation.NativeSimilarityRequest, secrets.Secret) (federation.NativeSimilarityResult, error)
	CoreSearch           func(context.Context, string, federation.CoreSearchRequest, secrets.Secret) (federation.CoreSearchResult, error)
	NativeGraph          func(context.Context, string, federation.NativeGraphRequest, secrets.Secret) (federation.NativeGraphResult, error)
	BudgetAdmin          BudgetAdminService
	NativeMediaForAsset  func(context.Context, jobs.ReprocessRequest) (*federation.NativeMediaSource, error)
	NativeMediaBinder    func(context.Context, federation.StoredSnapshot, federation.NativeMediaSource, secrets.Secret) error
	NativeMediaAvailable func(context.Context) bool
	// CoreMedia forwards Core v1.2 media ingestion / original read / additive
	// tag writeback when Core v1.2 federation mode is enabled.
	CoreMedia CoreMediaClient
	// NativeMediaSource is a human-scoped, metadata-only Core read.
	NativeMediaSource interface {
		ReadNativeMediaSource(context.Context, int64, secrets.Secret) (federation.NativeMediaSource, error)
	}
	NativeMediaLinks interface {
		ResolveNativeMedia(context.Context, string, federation.NativeMediaSource, bool) (federation.NativeMediaLink, bool, error)
	}
	// OpenBaoCredentials handles write-only credential/TLS upload, metadata
	// lookup, and version destroy against OpenBao KV v2.
	OpenBaoCredentials OpenBaoCredentialBroker
	// CredentialOps records durable idempotency and ambiguous-write state for
	// credential mutations.
	CredentialOps CredentialOperationStore
}

// ExecutionCoordinator is the narrow coordinator interface wired by cmd/api.
type ExecutionCoordinator interface {
	AcquireSnapshot(ctx context.Context, req execution.AcquireRequest) (federation.StoredSnapshot, error)
	ResolveCredentials(ctx context.Context, snap federation.StoredSnapshot, versionPins map[string]int) (map[string]federation.SecretMaterial, error)
}

// CoreMediaClient is the narrow Core v1.2 media/writeback interface wired by cmd/api.
type CoreMediaClient interface {
	OpenOriginal(ctx context.Context, postID int64, bearerToken secrets.Secret, maxBytes int64) (coreclient.OriginalMedia, error)
	WriteTagsAdditive(ctx context.Context, postID int64, bearerToken secrets.Secret, body coreclient.AdditiveTagRequest) (coreclient.AdditiveTagResponse, error)
	VerifyResourceEdit(ctx context.Context, resourceID int64, coreBearer secrets.Secret) (bool, error)
	VerifyConnectionCredentialBinding(ctx context.Context, resourceID int64, credName string, coreBearer secrets.Secret) (bool, error)
	SubmitIngestion(ctx context.Context, bearerToken secrets.Secret, idempotencyKey, filename string, fileBytes []byte, tags, rating string) (coreclient.IngestionResponse, error)
}

// PrincipalConfig declares one API caller.
type PrincipalConfig struct {
	Name string
	// Admin principals see every job and may call management endpoints.
	Admin bool
	// Token is the bearer token. Only its SHA-256 is kept.
	Token string
}

// Ticker abstracts time.Ticker so stream loops can be stepped in tests.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type realTicker struct{ t *time.Ticker }

func (r realTicker) C() <-chan time.Time { return r.t.C }
func (r realTicker) Stop()               { r.t.Stop() }

// SSEOptions bounds event streams.
type SSEOptions struct {
	PollInterval      time.Duration
	KeepaliveInterval time.Duration
	MaxDuration       time.Duration
	MaxConnections    int
	BatchSize         int
}

// Options configures the module.
type Options struct {
	// RateLimitRPM bounds process-local HTTP admission per principal and route
	// class (API, media, stream); zero disables admission throttling. This is
	// strictly process-local and not a global distributed limit.
	RateLimitRPM int
	// AuthMode selects standalone static tokens vs integrated Security OIDC.
	// In integrated mode static bearer principals and legacy sessions are forbidden.
	AuthMode               federation.AuthMode
	TokenVerifier          federation.TokenVerifier
	CoreTokenVerifier      federation.TokenVerifier
	CoreProfileRequiredACR string
	AdminScopes            []string
	PeerReadiness          PeerReadinessProbes
	Principals             []PrincipalConfig
	MaxBodyBytes           int64
	RequestTimeout         time.Duration
	// WriteTimeout bounds each write of an event stream (the server-wide
	// write timeout is lifted for streams).
	WriteTimeout    time.Duration
	DefaultPageSize int
	MaxPageSize     int
	SSE             SSEOptions
	// Uploads configures POST /v1/uploads (disabled by default).
	Uploads UploadOptions
	// MetadataStaleAfter is the age of the last successful metadata
	// observation after which available metadata is reported as stale
	// (api.metadata_stale_after, default 30 days; 0: never stale). Stale
	// is informational: nothing is refreshed automatically.
	MetadataStaleAfter time.Duration
	// MetadataRefreshMinInterval is the per-revision cooldown of a
	// non-admin's metadata refresh request (api.metadata_refresh_min_interval;
	// 0: none). Admins are exempt.
	MetadataRefreshMinInterval time.Duration
	// ExtraMetrics are appended to GET /metrics (e.g. staging cleanup
	// counters); each writes complete Prometheus text-format families.
	ExtraMetrics []func(io.Writer) error
	Logger       *slog.Logger
	// Session configures browser sessions (S7a, off by default);
	// CORSOrigins lists the exact origins allowed cross-origin with
	// credentials (empty: same origin only); UI optionally serves a built
	// single-page application (OpenUI).
	Session     SessionOptions
	CORSOrigins []string
	UI          *os.Root
	Docs        DocsOptions
	// Booru configures the Booru BFF routes (booru.go).
	Booru BooruOptions
	// MediaMaxBytes bounds one artifact media body (default 64 MiB).
	MediaMaxBytes int64
	// ProvidersEnabled is reported by GET /v1/system/providers.
	ProvidersEnabled bool
	// SemanticBindings are the provider profile ids bound to the provider
	// steps of NEWLY admitted p2 jobs (uploads under p2-semantic-v2/v3 and
	// analysis refreshes). The zero value means the pinned defaults
	// (jobs.DefaultSemanticBindings); partly set bindings leave the other
	// capabilities unbound, and a plan that needs one of them is refused
	// with plan_unavailable. Jobs already accepted keep the bindings of
	// their persisted plan document.
	SemanticBindings jobs.SemanticBindings
	// ManagedPlan replaces static binding resolution for new admissions only.
	ManagedPlan func(context.Context, string, string, string) (jobs.Plan, error)
	// PlanAvailable reports whether new jobs of a plan version may be
	// admitted now, with an operator-facing reason when not (for example
	// "AI is disabled on this server"). The reason is returned to the
	// client: it must not contain secrets. nil: every plan is available.
	PlanAvailable func(version string) (ok bool, reason string)
	// AI reports the AI capabilities and budget for GET /v1/system/ai
	// (nil: AI is disabled).
	AI AIStatusSource
	// BrokerMonitors read JetStream streams/consumers per messaging
	// backend for GET /v1/system/messaging (optional).
	BrokerMonitors map[string]BrokerMonitor
	// ArtifactCapacity reports the artifact volume capacity (optional).
	ArtifactCapacity Capacity
	// Now and NewTicker default to the real clock; tests inject fakes.
	Now       func() time.Time
	NewTicker func(time.Duration) Ticker
}

// Validate checks the options.
func (o Options) Validate() error {
	var errs []error
	if o.RateLimitRPM < 0 || o.RateLimitRPM > 600000 {
		errs = append(errs, errors.New("api: rate_limit_rpm must be between 0 and 600000"))
	}
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	switch o.AuthMode {
	case "", federation.AuthModeStandalone:
		if len(o.Principals) == 0 {
			add("api: at least one principal is required")
		}
	case federation.AuthModeIntegrated:
		if o.TokenVerifier == nil {
			add("api: integrated auth mode requires TokenVerifier")
		}
		if len(o.Principals) > 0 {
			add("api: integrated auth mode forbids static principals (no static admin bearer fallback)")
		}
		if o.Session.Enabled {
			add("api: integrated auth mode forbids legacy static-token browser sessions")
		}
	default:
		add("api: unknown auth mode %q", o.AuthMode)
	}
	for _, id := range []string{o.SemanticBindings.Vision, o.SemanticBindings.Embedding, o.SemanticBindings.Detect, o.SemanticBindings.Compare, o.SemanticBindings.Semantic, o.SemanticBindings.Affective} {
		if id != "" && !jobs.ValidProfileID(id) {
			add("api: semantic bindings: invalid profile id %q", id)
		}
	}
	names := map[string]bool{}
	for _, p := range o.Principals {
		if !principalNameRe.MatchString(p.Name) || names[p.Name] {
			add("api: principal names must be unique and match %s", principalNameRe)
		}
		names[p.Name] = true
		if len(p.Token) < 32 {
			add("api: principal %q token is too short", p.Name)
		}
	}
	if o.MaxBodyBytes < 1 {
		add("api: max body bytes must be positive")
	}
	if o.RequestTimeout <= 0 || o.WriteTimeout <= 0 {
		add("api: request and write timeouts must be positive")
	}
	if o.DefaultPageSize < 1 || o.MaxPageSize < o.DefaultPageSize || o.MaxPageSize > jobs.MaxJobListLimit {
		add("api: page sizes must satisfy 1 <= default <= max <= %d", jobs.MaxJobListLimit)
	}
	s := o.SSE
	if s.PollInterval <= 0 || s.KeepaliveInterval <= 0 || s.MaxDuration <= 0 || s.MaxConnections < 1 || s.BatchSize < 1 {
		add("api: SSE poll interval, keepalive interval, max duration, max connections and batch size must be positive")
	}
	if s.KeepaliveInterval < s.PollInterval {
		add("api: SSE keepalive interval must be at least the poll interval")
	}
	if o.MetadataStaleAfter < 0 {
		add("api: metadata stale-after must not be negative")
	}
	if o.MetadataRefreshMinInterval < 0 {
		add("api: metadata refresh min interval must not be negative")
	}
	errs = append(errs, o.Uploads.validate()...)
	if ss := o.Session; ss.Enabled && (ss.TTL <= 0 || ss.IdleTimeout <= 0 || ss.AdminTTL <= 0 || ss.MaxSessions < 1 || ss.MaxLoginFailures < 1) {
		add("api: session TTLs, idle timeout, max sessions and max login failures must be positive")
	}
	if o.Docs.TryItOut && !o.Docs.Enabled {
		add("api: docs try it out requires docs enabled")
	}
	if o.Docs.Enabled && !o.Session.Enabled {
		add("api: docs requires browser sessions")
	}
	errs = append(errs, o.Booru.validate()...)
	return errors.Join(errs...)
}

var principalNameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// Server is the API module. It is safe for concurrent use.
type Server struct {
	st        Stores
	opts      Options
	log       *slog.Logger
	auth      *authenticator
	metrics   *metrics
	handler   http.Handler
	admission *admissionLimiter

	sseMu     sync.Mutex
	sseActive int

	// upMu guards upInFlight: per principal, the uploads in progress
	// admitted against its staging quota (reserveForPrincipal).
	upMu       sync.Mutex
	upInFlight map[string]jobs.StagingUsage

	streamsCtx   context.Context
	closeStreams context.CancelFunc

	// sessions is nil unless Options.Session.Enabled; ui is nil unless
	// Options.UI is set.
	sessions *sessionStore
	ui       *staticUI
	// guard caches the Booru writeback guard detection (booru.go).
	guard guardState
}

// New validates the options and builds the server.
func New(st Stores, opts Options) (*Server, error) {
	if st.Jobs == nil || st.Assets == nil || st.Results == nil || st.Status == nil || st.Readiness == nil || st.Heartbeats == nil {
		return nil, errors.New("api: every store is required")
	}
	if opts.Uploads.Enabled && (st.Uploads == nil || st.Staging == nil) {
		return nil, errors.New("api: uploads require the upload store and the staging storage")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if dp := opts.Uploads.defaultPlan(); opts.Uploads.Enabled && jobs.StoresPermanently(dp) && st.Storage == nil {
		return nil, errors.New("api: the default upload plan " + dp + " requires the storage store")
	}
	if dp := opts.Uploads.defaultPlan(); opts.Uploads.Enabled && jobs.AcquiresMetadata(dp) && st.Metadata == nil {
		return nil, errors.New("api: the default upload plan " + dp + " requires the metadata store")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.NewTicker == nil {
		opts.NewTicker = func(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }
	}
	s := &Server{st: st, opts: opts, log: opts.Logger, auth: newAuthenticator(opts.Principals), metrics: newMetrics()}
	s.streamsCtx, s.closeStreams = context.WithCancel(context.Background())
	if opts.Session.Enabled {
		s.sessions = newSessionStore(opts.Session)
	}
	if opts.UI != nil {
		s.ui = &staticUI{root: opts.UI}
	}
	s.admission = newAdmissionLimiter(opts.RateLimitRPM, opts.Principals, opts.Now())
	s.handler = s.outer(s.routes())
	return s, nil
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler { return s.handler }

// CloseStreams ends every open event stream (and refuses new ones). The
// composition root calls it when graceful shutdown begins, because
// http.Server.Shutdown waits for streams that would otherwise never become
// idle. Clients reconnect with Last-Event-ID.
func (s *Server) CloseStreams() { s.closeStreams() }

// authLevel is the access a route requires.
type authLevel int

const (
	authNone authLevel = iota
	authClient
	authAdmin
)

// Route describes a registered endpoint (exported for documentation tests).
type Route struct {
	Method  string
	Pattern string
	// Auth is "none", "client" (any principal) or "admin".
	Auth string
	// Stream routes are exempt from the request timeout and server write
	// timeout.
	Stream bool
}

type handlerFunc func(s *Server, w http.ResponseWriter, r *http.Request, p *principal)

type routeSpec struct {
	method, pattern string
	auth            authLevel
	stream          bool
	h               handlerFunc
}

// selfTimed routes apply api.request_timeout themselves: an upload body is
// bounded by the server read timeout, and only the database phase after
// the body was read gets the request timeout.
var selfTimed = map[string]bool{http.MethodPost + " /v1/uploads": true}

var routeTable = []routeSpec{
	{http.MethodGet, "/health/live", authNone, false, (*Server).live},
	{http.MethodGet, "/health/ready", authNone, false, (*Server).ready},
	{http.MethodGet, "/metrics", authAdmin, false, (*Server).metricsHandler},
	{http.MethodPost, "/v1/jobs", authClient, false, (*Server).createJob},
	{http.MethodPost, "/v1/uploads", authClient, false, (*Server).upload},
	{http.MethodGet, "/v1/jobs", authClient, false, (*Server).listJobs},
	{http.MethodGet, "/v1/jobs/attention", authClient, false, (*Server).jobAttention},
	{http.MethodGet, "/v1/characters", authClient, false, (*Server).listCharacters},
	{http.MethodGet, "/v1/characters/{id}", authClient, false, (*Server).getCharacter},
	{http.MethodGet, "/v1/duplicate-groups", authClient, false, (*Server).listDuplicateGroups},
	{http.MethodPost, "/v1/duplicate-groups/{id}/resolution", authClient, false, (*Server).resolveDuplicateGroup},
	{http.MethodGet, "/v1/jobs/{id}", authClient, false, (*Server).getJob},
	{http.MethodGet, "/v1/jobs/{id}/events", authClient, true, (*Server).jobEvents},
	{http.MethodPost, "/v1/jobs/{id}/retry", authClient, false, (*Server).retryJob},
	{http.MethodPost, "/v1/jobs/{id}/cancel", authClient, false, (*Server).cancelJob},
	{http.MethodPost, "/v1/jobs/{id}/storage/reconcile", authAdmin, false, (*Server).reconcileStorage},
	{http.MethodPost, "/v1/jobs/{id}/metadata/refresh", authClient, false, (*Server).refreshMetadata},
	{http.MethodGet, "/v1/workers", authAdmin, false, (*Server).workers},
	{http.MethodGet, "/v1/system/health", authAdmin, false, (*Server).systemHealth},
	// Runtime S2 (runtime_views.go).
	{http.MethodGet, "/v1/jobs/{id}/failures", authClient, false, (*Server).jobFailures},
	{http.MethodGet, "/v1/streams/{stream}/events", authAdmin, true, (*Server).streamEvents},
}

// Routes returns the registered endpoints.
func Routes() []Route {
	all := allRoutes()
	out := make([]Route, len(all))
	for i, r := range all {
		auth := map[authLevel]string{authNone: "none", authClient: "client", authAdmin: "admin"}[r.auth]
		out[i] = Route{Method: r.method, Pattern: r.pattern, Auth: auth, Stream: r.stream}
	}
	return out
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	allowed := map[string][]string{}
	var order []string
	for _, rt := range allRoutes() {
		mux.Handle(rt.method+" "+rt.pattern, s.wrap(rt))
		if _, ok := allowed[rt.pattern]; !ok {
			order = append(order, rt.pattern)
		}
		allowed[rt.pattern] = append(allowed[rt.pattern], rt.method)
	}
	// A known path with another method: 405 with Allow (JSON body).
	for _, pattern := range order {
		// The generic /jobs/{id} fallback already returns 405 with Allow: GET.
		// A methodless literal would conflict with GET /jobs/{id} in ServeMux.
		if pattern == "/v1/jobs/attention" {
			continue
		}
		methods := allowed[pattern]
		route := pattern
		mux.Handle(pattern, s.wrap(routeSpec{pattern: route, h: func(s *Server, w http.ResponseWriter, r *http.Request, _ *principal) {
			w.Header().Set("Allow", strings.Join(methods, ", "))
			s.writeError(w, r, errMethodNotAllowed)
		}}))
	}
	mux.Handle("/", s.wrap(routeSpec{pattern: "unmatched", h: func(s *Server, w http.ResponseWriter, r *http.Request, _ *principal) {
		s.writeError(w, r, errRouteNotFound)
	}}))
	return mux
}

type ctxKey int

const requestIDKey ctxKey = iota

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// newRequestID returns a random (version 4) UUID.
func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func requestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

// wrap applies, in order: request ID, panic recovery, metrics and access
// log, authentication/authorization and the per-request timeout.
func (s *Server) wrap(rt routeSpec) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := s.opts.Now()
		// A client-supplied X-Request-Id is honored only in the canonical
		// lowercase UUID form (it becomes the trace ID of a job created
		// by this request); otherwise a new one is generated.
		id := r.Header.Get("X-Request-Id")
		if !uuidRe.MatchString(id) {
			id = newRequestID()
		}
		r = r.WithContext(context.WithValue(r.Context(), requestIDKey, id))
		w.Header().Set("X-Request-Id", id)
		rec := &statusRecorder{ResponseWriter: w}
		var p *principal
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.log.Error("handler panic", "request_id", id, "route", rt.pattern, "panic", fmt.Sprint(v))
				if !rec.wroteHeader {
					s.writeError(rec, r, errInternal)
				}
			}
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			d := s.opts.Now().Sub(start)
			s.metrics.observeRequest(rt.pattern, r.Method, status, d)
			// Every request on an authenticated route is logged at info,
			// including 401 and 403 (failed authentication or a client on
			// an admin route), so probing shows up in the log. The line
			// carries the route pattern, never the path, query or any
			// header (the token in particular).
			level := slog.LevelInfo
			if rt.auth == authNone && status < 500 {
				level = slog.LevelDebug // health probes
			}
			attrs := []any{"request_id", id, "method", r.Method, "route", rt.pattern, "status", status,
				"duration_ms", d.Milliseconds(), "remote_addr", remoteAddr(r)}
			if p != nil {
				attrs = append(attrs, "principal", p.name)
			}
			s.log.Log(r.Context(), level, "http request", attrs...)
		}()

		if rt.auth != authNone {
			var aerr *apiError
			p, aerr = s.authorize(r, rt.auth)
			if aerr != nil {
				if aerr == errUnauthorized && !s.admit(rec, r, rt, nil) {
					return
				}
				if aerr == errUnauthorized {
					w.Header().Set("WWW-Authenticate", `Bearer realm="booeluo"`)
				}
				s.writeError(rec, r, aerr)
				return
			}
		}
		if !s.admit(rec, r, rt, p) {
			return
		}
		if !rt.stream && !selfTimed[rt.method+" "+rt.pattern] {
			ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		rt.h(s, rec, r, p)
	})
}

// remoteAddr is the IP address of the connection's peer (r.RemoteAddr
// without the port). Forwarding headers such as X-Forwarded-For are
// ignored: there is no trusted-proxy configuration, so behind a reverse
// proxy or a port-forwarding engine this is the proxy's address.
func remoteAddr(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

// statusRecorder records the response status. Unwrap lets
// http.ResponseController reach the underlying writer (flush, deadlines).
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status = code
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush supports streaming through the recorder.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
