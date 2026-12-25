// Command api is the HTTP API role: fixture-backed job submission, job
// status, server-sent event streams, explicit retry/cancel, worker status,
// the system health view, health and metrics (see internal/modules/api). It requires PostgreSQL
// only; status reads keep working while the broker is down.
//
//	api -config configs/booeluo.example.yaml
//
// The configuration file may also be given with BOOELUO_CONFIG. The role
// uses the postgres and api sections; bearer tokens come from the token
// files of api.principals. The listener binds 127.0.0.1:8080 by default
// (BOOELUO_API_LISTEN_ADDRESS); TLS is optional (api.tls). The process
// starts even when the database is unreachable or not migrated: liveness
// stays up and /health/ready reports not ready until the schema verifies.
// Like every role it records its readiness as a heartbeat
// (internal/runtime/heartbeat) every health.heartbeat_interval.
// SIGINT/SIGTERM close event streams, stop accepting connections and
// drain in-flight requests within shutdown.timeout.
//
// With api.uploads.enabled the role also serves POST /v1/uploads (staged
// mock inputs written under api.uploads.staging_root, which must exist and
// be writable) and runs the staging cleanup loop (internal/modules/cleanup):
// the api is the only writer of the staging directory.
//
// With -healthcheck the binary does not run the role: it loads the same
// configuration, probes the role's readiness endpoint on loopback and exits
// 0 when ready, 1 otherwise (the container health check; scratch images
// have no shell or HTTP client). The api probes its own /health/ready
// (api.listen_address; an unspecified host is probed on 127.0.0.1, HTTPS
// without certificate verification when api.tls is set).
//
// With -print-config the binary loads and validates the configuration for
// its role, prints the redacted effective configuration (with the source of
// every postgres setting) to standard output and exits 0 without connecting
// to anything. At startup it logs the effective PostgreSQL target and the
// sources of its settings ("postgres configuration"), never secret values.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/staging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
    "github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/cleanup"
	"github.com/sukanemoero/booeluo-backend/internal/modules/s5wire"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
)

// startupReadinessTimeout bounds the informational readiness check logged
// at startup.
const startupReadinessTimeout = 5 * time.Second

// healthcheckTimeout bounds the -healthcheck probe (below the Compose
// health check timeout).
const healthcheckTimeout = 5 * time.Second

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-sigCtx.Done()
		stopSignals()
	}()

	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	configPath := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	healthcheck := fs.Bool("healthcheck", false, "probe this role's readiness endpoint on loopback and exit 0 when ready (container health check)")
	printConfig := fs.Bool("print-config", false, "print the redacted effective configuration with the source of each postgres setting and exit 0 (connects to nothing)")
	aiImport := fs.String("ai-import", "", "one-shot managed AI: check, preview, draft, apply (initial publish), state, status or key-init-check")
	aiImportReview := fs.String("ai-import-review", "", "optional review_id from an identical import preview (draft/apply)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "api: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "api: -config or BOOELUO_CONFIG is required")
		return 2
	}
	cfg, err := config.Load(config.LoadOptions{Role: config.RoleAPI, Path: *configPath})
	if err == nil && cfg.NeedsBooruForAPI() {
		// S5 writeback (mode other than off), the integrity watchdog or the
		// S7a Booru BFF (api.booru.enabled) need the Booru HTTP client: load
		// it as an extra dependency.
		cfg, err = config.Load(config.LoadOptions{Role: config.RoleAPI, Path: *configPath,
			AlsoRequire: []config.Dependency{config.DependencyBooru}})
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if *aiImport != "" {
		if *healthcheck || *printConfig || (*aiImport != "check" && *aiImport != "preview" && *aiImport != "draft" && *aiImport != "apply" && *aiImport != "state" && *aiImport != "status" && *aiImport != "key-init-check") {
			fmt.Fprintln(os.Stderr, "api: invalid combination of AI import flags")
			return 2
		}
		if err := runLegacyImport(sigCtx,cfg,*aiImport,*aiImportReview,os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr,"ai-import:",err)
			return 1
		}
		return 0
	}
	if *aiImportReview != "" {
		fmt.Fprintln(os.Stderr,"api: -ai-import-review requires -ai-import=draft or apply")
		return 2
	}
	if *printConfig {
		if err := cfg.WriteEffective(os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if *healthcheck {
		t := cfg.API.TLS
		if t.HealthcheckCertFile != "" && t.Enabled() {
			return health.CheckMTLSCommand(os.Stderr, cfg.API.ListenAddress, t.HealthcheckCertFile, t.HealthcheckKeyFile, healthcheckTimeout)
		}
		if t.RequireClientCert {
			fmt.Fprintln(os.Stderr, "healthcheck: api.tls.require_client_cert is true, so the probe needs a client certificate: "+
				"set api.tls.healthcheck_cert_file and api.tls.healthcheck_key_file (clientAuth, issued by the api.tls client CA)")
			return 1
		}
		return health.CheckCommand(os.Stderr, cfg.API.ListenAddress, t.Enabled(), healthcheckTimeout)
	}
	log, err := logging.New(os.Stderr, logging.Options{Level: cfg.Log.SlogLevel(), Format: cfg.Log.Format, Role: string(cfg.Role)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	// Non-fatal configuration findings (e.g. a secret configured both as
	// a file and directly; the file is used). They name settings only.
	for _, w := range cfg.Warnings() {
		log.Warn("configuration warning", "warning", w)
	}
	// Effective PostgreSQL target and the source of each setting (no
	// secret values).
	log.Info("postgres configuration", cfg.PostgresLogArgs()...)
	if err := serve(sigCtx, cfg, log); err != nil {
		log.Error("api failed", "error", err)
		return 1
	}
	return 0
}

// The staging store serves both the upload handler and the cleanup loop.
var (
	_ api.Staging      = (*staging.Store)(nil)
	_ cleanup.Files    = (*staging.Store)(nil)
	_ cleanup.Store    = (*postgres.StagingStore)(nil)
	_ api.StorageStore = storageStore{}
)

// storageStore combines the PostgreSQL storage reader with the job store's
// operator reconcile for the API.
type storageStore struct {
	*postgres.StorageStore
	jobs *postgres.JobStore
}

func (s storageStore) ReconcileStorage(ctx context.Context, jobID, actor string) (jobs.Job, error) {
	return s.jobs.ReconcileStorage(ctx, jobID, actor)
}

// metadataStore combines the PostgreSQL metadata reader with the job
// store's bounded refresh creation for the API (P1 B4).
type metadataStore struct {
	*postgres.MetadataStore
	jobs *postgres.JobStore
}

var _ api.MetadataStore = metadataStore{}

func (m metadataStore) CreateMetadataRefresh(ctx context.Context, principal string, admin bool, assetID string,
	revision int, key, traceID string, minInterval time.Duration) (jobs.Job, bool, error) {
	return m.jobs.CreateMetadataRefreshAfter(ctx, principal, admin, assetID, revision, key, traceID, minInterval)
}

// options maps the validated api section to module options.
func options(a config.APIConfig, log *slog.Logger) api.Options {
	ps := make([]api.PrincipalConfig, len(a.Principals))
	for i, p := range a.Principals {
		ps[i] = api.PrincipalConfig{Name: p.Name, Admin: p.Role == config.APIRoleAdmin, Token: p.Token.Reveal()}
	}
	formats, _ := a.Uploads.Formats() // validated by config.Load
	return api.Options{
		RateLimitRPM: a.RateLimitRPM,
		Uploads: api.UploadOptions{Enabled: a.Uploads.Enabled, MaxBytes: a.Uploads.MaxBytes, MaxPixels: a.Uploads.MaxPixels,
			AllowedFormats: formats, DefaultPlan: a.Uploads.Plan(),
			MaxBytesPerPrincipal: a.Uploads.PrincipalMaxBytes(), MaxFilesPerPrincipal: a.Uploads.PrincipalMaxFiles()},
		Principals: ps, MaxBodyBytes: a.MaxBodyBytes, RequestTimeout: a.RequestTimeout, WriteTimeout: a.WriteTimeout,
		DefaultPageSize: a.DefaultPageSize, MaxPageSize: a.MaxPageSize,
		SSE: api.SSEOptions{PollInterval: a.SSE.PollInterval, KeepaliveInterval: a.SSE.KeepaliveInterval,
			MaxDuration: a.SSE.MaxDuration, MaxConnections: a.SSE.MaxConnections, BatchSize: a.SSE.BatchSize},
		MetadataStaleAfter:         a.MetadataStale(),
		MetadataRefreshMinInterval: a.MetadataRefreshMinInterval,
		Logger:                     log,
		// S7a browser sessions, CORS, Booru BFF and media (off by default).
		Session: api.SessionOptions{Enabled: a.Session.Enabled, TTL: a.Session.TTL, IdleTimeout: a.Session.IdleTimeout,
			AllowAdmin: a.Session.AllowAdmin, AdminTTL: a.Session.AdminTTL, Secure: a.Session.Secure(),
			MaxSessions: a.Session.MaxSessions, MaxLoginFailures: a.Session.MaxLoginFailures},
		CORSOrigins:   a.CORS.AllowedOrigins,
		Booru:         api.BooruOptions{EditMode: a.Booru.EditMode()},
		MediaMaxBytes: a.Media.MaxBytes,
	}
}

// httpServer builds the server with the configured timeouts. WriteTimeout
// is lifted per request by event streams.
func httpServer(a config.APIConfig, h http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: a.ReadHeaderTimeout,
		ReadTimeout:       a.ReadTimeout,
		WriteTimeout:      a.WriteTimeout,
		IdleTimeout:       a.IdleTimeout,
		MaxHeaderBytes:    32 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}

// serve runs the role until ctx (the signal context) is canceled.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if cfg.Role != config.RoleAPI {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, config.RoleAPI)
	}
	opts := options(cfg.API, log)
	if !cfg.Federation.IsIntegrated() {
		if err := opts.Validate(); err != nil {
			return err
		}
	}
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var tlsConfig *tls.Config
	if cfg.API.TLS.Enabled() {
		cert, ok, err := cfg.API.TLS.Material.KeyPair()
		if err != nil {
			return fmt.Errorf("load api TLS certificate: %w", err)
		}
		if !ok {
			return errors.New("api TLS is enabled but no certificate is configured")
		}
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
		if len(cfg.API.TLS.Material.CA) > 0 {
			pool, err := cfg.API.TLS.Material.CertPool()
			if err != nil {
				return fmt.Errorf("load api TLS client CA: %w", err)
			}
			tlsConfig.ClientCAs = pool
			if cfg.API.TLS.RequireClientCert {
				tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
			} else {
				tlsConfig.ClientAuth = tls.VerifyClientCertIfGiven
			}
		} else if cfg.API.TLS.RequireClientCert {
			return errors.New("api TLS require_client_cert is enabled without a client CA bundle")
		}
	}

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-api")
	if err != nil {
		return err
	}
	// The pool connects lazily: an unreachable or unmigrated database
	// makes the role not ready instead of failing startup.
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return fmt.Errorf("postgres: create pool: %w", err)
	}
	defer pool.Close()
	// Readiness (GET /health/ready): PostgreSQL answers and the schema is
	// verified (required); with uploads also the staging check (optional:
	// reported, but status reads and fixture jobs keep working without
	// it). NATS is not a dependency of the api.
	schema, err := postgres.NewSchemaCheck(pool, cfg.Postgres.Schema)
	if err != nil {
		return err
	}
	checks := []corehealth.Registration{
		{Checker: postgres.NewDatabaseCheck(pool), Required: true},
		{Checker: schema, Required: true},
	}
	jobStore := postgres.NewJobStore(pool)
	stores := api.Stores{
		Jobs: jobStore, Assets: postgres.NewAssetStore(pool), Results: postgres.NewResultStore(pool),
		Status:   postgres.NewStatusStore(pool),
		Storage:  storageStore{StorageStore: postgres.NewStorageStore(pool), jobs: jobStore},
		Metadata: metadataStore{MetadataStore: postgres.NewMetadataStore(pool), jobs: jobStore},
		// Runtime S2: non-job event streams (GET /v1/streams/{stream}/events).
		Streams:  postgres.NewStreamEventStore(pool),
		Security: postgres.NewSecurityStore(pool),
	}
	management := cfg.API.AIManagement
	if cfg.Providers.Managed.Enabled { management = cfg.Providers.Managed.APIAIManagementConfig }
	drafts, credentials, aiTests, aiConfigurations, err := aiManagementServices(management, pool, cfg.ProvidersEnabled(), log)
	stores.AIDrafts, stores.AICredentials = drafts, credentials
	if aiConfigurations != nil { stores.AIConfigurations = aiConfigurations }
	if aiTests != nil { stores.AITests = aiTests }
	if err != nil {
		return err
	}
	managed,err:=aiwire.OpenManaged(cfg.Providers,pool,log)
    if err!=nil{return err}
    if managed!=nil{
        defer managed.Close()
        opts.ManagedPlan=managed.ResolvePlan
        opts.AI=&aiwire.ManagedStatus{Runtime:managed,Pool:pool}
        if aiConfigurations!=nil{aiConfigurations.EnablePublication(true)}
    }else if cfg.Providers.Managed.Enabled{
        opts.ManagedPlan=func(ctx context.Context,version,principal,batch string)(jobs.Plan,error){
            return jobs.PlanWithBindings(version,jobs.SemanticBindings{})
        }
    }
    if cfg.Providers.Managed.Enabled&&cfg.API.Uploads.DefaultPlan==""{opts.Uploads.DefaultPlan=jobs.P1StorageMetadataPlanVersion}
    knowledge, err := knowledgeService(ctx, cfg, pool, log, managed)
	if err != nil {
		return err
	}
	stores.Knowledge = knowledge
	// S4: region/comparison reads, external transfer approvals and the
	// p2-semantic-v3 analysis refresh.
	stores.Regions = postgres.NewRegionReadService(pool)
	stores.Transfers = postgres.NewTransferStore(pool)
	stores.Analysis = jobStore
	// S5: guarded automatic writeback and
	// the integrity watchdog's status/operator routes. The watchdog loop
	// itself runs in worker-metadata.
	var booruClient *moebooru.Client
	if cfg.NeedsBooruForAPI() {
		if booruClient, err = moebooru.New(cfg.Booru); err != nil {
			return err
		}
	}
	s5, err := s5wire.OpenLazy(pool, booruClient, cfg.Writeback, cfg.Lifecycle, log)
	if err != nil {
		return err
	}
	stores.Writeback, stores.Lifecycle = s5.Writeback, s5.Lifecycle
	// Preserve offline startup and initialize the durable default only after
	// the schema is ready. Bootstrap never changes an existing setting.
	checks[1].Checker = corehealth.CheckFunc(schema.Name(), func(ctx context.Context) corehealth.Result {
		r := schema.Check(ctx)
		if r.Status != corehealth.StatusOK {
			return r
		}
		if err := s5.Writeback.Bootstrap(ctx, cfg.Writeback.Enabled()); err != nil {
			return corehealth.Failing(corehealth.CodeDatabaseUnavailable, err)
		}
		return corehealth.OK()
	})
	log.Info("writeback and lifecycle routes enabled", "writeback_mode", cfg.Writeback.Mode,
		"writeback_production", cfg.Writeback.IsProduction(), "booru_client", booruClient != nil)
	closeWeb, err := webWiring(cfg, pool, booruClient, &stores, &opts, log)
	if err != nil {
		return err
	}
	defer closeWeb()
	if err := wireFederation(cfg, pool, &stores, &opts, log); err != nil {
		return err
	}
	if err := opts.Validate(); err != nil {
		return err
	}
	tasks := []lifecycle.Task{}
	if aiTests != nil { tasks = append(tasks, lifecycle.Task{Name: "ai-management-tests", Run: aiTests.Run}) }
	if up := cfg.API.Uploads; up.Enabled {
		st, err := staging.Open(up.StagingRoot, up.QuotaBytes)
		if err != nil {
			return fmt.Errorf("open staging root: %w", err)
		}
		defer st.Close()
		stores.Uploads, stores.Staging = jobStore, st
		checks = append(checks, corehealth.Registration{Checker: staging.NewCheck(st), Required: false})
		rec, err := cleanup.New(st, postgres.NewStagingStore(pool), cleanupOptions(up.Cleanup, log))
		if err != nil {
			return err
		}
		opts.ExtraMetrics = append(opts.ExtraMetrics, rec.WriteMetrics)
		tasks = append(tasks, lifecycle.Task{Name: "staging-cleanup", Run: rec.Run})
		u := st.Usage()
		log.Info("staged uploads enabled", "default_plan", up.Plan(), "max_bytes", up.MaxBytes, "max_pixels", up.MaxPixels,
			"allowed_formats", up.AllowedFormats, "quota_bytes", u.Quota, "used_bytes", u.Used)
	}
	ready, err := corehealth.NewAggregator(corehealth.AggregatorOptions{Kind: "readiness", Logger: log}, checks...)
	if err != nil {
		return err
	}
	stores.Readiness = ready
	stores.Heartbeats = postgres.NewHeartbeatStore(pool)
	srv, err := api.New(stores, opts)
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", cfg.API.ListenAddress)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig)
	}
	hs := httpServer(cfg.API, srv.Handler(), log)
	hs.RegisterOnShutdown(srv.CloseStreams)

	rctx, cancel := context.WithTimeout(ctx, startupReadinessTimeout)
	if rep := ready.Report(rctx); !rep.Ready() {
		log.Warn("api starting while not ready", "failing", rep.Failing())
	}
	cancel()
	log.Info("api listening", "address", ln.Addr().String(), "tls", tlsConfig != nil, "principals", len(opts.Principals))

	// Heartbeat (service_heartbeats) with the readiness report. Writes
	// fail (logged once) until the database is reachable and migrated.
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	hb, err := heartbeat.New(heartbeat.RoleOptions(cfg.Health, cfg.Role, instanceID, cfg.Shutdown.Timeout, ready,
		postgres.NewHeartbeatStore(pool), log))
	if err != nil {
		return err
	}
	tasks = append(tasks, lifecycle.Task{Name: "heartbeat", Run: hb.Run})
    if managed!=nil{
        tasks=append(tasks,lifecycle.Task{Name:"managed-observation",Run:managed.Observe(string(cfg.Role),instanceID)},lifecycle.Task{Name:"managed-client-maintenance",Run:managed.RunMaintenance})
    }

	running = true
	tasks = append(tasks, lifecycle.Task{Name: "http", Run: func(taskCtx context.Context) error {
		return serveHTTP(taskCtx, hs, ln, cfg.Shutdown.Timeout, log)
	}})
	return lifecycle.Run(ctx, lifecycle.Options{Logger: log, ShutdownTimeout: cfg.Shutdown.Timeout}, tasks...)
}

// cleanupOptions maps the validated api.uploads.cleanup section.
func cleanupOptions(c config.APIStagingCleanupConfig, log *slog.Logger) cleanup.Options {
	return cleanup.Options{Interval: c.Interval, OrphanGrace: c.OrphanGrace, Retention: c.Retention,
		FailedUnsentRetention: c.FailedUnsentRetention, BatchSize: c.BatchSize, ReleaseTransformed: c.ReleaseTransformed, Logger: log}
}

// serveHTTP serves until ctx is canceled, then shuts down gracefully:
// event streams are closed (RegisterOnShutdown), the listener stops and
// in-flight requests drain within most of the shutdown budget.
func serveHTTP(ctx context.Context, hs *http.Server, ln net.Listener, shutdown time.Duration, log *slog.Logger) error {
	errc := make(chan error, 1)
	go func() { errc <- hs.Serve(ln) }()
	select {
	case err := <-errc:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdown*9/10)
	defer cancel()
	if err := hs.Shutdown(sctx); err != nil {
		log.Warn("http shutdown incomplete; closing connections", "error", err)
		_ = hs.Close()
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	return nil
}
