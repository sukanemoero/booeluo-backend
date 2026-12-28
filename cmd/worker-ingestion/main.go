// Command worker-ingestion is the ingestion worker role (P1 storage plan
// p1-storage-v1): it consumes ingestion dispatches from the durable
// JetStream pull consumer worker-ingestion, runs the shared worker runtime
// (internal/runtime/worker: claim, lease renewal, fenced commit, ack after
// durable outcome) with the ingestion handler (internal/modules/ingestion),
// uploads each staged_upload input to the Booru through its HTTP API
// (booru section, Moebooru adapter), verifies the stored original and
// commits the binding to PostgreSQL.
//
//	worker-ingestion -config configs/booeluo.example.yaml
//
// The configuration file may also be given with BOOELUO_CONFIG. The role
// uses the postgres (optionally ingestion.postgres), nats, booru and
// ingestion sections. At startup it verifies (and never creates) the
// database schema and the JetStream topology (`migrate -provision-nats`
// creates the worker-ingestion consumer). Inputs are read only from
// ingestion.worker.staging_root (read-only; size and SHA-256 verified
// before upload). The Booru is reached only with the service API key of
// booru.auth; the worker never touches the Booru database. SIGINT/SIGTERM
// stop fetching, let in-flight attempts finish within
// ingestion.worker.drain_deadline, then cancel them (recorded as retryable
// worker_shutdown failures; an upload already in flight is not cut off, it
// is bounded by booru.http.upload_timeout), close connections and exit 0
// within shutdown.timeout.
//
// With -healthcheck the binary does not run the role: it loads the same
// configuration, probes the role's readiness endpoint on loopback and exits
// 0 when ready, 1 otherwise. Ready means PostgreSQL reachable with a
// verified schema, NATS connected with the topology present and the
// staging root readable; the Booru probe is reported (degraded when it
// fails) but does not make the worker unready, since attempts retry Booru
// outages themselves. Like every role it records its readiness as a
// heartbeat; its step lease owner is "worker-ingestion-<instance id>".
//
// With -print-config the binary loads and validates the configuration for
// its role, prints the redacted effective configuration to standard output
// and exits 0 without connecting to anything.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/clamav"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/ingestion"
	"github.com/sukanemoero/booeluo-backend/internal/modules/pipeline"
	"github.com/sukanemoero/booeluo-backend/internal/modules/security"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	role = config.RoleWorkerIngestion
	// startupTimeout bounds connecting and verifying dependencies.
	startupTimeout = time.Minute
	// healthcheckTimeout bounds the -healthcheck probe.
	healthcheckTimeout = 5 * time.Second
	// booruProbeTimeout bounds the readiness probe of the Booru.
	booruProbeTimeout = 5 * time.Second
)

// Readiness check names and codes of the Booru probe.
const (
	CheckBooru            = "booru"
	CodeBooruUnavailable  = "booru_unavailable"
	CodeBooruUnauthorized = "booru_unauthorized"
)

func main() {
	// A re-executed isolated decoder child handles its request and exits
	// here (internal/infrastructure/imagebox).
	imagebox.MaybeRunChild()
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	// Signals are owned from the very start (see cmd/worker-embedding).
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-sigCtx.Done()
		stopSignals()
	}()

	fs := flag.NewFlagSet(string(role), flag.ContinueOnError)
	configPath := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	healthcheck := fs.Bool("healthcheck", false, "probe this role's readiness endpoint on loopback and exit 0 when ready (container health check)")
	featureCheck := fs.Bool("feature-check", false, "require readiness plus available Booru and scanner with fresh signatures (diagnostic only)")
	printConfig := fs.Bool("print-config", false, "print the redacted effective configuration with the source of each postgres setting and exit 0 (connects to nothing)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "%s: unexpected arguments: %v\n", role, fs.Args())
		return 2
	}
	if *configPath == "" {
		fmt.Fprintf(os.Stderr, "%s: -config or BOOELUO_CONFIG is required\n", role)
		return 2
	}

	cfg, err := config.Load(config.LoadOptions{Role: role, Path: *configPath})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if *printConfig {
		if err := cfg.WriteEffective(os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if *featureCheck {
		return health.CheckFeatureCommand(os.Stderr, cfg.Health.ListenAddress, false, healthcheckTimeout)
	}
	if *healthcheck {
		return health.CheckCommand(os.Stderr, cfg.Health.ListenAddress, false, healthcheckTimeout)
	}
	log, err := logging.New(os.Stderr, logging.Options{Level: cfg.Log.SlogLevel(), Format: cfg.Log.Format, Role: string(cfg.Role)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	for _, w := range cfg.Warnings() {
		log.Warn("configuration warning", "warning", w)
	}
	log.Info("postgres configuration", cfg.PostgresLogArgs()...)
	if err := serve(sigCtx, cfg, log); err != nil {
		log.Error("worker-ingestion failed", "error", err)
		return 1
	}
	return 0
}

// runtimeOptions maps the validated ingestion.worker section to runtime
// options.
func runtimeOptions(w config.WorkerConfig, owner string, log *slog.Logger) worker.Options {
	return worker.Options{
		Owner:          owner,
		Concurrency:    w.Concurrency,
		LeaseDuration:  w.LeaseDuration,
		RenewInterval:  w.RenewInterval,
		HandlerTimeout: w.HandlerTimeout,
		StoreTimeout:   w.StoreTimeout,
		FetchMaxWait:   w.FetchMaxWait,
		NakDelay:       w.NakDelay,
		DrainDeadline:  w.DrainDeadline,
		Retry:          jobs.RetryPolicy{Base: w.RetryBackoffBase, Max: w.RetryBackoffMax},
		Logger:         log,
	}
}

// handlerOptions maps the ingestion and booru sections to handler options.
func handlerOptions(cfg *config.Config, gate ingestion.Gate, log *slog.Logger) ingestion.Options {
	return ingestion.Options{VisibilityWindow: cfg.Ingestion.VisibilityWindow, MaxSends: cfg.Ingestion.MaxSends,
		UploadTimeout: cfg.Booru.HTTP.UploadTimeout, Gate: gate, Logger: log}
}

// gateBudget is the worst-case time of the security gate in one attempt:
// two engine reads around a full scan and one isolated decode.
func gateBudget(s config.SecurityConfig) time.Duration {
	return s.ClamAV.ScanTimeout + 2*s.ClamAV.ConnectTimeout + s.Decoder.Timeout
}

// checkSettings rejects settings the role cannot run with, before any
// connection (configuration validation proper belongs to the config
// package; these are the role's own invariants).
func checkSettings(cfg *config.Config) error {
	w := cfg.Ingestion.Worker
	if cfg.Role != role {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, role)
	}
	if need := w.DrainDeadline + 2*w.StoreTimeout; cfg.Shutdown.Timeout <= need {
		return fmt.Errorf("shutdown.timeout %s must exceed ingestion.worker.drain_deadline + 2 x ingestion.worker.store_timeout (%s)", cfg.Shutdown.Timeout, need)
	}
	if w.StagingRoot == "" && !cfg.CoreNativeOnlyWorker() {
		return errors.New("ingestion.worker.staging_root is required")
	}
	if cfg.Ingestion.VisibilityWindow <= 0 || cfg.Ingestion.MaxSends < 1 {
		return errors.New("ingestion.visibility_window and ingestion.max_sends must be positive")
	}
	if !cfg.Booru.Enabled && !cfg.CoreNativeOnlyWorker() {
		return errors.New("booru.enabled must be true for worker-ingestion")
	}
	// One attempt may run a full-length upload and then read the post and
	// its original back (each read bounded by the request timeout).
	// ... and before that the security gate (scan + isolated decode).
	if h := cfg.Booru.HTTP; cfg.Booru.Enabled && w.HandlerTimeout <= h.UploadTimeout+h.RequestTimeout+gateBudget(cfg.Security) {
		return fmt.Errorf("ingestion.worker.handler_timeout %s must exceed booru.http.upload_timeout + booru.http.request_timeout + the security gate budget (%s)",
			w.HandlerTimeout, h.UploadTimeout+h.RequestTimeout+gateBudget(cfg.Security))
	}
	return nil
}

// serve runs the role until ctx (the signal context) is canceled. A
// cancellation during startup is a clean exit (nil), not a failure.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if err := checkSettings(cfg); err != nil {
		return err
	}
	w := cfg.Ingestion.Worker
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	owner := coreheartbeat.LeaseOwner(string(cfg.Role), instanceID)
	opts := runtimeOptions(w, owner, log)
	if err := opts.Validate(); err != nil {
		return err
	}
	log.Info("worker-ingestion starting", "worker_owner", owner, "booru_instance", cfg.Booru.InstanceID,
		"visibility_window", cfg.Ingestion.VisibilityWindow, "max_sends", cfg.Ingestion.MaxSends)

	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()

	if cfg.CoreNativeOnlyWorker(){
		err=serveNativeVerify(ctx,startCtx,cfg,log,opts,instanceID,func(){running=true})
		return err
	}

	if err := config.CheckDir("ingestion.worker.staging_root", w.StagingRoot, "the api role's upload staging volume (read-only)"); err != nil {
		return fmt.Errorf("open staging root: %w", err)
	}
	inputs, err := openStagedInputs(w.StagingRoot, w.MaxInputBytes)
	if err != nil {
		return fmt.Errorf("open staging root: %w", err)
	}
	defer inputs.Close()

	client, err := moebooru.New(cfg.Booru)
	if err != nil {
		return err
	}
	defer client.Close()

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-worker-ingestion")
	if err != nil {
		return err
	}
	pool, err := postgres.Connect(startCtx, pc)
	if err != nil {
		return err
	}
	defer pool.Close()
	m, err := postgres.NewMigrator(pool, cfg.Postgres.Schema, log)
	if err != nil {
		return err
	}
	if err := m.Verify(startCtx); err != nil {
		return fmt.Errorf("database schema not ready (run migrate): %w", err)
	}
	store, err := newStorageStore(pool)
	if err != nil {
		return err
	}

	// The configured backend must match the registered route this role
	// consumes (same effective identity as the coordinator and outbox).
	plan, err := cfg.RoutePlan()
	if err != nil {
		return err
	}
	if err := postgres.NewRouteStore(pool).Ensure(startCtx, plan); err != nil {
		return fmt.Errorf("messaging routes: %w", err)
	}
	log.Info("messaging backend", "backend", cfg.NATSBackend())
	conn, err := natsjs.Connect(startCtx, cfg.NATS, string(cfg.Role), log)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := natsjs.NewProvisioner(conn.JetStream(), log).Verify(startCtx, natsjs.DefaultTopology()); err != nil {
		return fmt.Errorf("jetstream topology not ready (run migrate -provision-nats): %w", err)
	}
	src, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.IngestionConsumer)
	if err != nil {
		return err
	}

	scanner, err := clamav.New(clamav.OptionsFromConfig(cfg.Security))
	if err != nil {
		return err
	}
	box, err := imagebox.NewRunner(imagebox.OptionsFromConfig(cfg.Security))
	if err != nil {
		return err
	}
	iso, err := box.SelfTest(startCtx)
	if err != nil {
		return fmt.Errorf("isolated image decoder: %w", err)
	}
	log.Info("isolated image decoder ready", "namespaces", iso.Namespaces, "network_up", iso.NetworkUp, "rlimits", iso.Rlimits)
	gate, err := security.New(scanner, box, postgres.NewSecurityStore(pool), security.Options{
		Policy: security.PolicyFromConfig(cfg.Security, box.Limits()), Logger: log})
	if err != nil {
		return err
	}
	h, err := ingestion.New(postgres.NewAssetStore(pool), inputs, store, client, handlerOptions(cfg, gate, log))
	if err != nil {
		return err
	}
	rt, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, opts)
	if err != nil {
		return err
	}
	// verify_stored (p2-semantic-v1) is hosted by this role: it reads only
	// the storage record this role's ingestion step commits.
	vsrc, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.VerifyStoredConsumer)
	if err != nil {
		return err
	}
	vh, err := pipeline.NewVerifyStored(postgres.NewStepStore(pool))
	if err != nil {
		return err
	}
	vrt, err := worker.New(vsrc, postgres.NewStepStore(pool), postgres.NewJobStore(pool), vh, opts)
	if err != nil {
		return err
	}
	tasks := []lifecycle.Task{
		{Name: "worker-runtime", Run: rt.Run},
		{Name: "verify-stored-runtime", Run: vrt.Run},
		{Name: "nats-connection", Run: conn.Wait},
	}
	schema, err := postgres.NewSchemaCheck(pool, cfg.Postgres.Schema)
	if err != nil {
		return err
	}
	ready := []corehealth.Registration{
		{Checker: postgres.NewDatabaseCheck(pool), Required: true},
		{Checker: schema, Required: true},
		{Checker: natsjs.NewConnectionCheck(conn), Required: true},
		{Checker: natsjs.NewTopologyCheck(conn, natsjs.DefaultTopology()), Required: true},
		{Checker: fixturefs.NewDirCheck(fixturefs.CheckStaging, w.StagingRoot, fixturefs.CodeStagingUnreadable), Required: true},
		{Checker: booruCheck(client), Required: false},
		{Checker: scannerCheck(scanner, cfg.Security.MaxSignatureAge), Required: false},
	}
	liveAgg, readyAgg, err := health.RoleAggregators(log,
		[]corehealth.Checker{corehealth.Progress("worker_slots", rt.OldestSlotProgress, workerLiveness(w, cfg.Booru.HTTP.UploadTimeout), nil),
			corehealth.Progress("verify_stored_slots", vrt.OldestSlotProgress, workerLiveness(w, cfg.Booru.HTTP.UploadTimeout), nil)}, ready)
	if err != nil {
		return err
	}
	if cfg.Health.ListenAddress != "" {
		hs, err := health.Listen(health.Options{Address: cfg.Health.ListenAddress, Live: liveAgg, Ready: readyAgg})
		if err != nil {
			return err
		}
		defer hs.Close()
		log.Info("health listener started", "address", hs.Addr())
		tasks = append(tasks, lifecycle.Task{Name: "health", Run: hs.Run})
	}
	hb, err := heartbeat.New(heartbeat.RoleOptions(cfg.Health, cfg.Role, instanceID, cfg.Shutdown.Timeout, readyAgg,
		postgres.NewHeartbeatStore(pool), log))
	if err != nil {
		return err
	}
	tasks = append(tasks, lifecycle.Task{Name: "heartbeat", Run: hb.Run})
	running = true
	return lifecycle.Run(ctx, lifecycle.Options{Logger: log, ShutdownTimeout: cfg.Shutdown.Timeout}, tasks...)
}

// Readiness check of the malware scanner.
const (
	CheckScanner           = "malware_scanner"
	CodeScannerUnavailable = "scanner_unavailable"
	CodeSignaturesStale    = "signatures_stale"
	CodeSignaturesUnknown  = "signatures_unknown"
	scannerProbeTimeout    = 5 * time.Second
)

// scannerCheck reports the scanner's availability and signature freshness
// (degraded, never failing: uploads stay blocked, never sent, while the
// scanner is down, and stored images are unaffected).
func scannerCheck(c *clamav.Client, maxAge time.Duration) corehealth.Checker {
	return corehealth.CheckFunc(CheckScanner, func(ctx context.Context) corehealth.Result {
		ctx, cancel := context.WithTimeout(ctx, scannerProbeTimeout)
		defer cancel()
		e, err := c.Engine(ctx)
		switch {
		case err != nil:
			return corehealth.Degraded(CodeScannerUnavailable, err)
		case !e.Known():
			return corehealth.Degraded(CodeSignaturesUnknown, errors.New("scanner reports no signature database"))
		case time.Since(e.SignatureTime) > maxAge:
			return corehealth.Degraded(CodeSignaturesStale, fmt.Errorf("signatures %d are older than %s", e.SignatureVersion, maxAge))
		}
		return corehealth.OK()
	})
}

// prober is the side-effect-free availability check of the Booru.
type prober interface {
	Probe(ctx context.Context) error
}

// booruCheck reports the Booru's availability and authentication
// (degraded, never failing: attempts retry Booru outages themselves). The
// detail error is the adapter's sanitized error (no credentials or URLs
// with secrets).
func booruCheck(c prober) corehealth.Checker {
	return corehealth.CheckFunc(CheckBooru, func(ctx context.Context) corehealth.Result {
		ctx, cancel := context.WithTimeout(ctx, booruProbeTimeout)
		defer cancel()
		err := c.Probe(ctx)
		switch {
		case err == nil:
			return corehealth.OK()
		case errors.Is(err, booru.ErrUnauthorized):
			return corehealth.Degraded(CodeBooruUnauthorized, err)
		}
		return corehealth.Degraded(CodeBooruUnavailable, err)
	})
}

// workerLiveness is how long a slot loop may go without starting a fetch
// cycle (see cmd/worker-embedding). An ingestion attempt may outlive its
// handler timeout by one upload: a body in flight is not cut off and is
// bounded by booru.http.upload_timeout instead.
func workerLiveness(w config.WorkerConfig, uploadTimeout time.Duration) time.Duration {
	return w.FetchMaxWait + w.HandlerTimeout + uploadTimeout + 4*w.StoreTimeout + 30*time.Second + time.Minute
}
