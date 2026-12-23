// Command worker-metadata is the metadata worker role (P1 B4, plans
// p1-storage-v2 and p1-metadata-refresh-v1): it consumes metadata dispatches
// from the durable JetStream pull consumer worker-metadata, runs the shared
// worker runtime (internal/runtime/worker: claim, lease renewal, fenced
// commit, ack after durable outcome) with the metadata handler
// (internal/modules/metadata), reads the source metadata of each stored
// asset revision's Booru post through the Booru HTTP API (booru section,
// Moebooru adapter; reads only) and commits a versioned snapshot to
// PostgreSQL.
//
//	worker-metadata -config configs/booeluo.example.yaml
//
// The configuration file may also be given with BOOELUO_CONFIG. The role
// uses the postgres (optionally metadata.postgres), nats, booru and metadata
// sections. At startup it verifies (and never creates) the database schema
// and the JetStream topology (`migrate -provision-nats` creates the
// worker-metadata consumer). It reads no image input and no original: the
// Booru is reached only with the service API key of booru.auth for post
// reads, never for uploads, and the worker never touches the Booru
// database. SIGINT/SIGTERM stop fetching, let in-flight attempts finish
// within metadata.worker.drain_deadline, then cancel them (recorded as
// retryable worker_shutdown failures), close connections and exit 0 within
// shutdown.timeout.
//
// With -healthcheck the binary does not run the role: it loads the same
// configuration, probes the role's readiness endpoint on loopback and exits
// 0 when ready, 1 otherwise. Ready means PostgreSQL reachable with a
// verified schema and NATS connected with the topology present; the Booru
// probe is reported (degraded when it fails) but does not make the worker
// unready, since attempts retry Booru outages themselves. Like every role it
// records its readiness as a heartbeat; its step lease owner is
// "worker-metadata-<instance id>".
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
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/modules/s5wire"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	role = config.RoleWorkerMetadata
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
	featureCheck := fs.Bool("feature-check", false, "require readiness plus available Booru (diagnostic only)")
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
		log.Error("worker-metadata failed", "error", err)
		return 1
	}
	return 0
}

// runtimeOptions maps the validated metadata.worker section to runtime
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

// checkSettings rejects settings the role cannot run with, before any
// connection (configuration validation proper belongs to the config
// package; these are the role's own invariants).
func checkSettings(cfg *config.Config) error {
	w := cfg.Metadata.Worker
	if cfg.Role != role {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, role)
	}
	if need := w.DrainDeadline + 2*w.StoreTimeout; cfg.Shutdown.Timeout <= need {
		return fmt.Errorf("shutdown.timeout %s must exceed metadata.worker.drain_deadline + 2 x metadata.worker.store_timeout (%s)", cfg.Shutdown.Timeout, need)
	}
	if !cfg.Booru.Enabled {
		return errors.New("booru.enabled must be true for worker-metadata")
	}
	// One attempt reads the stored binding, reads the post (bounded by the
	// request timeout) and may record a failure: two store calls besides
	// the read.
	if h := cfg.Booru.HTTP; w.HandlerTimeout <= h.RequestTimeout+2*w.StoreTimeout {
		return fmt.Errorf("metadata.worker.handler_timeout %s must exceed booru.http.request_timeout + 2 x metadata.worker.store_timeout (%s)",
			w.HandlerTimeout, h.RequestTimeout+2*w.StoreTimeout)
	}
	return nil
}

// serve runs the role until ctx (the signal context) is canceled. A
// cancellation during startup is a clean exit (nil), not a failure.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if err := checkSettings(cfg); err != nil {
		return err
	}
	w := cfg.Metadata.Worker
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	owner := coreheartbeat.LeaseOwner(string(cfg.Role), instanceID)
	opts := runtimeOptions(w, owner, log)
	if err := opts.Validate(); err != nil {
		return err
	}
	log.Info("worker-metadata starting", "worker_owner", owner, "booru_instance", cfg.Booru.InstanceID)

	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()

	client, err := moebooru.New(cfg.Booru)
	if err != nil {
		return err
	}
	defer client.Close()

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-worker-metadata")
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
	store, err := newMetadataStore(pool)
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
	src, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.MetadataConsumer)
	if err != nil {
		return err
	}

	h, err := metadata.New(store, client, metadata.Options{Logger: log})
	if err != nil {
		return err
	}
	rt, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, opts)
	if err != nil {
		return err
	}
	tasks := []lifecycle.Task{
		{Name: "worker-runtime", Run: rt.Run},
		{Name: "nats-connection", Run: conn.Wait},
	}
	// S5: the integrity watchdog (lifecycle.enabled, default off; run it
	// on one replica) and the writeback reconcile/run loop (durable writeback settings,
	// default off: the loop idles).
	s5, err := s5wire.Open(pool, client, cfg.Writeback, cfg.Lifecycle, log)
	if err != nil {
		return err
	}
	if cfg.Lifecycle.Enabled {
		interval := cfg.Lifecycle.Interval
		tasks = append(tasks, lifecycle.Task{Name: "integrity-watchdog", Run: func(ctx context.Context) error {
			return s5.Lifecycle.Run(ctx, interval)
		}})
	}
	tasks = append(tasks, lifecycle.Task{Name: "writeback-loop", Run: s5wire.WritebackLoop(s5.Writeback, cfg.Writeback, log)})
	log.Info("s5 services", "lifecycle_watchdog", cfg.Lifecycle.Enabled, "lifecycle_interval", cfg.Lifecycle.Interval,
		"writeback_mode", cfg.Writeback.Mode, "writeback_production", cfg.Writeback.IsProduction())
	schema, err := postgres.NewSchemaCheck(pool, cfg.Postgres.Schema)
	if err != nil {
		return err
	}
	ready := []corehealth.Registration{
		{Checker: postgres.NewDatabaseCheck(pool), Required: true},
		{Checker: schema, Required: true},
		{Checker: natsjs.NewConnectionCheck(conn), Required: true},
		{Checker: natsjs.NewTopologyCheck(conn, natsjs.DefaultTopology()), Required: true},
		{Checker: booruCheck(client), Required: false},
	}
	liveAgg, readyAgg, err := health.RoleAggregators(log,
		[]corehealth.Checker{corehealth.Progress("worker_slots", rt.OldestSlotProgress, workerLiveness(w), nil)}, ready)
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
// cycle (see cmd/worker-embedding): a fetch wait, one handler call, the
// store calls around it and slack.
func workerLiveness(w config.WorkerConfig) time.Duration {
	return w.FetchMaxWait + w.HandlerTimeout + 4*w.StoreTimeout + 30*time.Second + time.Minute
}
