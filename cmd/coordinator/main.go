// Command coordinator is the scheduling role: it periodically advances
// durable job state in PostgreSQL (see internal/modules/coordinator for the
// tick phases and their guarantees). It requires PostgreSQL only; dispatches
// reach the broker through outbox rows published by the outbox role.
//
//	coordinator -config configs/booeluo.example.yaml
//
// The configuration file may also be given with BOOELUO_CONFIG. The role
// uses the postgres and coordinator sections. At startup it verifies that the
// database schema is migrated (it never migrates). SIGINT/SIGTERM stop
// ticking; a scheduling transaction in progress is rolled back (each
// candidate is either fully changed or untouched) and the process exits 0
// within shutdown.timeout. P0 runs a single replica, but concurrent
// coordinators are safe.
//
// With -healthcheck the binary does not run the role: it loads the same
// configuration, probes the role's readiness endpoint on loopback and exits
// 0 when ready, 1 otherwise (the container health check; scratch images
// have no shell or HTTP client). The coordinator serves the readiness
// endpoint on health.listen_address (BOOELUO_HEALTH_LISTEN_ADDRESS, loopback
// only; disabled when empty): ready means PostgreSQL reachable with a
// verified schema. Like every role it records its readiness as a heartbeat
// (internal/runtime/heartbeat) every health.heartbeat_interval; it also
// deletes heartbeat rows older than health.retention.
//
// With -print-config the binary loads and validates the configuration for
// its role, prints the redacted effective configuration (with the source of
// every postgres setting) to standard output and exits 0 without connecting
// to anything. At startup it logs the effective PostgreSQL target and the
// sources of its settings ("postgres configuration"), never secret values.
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

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/coordinator"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
)

// startupTimeout bounds connecting and verifying the schema.
const startupTimeout = time.Minute

// healthcheckTimeout bounds the -healthcheck probe (below the Compose
// health check timeout).
const healthcheckTimeout = 5 * time.Second

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	// Signals are owned from the very start (see cmd/outbox): a signal
	// during startup ends the process cleanly, and after the first signal
	// a second one terminates immediately.
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-sigCtx.Done()
		stopSignals()
	}()

	fs := flag.NewFlagSet("coordinator", flag.ContinueOnError)
	configPath := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	healthcheck := fs.Bool("healthcheck", false, "probe this role's readiness endpoint on loopback and exit 0 when ready (container health check)")
	printConfig := fs.Bool("print-config", false, "print the redacted effective configuration with the source of each postgres setting and exit 0 (connects to nothing)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "coordinator: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "coordinator: -config or BOOELUO_CONFIG is required")
		return 2
	}

	cfg, err := config.Load(config.LoadOptions{Role: config.RoleCoordinator, Path: *configPath})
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
	if *healthcheck {
		return health.CheckCommand(os.Stderr, cfg.Health.ListenAddress, false, healthcheckTimeout)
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
		log.Error("coordinator failed", "error", err)
		return 1
	}
	return 0
}

// options maps the validated coordinator section to module options.
func options(c config.CoordinatorConfig, log *slog.Logger) coordinator.Options {
	return coordinator.Options{
		PollInterval:     c.PollInterval,
		BatchSize:        c.BatchSize,
		ReclaimBatchSize: c.ReclaimBatchSize,
		Redispatch:       jobs.RedispatchPolicy{StaleAfter: c.StaleDispatchAfter, MaxRedispatches: c.MaxRedispatches},
		Retry:            jobs.RetryPolicy{Base: c.RetryBackoffBase, Max: c.RetryBackoffMax},
		Logger:           log,
	}
}

// serve runs the role until ctx (the signal context) is canceled. A
// cancellation during startup is a clean exit (nil), not a failure.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if cfg.Role != config.RoleCoordinator {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, config.RoleCoordinator)
	}
	// Validate the options before touching any dependency.
	opts := options(cfg.Coordinator, log)
	if err := opts.Validate(); err != nil {
		return err
	}

	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	// A stop signal during startup is a clean exit; once lifecycle.Run
	// owns the process, its errors (failed tasks, drain or shutdown
	// timeout) always propagate, even though ctx is canceled by then.
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-coordinator")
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

	// Bind new dispatches to the configured route plan (legacy: every
	// step on default/1); register the route revisions first.
	plan, err := cfg.RoutePlan()
	if err != nil {
		return err
	}
	if err := postgres.NewRouteStore(pool).Ensure(startCtx, plan); err != nil {
		return fmt.Errorf("messaging routes: %w", err)
	}
	log.Info("messaging routes", "backends", len(plan.Specs()))
	coord, err := coordinator.New(postgres.NewRoutedSchedulerStore(pool, plan), opts)
	if err != nil {
		return err
	}
	tasks := []lifecycle.Task{{Name: "coordinator", Run: coord.Run}}
	// Health: live while the tick loop completes ticks (failed ones count)
	// within coordinatorLiveness; ready when also PostgreSQL answers and
	// the schema is verified. NATS is not a dependency.
	schema, err := postgres.NewSchemaCheck(pool, cfg.Postgres.Schema)
	if err != nil {
		return err
	}
	live, ready, err := health.RoleAggregators(log,
		[]corehealth.Checker{corehealth.Progress("coordinator_loop", coord.LastProgress, coordinatorLiveness(cfg.Coordinator), nil)},
		[]corehealth.Registration{
			{Checker: postgres.NewDatabaseCheck(pool), Required: true},
			{Checker: schema, Required: true},
		})
	if err != nil {
		return err
	}
	if cfg.Health.ListenAddress != "" {
		hs, err := health.Listen(health.Options{Address: cfg.Health.ListenAddress, Live: live, Ready: ready})
		if err != nil {
			return err
		}
		defer hs.Close()
		log.Info("health listener started", "address", hs.Addr())
		tasks = append(tasks, lifecycle.Task{Name: "health", Run: hs.Run})
	}
	// Heartbeat (service_heartbeats); the coordinator also owns the
	// retention cleanup of old rows.
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	hbStore := postgres.NewHeartbeatStore(pool)
	hbOpts := heartbeat.RoleOptions(cfg.Health, cfg.Role, instanceID, cfg.Shutdown.Timeout, ready, hbStore, log)
	hbOpts.Cleaner, hbOpts.Retention = hbStore, cfg.Health.Retention
	hb, err := heartbeat.New(hbOpts)
	if err != nil {
		return err
	}
	tasks = append(tasks, lifecycle.Task{Name: "heartbeat", Run: hb.Run})
	running = true
	return lifecycle.Run(ctx, lifecycle.Options{Logger: log, ShutdownTimeout: cfg.Shutdown.Timeout}, tasks...)
}

// coordinatorLiveness is how long the tick loop may go without completing a
// tick before the role is reported not live: ten poll intervals, at least
// two minutes (a tick's database calls fail rather than hang when
// PostgreSQL is down).
func coordinatorLiveness(c config.CoordinatorConfig) time.Duration {
	return max(10*c.PollInterval, 2*time.Minute)
}
