// Command worker-embedding is the embedding worker role: it consumes
// embedding dispatches from the durable JetStream pull consumer
// worker-embedding, runs the shared worker runtime (internal/runtime/worker:
// claim, lease renewal, fenced commit, ack after durable outcome) with the
// embedding handler and the deterministic mock embedder, and commits the
// results to PostgreSQL.
//
//	worker-embedding -config configs/booeluo.example.yaml
//
// The configuration file may also be given with BOOELUO_CONFIG. The role
// uses the postgres, nats and worker sections. At startup it verifies (and
// never creates) the database schema, the JetStream topology and the
// registered provider profile mock-embedding-v1 (seed it explicitly with
// `migrate -seed-profiles`). Inputs are read only from worker.fixture_root
// (and worker.staging_root when set). SIGINT/SIGTERM stop fetching, let
// in-flight attempts finish within worker.drain_deadline, then cancel them
// (recorded as retryable worker_shutdown failures), close connections and
// exit 0 within shutdown.timeout.
//
// With -healthcheck the binary does not run the role: it loads the same
// configuration, probes the role's readiness endpoint on loopback and exits
// 0 when ready, 1 otherwise (the container health check; scratch images
// have no shell or HTTP client). The worker serves the readiness
// endpoint on health.listen_address (BOOELUO_HEALTH_LISTEN_ADDRESS, loopback
// only; disabled when empty): ready means PostgreSQL reachable with a
// verified schema and the NATS connection established. Like every role it
// records its readiness as a heartbeat (internal/runtime/heartbeat) every
// health.heartbeat_interval; its step lease owner is
// "worker-embedding-<instance id>" (a random per-process UUID, no host
// name), so GET /v1/workers attributes leases to heartbeats.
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
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// startupTimeout bounds connecting and verifying dependencies.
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

	fs := flag.NewFlagSet("worker-embedding", flag.ContinueOnError)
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
		fmt.Fprintf(os.Stderr, "worker-embedding: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "worker-embedding: -config or BOOELUO_CONFIG is required")
		return 2
	}

	cfg, err := config.Load(config.LoadOptions{Role: config.RoleWorkerEmbedding, Path: *configPath})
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
		log.Error("worker-embedding failed", "error", err)
		return 1
	}
	return 0
}

// runtimeOptions maps the validated worker section to runtime options.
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

// serve runs the role until ctx (the signal context) is canceled. A
// cancellation during startup is a clean exit (nil), not a failure.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if cfg.Role != config.RoleWorkerEmbedding {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, config.RoleWorkerEmbedding)
	}
	if need := cfg.Worker.DrainDeadline + 2*cfg.Worker.StoreTimeout; cfg.Shutdown.Timeout <= need {
		return fmt.Errorf("shutdown.timeout %s must exceed worker.drain_deadline + 2 x worker.store_timeout (%s)", cfg.Shutdown.Timeout, need)
	}
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	owner := coreheartbeat.LeaseOwner(string(cfg.Role), instanceID)
	// Validate the runtime options before touching any dependency.
	opts := runtimeOptions(cfg.Worker, owner, log)
	if err := opts.Validate(); err != nil {
		return err
	}
	embedder, err := mock.New(mock.Profile())
	if err != nil {
		return err
	}
	log.Info("worker-embedding starting", "worker_owner", owner, "profile_id", embedder.Profile().ID)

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

	if err := checkInputRoots(cfg.Worker); err != nil {
		return fmt.Errorf("open input roots: %w", err)
	}
	inputs, err := fixturefs.OpenInputs(cfg.Worker.FixtureRoot, cfg.Worker.StagingRoot, cfg.Worker.MaxInputBytes)
	if err != nil {
		return fmt.Errorf("open input roots: %w", err)
	}
	defer inputs.Close()

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-worker-embedding")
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
	profiles := postgres.NewProfileStore(pool)
	if err := verifyProfile(startCtx, profiles, embedder.Profile()); err != nil {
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
	src, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		return err
	}

	var embedInput embedding.Input = inputs
	var coreClient *coreclient.Client
	if cfg.Federation.Core.Enabled {
		cc, err := coreclient.New(coreclient.Config{
			BaseURL: cfg.Federation.Core.BaseURL,
			Transport: peertls.Config{
				Mode:       cfg.Federation.Core.Transport.TransportMode(),
				ProxyURL:   cfg.Federation.Core.Transport.ProxyURL,
				CAFile:     cfg.Federation.Core.Transport.CAFile,
				CertFile:   cfg.Federation.Core.Transport.CertFile,
				KeyFile:    cfg.Federation.Core.Transport.KeyFile,
				ServerName: cfg.Federation.Core.Transport.ServerName,
			},
		})
		if err != nil {
			return fmt.Errorf("federation core client: %w", err)
		}
		coreClient = cc
		embedInput = &execution.CoreOriginalInput{
			Fallback: inputs,
			Core:     coreClient,
			MaxBytes: cfg.Worker.MaxInputBytes,
			Token: func(_ context.Context) (secrets.Secret, error) {
				tok := os.Getenv("BOOELUO_CORE_LIBRARY_TOKEN")
				if tok == "" {
					return secrets.Secret{}, errors.New("core library bearer token not present")
				}
				return secrets.New(tok), nil
			},
		}
		log.Info("worker-embedding Core v1.2 original reader enabled", "core_base_url", cfg.Federation.Core.BaseURL)
	}

	steps := postgres.NewStepStore(pool)
	assetStore := postgres.NewAssetStore(pool)
	baseHandler, err := embedding.New(assetStore, profiles, steps, embedInput, embedder, log)
	if err != nil {
		return err
	}
	var h worker.Handler = baseHandler
	if cfg.Federation.IsIntegrated() || coreClient != nil {
		snapshotStore := postgres.NewCoreSnapshotStore(pool)
		var snapshotCreds *execution.SnapshotCredentialResolver
		if cfg.Federation.OpenBao.Enabled {
			bao, err := securityclient.NewOpenBaoClient(securityclient.OpenBaoConfig{
				Address:     cfg.Federation.OpenBao.Address,
				CertMount:   cfg.Federation.OpenBao.CertMount,
				CertRole:    cfg.Federation.OpenBao.CertRole,
				KVMount:     cfg.Federation.OpenBao.KVMount,
				KVPrefix:    cfg.Federation.OpenBao.KVPrefix,
				SecretKey:   cfg.Federation.OpenBao.SecretKey,
				AllowedRefs: cfg.Federation.OpenBao.AllowedRefs,
				Transport: peertls.Config{
					Mode:              cfg.Federation.OpenBao.Transport.TransportMode(),
					ProxyURL:          cfg.Federation.OpenBao.Transport.ProxyURL,
					CAFile:            cfg.Federation.OpenBao.Transport.CAFile,
					CertFile:          cfg.Federation.OpenBao.Transport.CertFile,
					KeyFile:           cfg.Federation.OpenBao.Transport.KeyFile,
					ServerName:        cfg.Federation.OpenBao.Transport.ServerName,
					RequiredSPIFFESAN: cfg.Federation.Delegation.RequiredSPIFFESAN,
				},
			})
			if err != nil {
				return fmt.Errorf("worker-embedding openbao client: %w", err)
			}
			snapshotCreds, err = execution.NewSnapshotCredentialResolver(snapshotStore, bao)
			if err != nil {
				return fmt.Errorf("worker-embedding snapshot credential resolver: %w", err)
			}
		}
		var gate *execution.DispatchGate
		if coreClient != nil {
			gate = execution.NewDispatchGate(snapshotStore, coreClient, embeddingJobCanceler{store: postgres.NewJobStore(pool)})
		}
		pol, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS: true})
		if err != nil {
			return fmt.Errorf("worker-embedding dynamic endpoint policy: %w", err)
		}
		corePool := execution.NewCoreClientPool(gate, pol)
		defer corePool.Close()
		h = &aiwire.CoreStep{
			Name:       jobs.P0EmbeddingStep,
			Binding:    "embedding",
			Integrated: cfg.Federation.IsIntegrated(),
			Gate:       gate,
			Resolver:   snapshotCreds,
			Pool:       corePool,
			BuildCore: func(_ context.Context, snap federation.StoredSnapshot, creds map[string]federation.SecretMaterial, httpClient *http.Client) (worker.Handler, error) {
				rb, err := aiwire.ResolveSnapshotBinding(snap, "embedding", creds, httpClient, log)
				if err != nil {
					return nil, err
				}
				if rb.EmbeddingDimensions < 1 {
					return nil, errors.New("embedding model revision lacks positive embedding_dimensions")
				}
				hasEmbedCap := len(rb.Capabilities) == 0
				for _, c := range rb.Capabilities {
					if c == "embeddings" || c == "embedding" {
						hasEmbedCap = true
						break
					}
				}
				if !hasEmbedCap {
					return nil, errors.New("embedding model revision does not declare embeddings capability")
				}
				adapter, _, err := aiwire.BuildCoreEmbeddingAdapter(rb, rb.EmbeddingDimensions)
				if err != nil {
					return nil, err
				}
				realProfile := rb.Profile
				realProfile.Capability = jobs.CapabilityEmbedding
				realProfile.Dimension = rb.EmbeddingDimensions
				return embedding.New(assetStore, profiles, steps, embedInput, &coreSnapshotEmbedder{
					profile: realProfile,
					adapter: adapter,
				}, log)
			},
			Next: baseHandler,
		}
		log.Info("worker-embedding Core snapshot gate enabled", "integrated", cfg.Federation.IsIntegrated())
	}
	rt, err := worker.New(src, steps, postgres.NewJobStore(pool), h, opts)
	if err != nil {
		return err
	}
	tasks := []lifecycle.Task{
		{Name: "worker-runtime", Run: rt.Run},
		{Name: "nats-connection", Run: conn.Wait},
	}
	var p2 *p2Runtimes
	if cfg.ProvidersEnabled() {
		p2, err = startP2(startCtx, cfg, pool, conn, profiles, opts, log)
		if err != nil {
			return err
		}
		if p2 != nil {
			defer p2.close()
			if p2.managed!=nil{tasks=append(tasks,lifecycle.Task{Name:"managed-client-maintenance",Run:p2.managed.RunMaintenance},lifecycle.Task{Name:"managed-observation",Run:p2.managed.Observe(string(cfg.Role),instanceID)})}
			tasks = append(tasks, lifecycle.Task{Name: "embed-image-runtime", Run: p2.embed.Run},
				lifecycle.Task{Name: "index-runtime", Run: p2.index.Run})
			for _, rep := range p2.representations {
				tasks = append(tasks, lifecycle.Task{Name: "embed-" + rep.name + "-runtime", Run: rep.runtime.Run})
			}
		}
	}
	// Health: live while every slot loop starts fetch cycles within
	// workerLiveness; ready when also PostgreSQL answers with a verified
	// schema, NATS is connected, the JetStream topology including the
	// durable consumer is present and compatible, the pinned provider
	// profile is registered, and the input roots are readable.
	schema, err := postgres.NewSchemaCheck(pool, cfg.Postgres.Schema)
	if err != nil {
		return err
	}
	ready := []corehealth.Registration{
		{Checker: postgres.NewDatabaseCheck(pool), Required: true},
		{Checker: schema, Required: true},
		{Checker: natsjs.NewConnectionCheck(conn), Required: true},
		{Checker: natsjs.NewTopologyCheck(conn, natsjs.DefaultTopology()), Required: true},
		{Checker: postgres.NewProfileCheck(profiles, embedder.Profile()), Required: true},
		{Checker: fixturefs.NewDirCheck(fixturefs.CheckFixtures, cfg.Worker.FixtureRoot, fixturefs.CodeFixturesUnreadable), Required: true},
	}
	if cfg.Worker.StagingRoot != "" {
		ready = append(ready, corehealth.Registration{Required: true,
			Checker: fixturefs.NewDirCheck(fixturefs.CheckStaging, cfg.Worker.StagingRoot, fixturefs.CodeStagingUnreadable)})
	}
	live := []corehealth.Checker{corehealth.Progress("worker_slots", rt.OldestSlotProgress, workerLiveness(cfg.Worker), nil)}
	if p2 != nil {
		// A second profile check needs its own name (check names are unique).
		if p2.profile.ID!=""{
			p2check := postgres.NewProfileCheck(profiles, p2.profile)
			ready = append(ready, corehealth.Registration{Checker: corehealth.CheckFunc("p2_embedding_profile", p2check.Check), Required: true})
		}
		live = append(live, corehealth.Progress("embed_image_slots", p2.embed.OldestSlotProgress, workerLiveness(cfg.Worker), nil),
			corehealth.Progress("index_slots", p2.index.OldestSlotProgress, workerLiveness(cfg.Worker), nil))
		for _, rep := range p2.representations {
			if rep.profile.ID!=""{
				check := postgres.NewProfileCheck(profiles, rep.profile)
				ready = append(ready, corehealth.Registration{Checker: corehealth.CheckFunc("representation_"+rep.name+"_profile", check.Check), Required: true})
			}
			live = append(live, corehealth.Progress("embed_"+rep.name+"_slots", rep.runtime.OldestSlotProgress, workerLiveness(cfg.Worker), nil))
		}
	}
	liveAgg, readyAgg, err := health.RoleAggregators(log, live, ready)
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
	// Heartbeat (service_heartbeats) with the same readiness report.
	hb, err := heartbeat.New(heartbeat.RoleOptions(cfg.Health, cfg.Role, instanceID, cfg.Shutdown.Timeout, readyAgg,
		postgres.NewHeartbeatStore(pool), log))
	if err != nil {
		return err
	}
	tasks = append(tasks, lifecycle.Task{Name: "heartbeat", Run: hb.Run})
	// lifecycle.Run registers its own signal handler too; ctx (canceled by a
	// signal) covers the instant before it does. Connections are closed by
	// the deferred calls after the runtime has drained.
	running = true
	return lifecycle.Run(ctx, lifecycle.Options{Logger: log, ShutdownTimeout: cfg.Shutdown.Timeout}, tasks...)
}

// checkInputRoots reports an unusable input root by its setting:
// fixture_root is always required (it may be empty), staging_root only when
// set.
func checkInputRoots(w config.WorkerConfig) error {
	if err := config.CheckDir("worker.fixture_root", w.FixtureRoot, "the registered fixture files (read-only; may be empty)"); err != nil {
		return err
	}
	if w.StagingRoot == "" {
		return nil
	}
	return config.CheckDir("worker.staging_root", w.StagingRoot, "the api role's upload staging volume (read-only)")
}

// profileGetter reads a provider profile.
type profileGetter interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// verifyProfile checks that the embedder's pinned profile is registered with
// exactly the same definition. The worker never registers it itself.
func verifyProfile(ctx context.Context, profiles profileGetter, want jobs.Profile) error {
	got, err := profiles.Get(ctx, want.ID)
	if errors.Is(err, jobs.ErrNotFound) {
		return fmt.Errorf("provider profile %q is not registered (run migrate -seed-profiles): %w", want.ID, err)
	}
	if err != nil {
		return fmt.Errorf("load provider profile %q: %w", want.ID, err)
	}
	if got.Fingerprint() != want.Fingerprint() {
		return fmt.Errorf("%w: registered provider profile %q differs from this worker's pinned profile", jobs.ErrConflict, want.ID)
	}
	return nil
}

// workerLiveness is how long a slot loop may go without starting a fetch
// cycle: one fetch (fetch_max_wait), one attempt (handler_timeout plus the
// bounded claim, commit and settle calls) or the maximum fetch error
// backoff (30s), plus a minute.
func workerLiveness(w config.WorkerConfig) time.Duration {
	return w.FetchMaxWait + w.HandlerTimeout + 4*w.StoreTimeout + 30*time.Second + time.Minute
}

type embeddingJobCanceler struct{ store *postgres.JobStore }

func (a embeddingJobCanceler) RequestCancel(ctx context.Context, jobID string) error {
	_, err := a.store.RequestCancel(ctx, jobID)
	return err
}

// coreSnapshotEmbedder adapts a real snapshot-backed providers.Embeddings
// client to embedding.Embedder so integrated mode never falls back to mock.
type coreSnapshotEmbedder struct {
	profile jobs.Profile
	adapter *providers.Embeddings
}

func (e *coreSnapshotEmbedder) Profile() jobs.Profile { return e.profile }

func (e *coreSnapshotEmbedder) Embed(ctx context.Context, data []byte) ([]float32, error) {
	if e.adapter == nil {
		return nil, errors.New("core embedding adapter not initialized")
	}
	res, err := e.adapter.Embed(ctx, provider.EmbedRequest{
		Items: []provider.EmbedItem{{Text: string(data)}},
	})
	if err != nil {
		return nil, err
	}
	if len(res.Vectors) != 1 || len(res.Vectors[0]) == 0 {
		return nil, errors.New("core embedding adapter returned empty vector")
	}
	return res.Vectors[0], nil
}
