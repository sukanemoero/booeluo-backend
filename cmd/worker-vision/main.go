// Command worker-vision is the vision recognition worker role: it consumes
// vision dispatches of the p2 semantic plans from the durable JetStream
// pull consumer worker-vision and runs the shared worker runtime with the
// vision step handler (internal/modules/vision). Each attempt reads the
// verified stored revision, its whole-jpeg-1536.v1 derivative (written by
// worker-attributes into the artifact root), calls the configured vision
// model through the campaign budget gate (reserve -> record -> dispatch ->
// settle; refused or unavailable ledger = nothing sent), and commits the
// observations together with the step completion in one fenced
// transaction.
//
//	worker-vision -config configs/booeluo.example.yaml          # serve
//	worker-vision -provider-config vision.yaml -check           # validate, read key + ledger, send nothing
//	worker-vision -provider-config vision.yaml -print-plan      # request plan + estimate (never reads the key)
//
// The role uses the postgres, nats, health, providers (config_file,
// artifact_root, ledger) and vision (worker) sections.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/derivatives"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/vision"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	role               = config.RoleWorkerVision
	startupTimeout     = time.Minute
	healthcheckTimeout = 5 * time.Second
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-sigCtx.Done()
		stopSignals()
	}()
	fs := flag.NewFlagSet(string(role), flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	cfgPath := fs.String("provider-config", "", "provider config YAML for -check/-print-plan (default: providers.config_file of -config)")
	check := fs.Bool("check", false, "validate configuration, key file and ledger; send nothing")
	printPlan := fs.Bool("print-plan", false, "print the vision request plan and exit (never reads the key)")
	healthcheck := fs.Bool("healthcheck", false, "probe this role's readiness endpoint on loopback and exit 0 when ready")
	printConfig := fs.Bool("print-config", false, "print the redacted effective configuration and exit 0")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "%s: unexpected arguments: %v\n", role, fs.Args())
		return 2
	}
	var cfg *config.Config
	if *configPath != "" {
		c, err := config.Load(config.LoadOptions{Role: role, Path: *configPath})
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		cfg = c
		if *cfgPath == "" {
			*cfgPath = cfg.Providers.ConfigFile
		}
	}
	if *printPlan || *check {
		if *cfgPath == "" {
			fmt.Fprintln(stderr, "worker-vision: -provider-config (or -config with providers.config_file) is required")
			return 2
		}
		return tooling(*cfgPath, *printPlan, cfg, stdout, stderr)
	}
	if cfg == nil {
		fmt.Fprintf(stderr, "%s: -config or BOOELUO_CONFIG is required\n", role)
		return 2
	}
	if *printConfig {
		if err := cfg.WriteEffective(stdout); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *healthcheck {
		return health.CheckCommand(stderr, cfg.Health.ListenAddress, false, healthcheckTimeout)
	}
	log, err := logging.New(stderr, logging.Options{Level: cfg.Log.SlogLevel(), Format: cfg.Log.Format, Role: string(cfg.Role)})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, w := range cfg.Warnings() {
		log.Warn("configuration warning", "warning", w)
	}
	if err := serve(sigCtx, cfg, log); err != nil {
		log.Error("worker-vision failed", "error", err)
		return 1
	}
	return 0
}

// tooling implements -print-plan and -check. -print-plan never reads a
// key. -check validates the provider file and reads the key of the vision
// connection, sending nothing; the budget ledger is checked by the serving
// role at startup (it lives in PostgreSQL) and reported by GET
// /v1/system/ai and `migrate -budget-status`.
func tooling(path string, printPlan bool, cfg *config.Config, stdout, stderr io.Writer) int {
	pc := config.ProvidersConfig{ConfigFile: path}
	if cfg != nil {
		pc.SecretsDir = cfg.Providers.SecretsDir
	}
	reg, err := providers.LoadRegistry(path, providers.RegistryOptions{SecretsDir: pc.SecretsDir})
	if err != nil {
		fmt.Fprintln(stderr, "worker-vision:", err)
		return 1
	}
	cat, err := aiwire.Catalog(reg)
	if err != nil {
		fmt.Fprintln(stderr, "worker-vision: invalid vision configuration:", err)
		return 1
	}
	if cat.Vision == nil {
		fmt.Fprintln(stderr, "worker-vision: the provider file configures no vision profile (profiles.vision)")
		return 1
	}
	if printPlan {
		_ = json.NewEncoder(stdout).Encode(cat.Vision.Adapter.Plan(1536, 1536))
		return 0
	}
	if _, err := reg.NewClient(cat.Vision.Profile.Connection); err != nil {
		fmt.Fprintln(stderr, "worker-vision:", err)
		return 1
	}
	prof := cat.Vision.Profile
	_ = json.NewEncoder(stdout).Encode(map[string]any{"ok": true, "connection": prof.Connection,
		"model": prof.Model, "routing": cat.Vision.Config.Routing, "profile_id": prof.ID,
		"profile_fingerprint": fmt.Sprintf("%x", prof.Fingerprint())})
	return 0
}

func runtimeOptions(w config.WorkerConfig, owner string, log *slog.Logger) worker.Options {
	return worker.Options{
		Owner: owner, Concurrency: w.Concurrency, LeaseDuration: w.LeaseDuration, RenewInterval: w.RenewInterval,
		HandlerTimeout: w.HandlerTimeout, StoreTimeout: w.StoreTimeout, FetchMaxWait: w.FetchMaxWait,
		NakDelay: w.NakDelay, DrainDeadline: w.DrainDeadline,
		Retry: jobs.RetryPolicy{Base: w.RetryBackoffBase, Max: w.RetryBackoffMax}, Logger: log,
	}
}

// visionCommitter adapts the fenced observation commit to vision.Committer.
type visionCommitter struct{ st *postgres.SemanticStore }

func (c visionCommitter) CompleteObservations(ctx context.Context, l jobs.Lease, obs []vision.ObservationInput) error {
	in := make([]postgres.LinkedObservation, len(obs))
	for i, o := range obs {
		in[i] = postgres.LinkedObservation{Observation: o.Observation, Links: o.Links}
	}
	return c.st.CompleteObservations(ctx, l, in)
}

func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if cfg.Role != role {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, role)
	}
	w := cfg.Vision.Worker
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	owner := coreheartbeat.LeaseOwner(string(cfg.Role), instanceID)
	opts := runtimeOptions(w, owner, log)
	if err := opts.Validate(); err != nil {
		return err
	}
	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-worker-vision")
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
	var snapshotCreds *execution.SnapshotCredentialResolver
	var coreClient *coreclient.Client
	snapshotStore := postgres.NewCoreSnapshotStore(pool)
	if cfg.Federation.OpenBao.Enabled {
		bao, err := securityclient.NewOpenBaoClient(securityclient.OpenBaoConfig{
			Address:     cfg.Federation.OpenBao.Address,
			CertMount:   cfg.Federation.OpenBao.CertMount,
			CertRole:    cfg.Federation.OpenBao.CertRole,
			KVMount:     cfg.Federation.OpenBao.KVMount,
			KVPrefix:    cfg.Federation.OpenBao.KVPrefix,
			SecretKey:   cfg.Federation.OpenBao.SecretKey,
			AllowedRefs: cfg.Federation.OpenBao.AllowedRefs,
			// Integrated mode resolves credential_version dynamically from persisted
			// 0048/0049 execution snapshots (no static pinned_versions).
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
			return fmt.Errorf("federation openbao: %w", err)
		}
		snapshotCreds, err = execution.NewSnapshotCredentialResolver(snapshotStore, bao)
		if err != nil {
			return fmt.Errorf("federation snapshot credential resolver: %w", err)
		}
		log.Info("worker-vision snapshot credential resolver wired", "openbao_address", cfg.Federation.OpenBao.Address)
	}
	if cfg.Federation.Core.Enabled {
		var err error
		coreClient, err = coreclient.New(coreclient.Config{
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
		log.Info("worker-vision Core v1.2 client wired", "core_base_url", cfg.Federation.Core.BaseURL)
	}
	var dispatchGate *execution.DispatchGate
	var corePool *execution.CoreClientPool
	if snapshotCreds != nil && coreClient != nil {
		dispatchGate = execution.NewDispatchGate(snapshotStore, coreClient, jobCancelerAdapter{store: postgres.NewJobStore(pool)})
		dynPolicy, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS: true})
		if err != nil {
			return fmt.Errorf("federation dynamic endpoint policy: %w", err)
		}
		corePool = execution.NewCoreClientPool(dispatchGate, dynPolicy)
		defer corePool.Close()
		log.Info("worker-vision authoritative revocation dispatch gate and CoreClientPool wired")
	}
	managed, err := aiwire.OpenManaged(cfg.Providers,pool,log)
	if err!=nil{return err}
	if managed!=nil{
		defer managed.Close()
		if err:=aiwire.CheckManagedRoutes(cfg);err!=nil{return err}
	}
	var prov *aiwire.Runtime
	profiles:=postgres.NewProfileStore(pool)
	if cfg.Providers.ConfigFile!="" || (managed==nil && !cfg.Federation.IsIntegrated()){
		prov,err=aiwire.Open(startCtx,cfg.Providers,aiwire.PostgresDeps(pool,log),
			providers.ProfileVision,providers.ProfileRegions,providers.ProfileCompare,providers.ProfileContentRating)
		if err!=nil{return err}
		if err:=aiwire.ValidateContentRatingRoute(cfg,prov);err!=nil{return err}
		if managed==nil && prov.Vision==nil{return errors.New("the provider file configures no vision profile (profiles.vision)")}
		for _,p:=range prov.Profiles(){if err:=verifyProfile(startCtx,profiles,p);err!=nil{return err}}
	}
	if err := config.CheckDir("providers.artifact_root", cfg.Providers.ArtifactRoot, "the derivative store written by worker-attributes"); err != nil {
		return fmt.Errorf("open artifact root: %w", err)
	}
	arts, err := artifactfs.Open(cfg.Providers.ArtifactRoot)
	if err != nil {
		return fmt.Errorf("open artifact root: %w", err)
	}
	defer arts.Close()
	log.Info("worker-vision starting","worker_owner",owner,"managed_runtime",managed!=nil)

	plan, err := cfg.RoutePlan()
	if err != nil {
		return err
	}
	if err := postgres.NewRouteStore(pool).Ensure(startCtx, plan); err != nil {
		return fmt.Errorf("messaging routes: %w", err)
	}
	conn, err := natsjs.Connect(startCtx, cfg.NATS, string(cfg.Role), log)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := natsjs.NewProvisioner(conn.JetStream(), log).Verify(startCtx, natsjs.DefaultTopology()); err != nil {
		return fmt.Errorf("jetstream topology not ready (run migrate -provision-nats): %w", err)
	}
	tasks:=[]lifecycle.Task{{Name:"nats-connection",Run:conn.Wait}}
	if coreClient != nil && dispatchGate != nil {
		watcher := execution.NewRevocationWatcher(coreClient, snapshotStore, dispatchGate)
		tasks = append(tasks, lifecycle.Task{Name: "revocation-watcher", Run: watcher.Run})
	}
	var progress []corehealth.Checker
	if managed!=nil || cfg.Federation.IsIntegrated(){
		runtimes,err:=managedVisionRuntimes(startCtx,cfg.Vision,pool,conn,arts,prov,managed,cfg.Federation.IsIntegrated(),dispatchGate,snapshotCreds,corePool,opts,log)
		if err!=nil{return err}
		if managed!=nil{
			tasks=append(tasks,lifecycle.Task{Name:"managed-client-maintenance",Run:managed.RunMaintenance},lifecycle.Task{Name:"managed-observation",Run:managed.Observe(string(cfg.Role),instanceID)})
		}
		for _,r:=range runtimes{
			tasks=append(tasks,lifecycle.Task{Name:r.name,Run:r.rt.Run})
			progress=append(progress,corehealth.Progress(r.health,r.rt.OldestSlotProgress,w.FetchMaxWait+w.HandlerTimeout+4*w.StoreTimeout+90*time.Second,nil))
		}
	}else{
		vis:=prov.Vision
		profile:=vis.Profile
		attrs:=postgres.NewAttributesStore(pool)
		src, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.VisionConsumer)
		if err != nil {
			return err
		}
		vc := vis.Config
		derivs := &derivatives.Source{Artifacts: attrs, Files: arts, Conditional: prov.Registry.AnalysisPreprocessing == content.AnalysisConditionalV2}
		h, err := vision.New(vision.Options{
			Profile: profile, Revisions: attrs, Profiles: profiles,
			Derivatives: derivs,
			Recognizer:  vis.Adapter, Commit: visionCommitter{postgres.NewSemanticStore(pool)},
			Transfer: postgres.NewTransferStore(pool),
			Routing:  vc.Routing, Upstream: vc.Routing.Upstream(), Price: vc.Prices.Snapshot,
			Bounds: budget.FormatBounds("max_tokens", vc.MaxTokens), Guard: vis.Conn.Guard(), Log: log,
		})
		if err != nil {
			return err
		}
		rt, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, opts)
		if err != nil {
			return err
		}
		tasks = append(tasks,lifecycle.Task{Name:"worker-runtime",Run:rt.Run})
		progress = append(progress,corehealth.Progress("worker_slots",rt.OldestSlotProgress,w.FetchMaxWait+w.HandlerTimeout+4*w.StoreTimeout+90*time.Second,nil))
		s4, err := startS4(startCtx, cfg.Vision, s4Deps{pool: pool, conn: conn, prov: prov, profiles: profiles,
			derivatives: derivs, opts: opts, log: log})
		if err != nil {
			return err
		}
		rating, err := startContentRating(startCtx, s4Deps{pool: pool, conn: conn, prov: prov, profiles: profiles,
			derivatives: derivs, opts: opts, log: log})
		if err != nil {
			return err
		}
		if rating != nil {
			s4 = append(s4, *rating)
		}
		for _, r := range s4 {
			tasks = append(tasks, lifecycle.Task{Name: r.name, Run: r.rt.Run})
			progress = append(progress, corehealth.Progress(r.health, r.rt.OldestSlotProgress,
				w.FetchMaxWait+w.HandlerTimeout+4*w.StoreTimeout+90*time.Second, nil))
		}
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
	}
	if prov!=nil && prov.Vision!=nil { ready=append(ready,corehealth.Registration{Checker:postgres.NewProfileCheck(profiles,prov.Vision.Profile),Required:true}) }
	liveAgg, readyAgg, err := health.RoleAggregators(log, progress, ready)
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

type profileGetter interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// verifyProfile checks the pinned profile is registered with exactly this
// worker's definition (migrate -seed-profiles registers it).
func verifyProfile(ctx context.Context, profiles profileGetter, want jobs.Profile) error {
	got, err := profiles.Get(ctx, want.ID)
	if errors.Is(err, jobs.ErrNotFound) {
		return fmt.Errorf("provider profile %q is not registered (run migrate; with a legacy provider file: migrate -seed-profiles): %w", want.ID, err)
	}
	if err != nil {
		return fmt.Errorf("load provider profile %q: %w", want.ID, err)
	}
	if got.Fingerprint() != want.Fingerprint() {
		return fmt.Errorf("%w: registered provider profile %q differs from this worker's configuration (profiles are immutable: use a new profile id in the provider file)", jobs.ErrConflict, want.ID)
	}
	return nil
}

type jobCancelerAdapter struct{ store *postgres.JobStore }

func (a jobCancelerAdapter) RequestCancel(ctx context.Context, jobID string) error {
	_, err := a.store.RequestCancel(ctx, jobID)
	return err
}
