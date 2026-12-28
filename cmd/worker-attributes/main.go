// Command worker-attributes is the attributes worker role (S2, plan
// p2-semantic-v1/v2): it consumes attributes dispatches from the
// durable JetStream pull consumer worker-attributes, runs the shared worker
// runtime (claim, lease renewal, fenced commit, ack after durable outcome)
// with the attributes handler (internal/modules/attributes), reads each
// VERIFIED STORED revision back through the Booru API (reads only; the
// served bytes must hash to the recorded stored SHA-256), measures it in the
// isolated decoder child process (internal/infrastructure/imagebox: this
// binary re-executed with resource limits and, when the kernel allows, no
// network), classifies it under the provisional policy and commits the
// measurement, classification (technical tag proposals only; no Booru
// writeback) and, when attributes.artifact_root is set, the
// whole-jpeg-1536.v1 derivative to PostgreSQL in one fenced transaction.
//
//	worker-attributes -config configs/booeluo.example.yaml
//
// The role uses the postgres (optionally attributes.postgres), nats, booru,
// security (decoder bounds and content limits) and attributes sections.
// -healthcheck and -print-config behave as for the other workers.
package main

import (
	"context"
	"encoding/json"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/analysisprep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/regions"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semanticsteps"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	role = config.RoleWorkerAttributes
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
	// A re-executed isolated decoder child handles its request and exits.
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
		log.Error("worker-attributes failed", "error", err)
		return 1
	}
	return 0
}

// runtimeOptions maps the validated attributes.worker section to runtime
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
	w := cfg.Attributes.Worker
	if cfg.Role != role {
		return fmt.Errorf("configuration is for role %q, not %q", cfg.Role, role)
	}
	if need := w.DrainDeadline + 2*w.StoreTimeout; cfg.Shutdown.Timeout <= need {
		return fmt.Errorf("shutdown.timeout %s must exceed attributes.worker.drain_deadline + 2 x attributes.worker.store_timeout (%s)", cfg.Shutdown.Timeout, need)
	}
	if !cfg.Booru.Enabled && !cfg.CoreNativeOnlyWorker() {
		return errors.New("booru.enabled must be true for worker-attributes")
	}
	// One attempt reads the stored binding, the post and its original
	// (request timeout each), measures and derives in the child (decoder
	// timeout each) and commits.
	if need := 2*cfg.Booru.HTTP.RequestTimeout + 2*cfg.Security.Decoder.Timeout + 2*w.StoreTimeout; cfg.Booru.Enabled && w.HandlerTimeout <= need {
		return fmt.Errorf("attributes.worker.handler_timeout %s must exceed 2 x booru.http.request_timeout + 2 x security.decoder.timeout + 2 x store_timeout (%s)",
			w.HandlerTimeout, need)
	}
	return nil
}

// serve runs the role until ctx (the signal context) is canceled. A
// cancellation during startup is a clean exit (nil), not a failure.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) (err error) {
	if err := checkSettings(cfg); err != nil {
		return err
	}
	w := cfg.Attributes.Worker
	instanceID, err := coreheartbeat.NewInstanceID()
	if err != nil {
		return err
	}
	owner := coreheartbeat.LeaseOwner(string(cfg.Role), instanceID)
	opts := runtimeOptions(w, owner, log)
	if err := opts.Validate(); err != nil {
		return err
	}
	log.Info("worker-attributes starting", "worker_owner", owner, "booru_instance", cfg.Booru.InstanceID)

	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	running := false
	defer func() {
		if lifecycle.CanceledDuringStartup(ctx, running, err) {
			log.Info("shutdown requested during startup", "reason", err)
			err = nil
		}
	}()

	var client *moebooru.Client
	var legacy attributes.Booru
	if cfg.Booru.Enabled {
		client,err=moebooru.New(cfg.Booru)
		if err!=nil{return err}
		defer client.Close()
		legacy=client
	}

	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-worker-attributes")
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
	store := postgres.NewAttributesStore(pool)

	conn, err := natsjs.Connect(startCtx, cfg.NATS, string(cfg.Role), log)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := natsjs.NewProvisioner(conn.JetStream(), log).Verify(startCtx, natsjs.DefaultTopology()); err != nil {
		return fmt.Errorf("jetstream topology not ready (run migrate -provision-nats): %w", err)
	}
	src, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.AttributesConsumer)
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
	ho := attributes.Options{Policy: attributes.DefaultPolicy(), MaxInputBytes: w.MaxInputBytes, Logger: log}
	if cfg.Federation.Core.Enabled {
		c:=cfg.Federation.Core
		core,err:=coreclient.New(coreclient.Config{BaseURL:c.BaseURL,Transport:peertls.Config{
			Mode:c.Transport.TransportMode(),ProxyURL:c.Transport.ProxyURL,CAFile:c.Transport.CAFile,
			CertFile:c.Transport.CertFile,KeyFile:c.Transport.KeyFile,ServerName:c.Transport.ServerName}})
		if err!=nil{return fmt.Errorf("native Core reader: %w",err)}
		snapshots:=postgres.NewCoreSnapshotStore(pool)
		ho.ReadNative=func(ctx context.Context,job jobs.Job,tgt attributes.Target)([]byte,error){
			src,err:=snapshots.NativeMediaForJob(ctx,job.ID)
			if err!=nil{return nil,err}
			if src==nil||src.PostID!=tgt.PostID||src.FileSize!=tgt.StoredSize||src.SHA256!=hex.EncodeToString(tgt.Ref.StoredSHA256[:]){
				return nil,jobs.ErrInputInvalidated
			}
			data,err:=core.OpenNativeJobOriginal(ctx,job.ID,*src,w.MaxInputBytes)
			if errors.Is(err,federation.ErrUnauthorized)||errors.Is(err,federation.ErrForbidden)||errors.Is(err,federation.ErrRevisionOrResourceNotFound)||errors.Is(err,federation.ErrRevisionChanged){
				return nil,jobs.ErrInputInvalidated
			}
			return data,err
		}
	}
	var arts *artifactfs.Store
	if root := cfg.Attributes.ArtifactRoot; root != "" {
		if err := config.CheckDir("attributes.artifact_root", root, "a writable volume for image derivatives"); err != nil {
			return fmt.Errorf("open artifact root: %w", err)
		}
		arts, err = artifactfs.Open(root)
		if err != nil {
			return fmt.Errorf("open artifact root: %w", err)
		}
		defer arts.Close()
		ho.Artifacts = arts
		selector := analysisprep.Selector{Get: postgres.NewProfileStore(pool).Get}
		ho.SelectProfiles = selector.Whole
	}
	h, err := attributes.New(store, legacy, box, ho)
	if err != nil {
		return err
	}
	rt, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, opts)
	if err != nil {
		return err
	}
	// snapshot (p2 semantic plans) is hosted by this role: it fuses the
	// revision's observations into the next semantic snapshot (no
	// provider, no Booru), fenced by the attempt's lease.
	sem, err := knowledgesvc.NewSemanticService(pool, semantic.DefaultPolicy())
	if err != nil {
		return err
	}
	ssrc, err := natsjs.NewPullConsumer(startCtx, conn.JetStream(), natsjs.JobsStream, natsjs.SnapshotConsumer)
	if err != nil {
		return err
	}
	steps := postgres.NewStepStore(pool)
	srt, err := worker.New(ssrc, steps, postgres.NewJobStore(pool), &semanticsteps.SnapshotHandler{
		Revisions: store, Semantic: sem, Complete: stepCompleter{steps}, Log: log}, opts)
	if err != nil {
		return err
	}
	tasks := []lifecycle.Task{
		{Name: "worker-runtime", Run: rt.Run},
		{Name: "snapshot-runtime", Run: srt.Run},
		{Name: "nats-connection", Run: conn.Wait},
	}
	progress := []corehealth.Checker{corehealth.Progress("worker_slots", rt.OldestSlotProgress, workerLiveness(w), nil),
		corehealth.Progress("snapshot_slots", srt.OldestSlotProgress, workerLiveness(w), nil)}
	// region_analyze (p2-semantic-v3 region children) is hosted here: it
	// re-reads the verified stored original, crops the region in the
	// isolated decoder and stores the crop (local only, nothing is sent;
	// region embedding is not enabled). It needs the artifact root.
	if arts != nil && client!=nil {
		rart, err := regionAnalyzeRuntime(startCtx, pool, conn, client, box, arts, w.MaxInputBytes, opts, log)
		if err != nil {
			return err
		}
		tasks = append(tasks, lifecycle.Task{Name: "region-analyze-runtime", Run: rart.Run})
		progress = append(progress, corehealth.Progress("region_analyze_slots", rart.OldestSlotProgress, workerLiveness(w), nil))
	} else {
		log.Info("legacy region_analyze is not served", "artifact_root_configured",arts!=nil,"legacy_booru_enabled",client!=nil)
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
	if client!=nil{ready=append(ready,corehealth.Registration{Checker:booruCheck(client),Required:false})}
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

// stepCompleter adapts StepStore.CompleteStep to semanticsteps.Completer.
type stepCompleter struct{ s *postgres.StepStore }

func (c stepCompleter) Complete(ctx context.Context, l jobs.Lease, out json.RawMessage) error {
	_, err := c.s.CompleteStep(ctx, l, postgres.StepResult{Output: out})
	return err
}

// regionAnalyzeRuntime builds the region_analyze runtime (crops only).
func regionAnalyzeRuntime(ctx context.Context, pool *pgxpool.Pool, conn *natsjs.Conn, client *moebooru.Client, box *imagebox.Runner,
	arts *artifactfs.Store, maxInput int64, opts worker.Options, log *slog.Logger) (*worker.Runtime, error) {
	rs := postgres.NewRegionStore(pool)
	h, err := regions.NewAnalyzeHandler(regions.AnalyzeOptions{
		CropProfile:       imaging.BuiltinProfiles()[imaging.ProfileRegionJPEG1024],
		SelectCropProfile: (analysisprep.Selector{Get: postgres.NewProfileStore(pool).Get}).Region,
		Revisions:         postgres.NewAttributesStore(pool), Store: rs, Profiles: postgres.NewProfileStore(pool),
		Transfer: postgres.NewTransferStore(pool),
		Cropper:  regions.StoredCropper{Posts: rs, Booru: client, Decoder: box, Artifacts: arts, MaxInputBytes: maxInput},
		Log:      log,
	})
	if err != nil {
		return nil, err
	}
	src, err := natsjs.NewPullConsumer(ctx, conn.JetStream(), natsjs.JobsStream, natsjs.RegionAnalyzeConsumer)
	if err != nil {
		return nil, err
	}
	return worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, opts)
}
