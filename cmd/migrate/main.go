// Command migrate is the one-shot schema migration entrypoint. It is run
// separately from application startup (for example as a Compose one-shot
// service) and exits non-zero on any failure.
//
//	migrate -config configs/booeluo.example.yaml            # apply pending migrations
//	migrate -config ... -verify                              # only check compatibility
//	migrate -config ... -fixture-root testdata/fixtures \
//	        -register-fixture images/cat.png                 # also register a fixture asset
//
//	migrate -config ... -seed-profiles                       # also register the built-in provider profiles
//	migrate -config ... -provision-nats                      # also provision JetStream
//	migrate -config ... -verify -provision-nats              # verify schema and JetStream only
//	migrate -config ... -create-schema                       # also create a missing postgres.schema
//
// Migrations apply to postgres.schema (BOOELUO_POSTGRES_SCHEMA, default
// public). A schema that does not exist fails with exit status 1 unless
// -create-schema is given: it then runs CREATE SCHEMA IF NOT EXISTS under the
// migration lock before the migrations (needs the CREATE privilege on the
// database; an existing schema is used as is). -create-schema cannot be
// combined with -verify, which never changes anything.
//
// -lock-timeout bounds the wait for the migration lock held by a concurrent
// migrator (default 60s). Re-registering a fixture whose asset revision was
// invalidated (or whose asset was deleted) fails with exit status 1.
//
// -provision-nats is the explicit one-shot JetStream bootstrap: after the
// migrations it creates the IMAGEGRAPH_JOBS / IMAGEGRAPH_EVENTS streams and
// the durable embedding consumer if missing, accepts identical existing
// ones, and fails (without changing anything) on incompatible drift. With
// -verify it only checks them. Long-running roles never create streams.
//
// -seed-profiles is the explicit bootstrap of the built-in provider
// profiles (P0: mock-embedding-v1 of the deterministic mock embedder; p2:
// the pinned OpenRouter vision, whole-image embedding and text rerank
// profiles, plus the visual vector space p2-visual-gemini2-1536-v1 and its
// embedding member). It is
// idempotent: an identical existing profile is accepted, a different
// definition under the same ID fails (profiles are immutable). Workers only
// verify the profile at startup; they never register it.
//
// The configuration file may also be given with BOOELUO_CONFIG (role
// "migrate"). Only the PostgreSQL section is used, plus the NATS section
// when -provision-nats is given; plain migrations never need NATS.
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
	"strings"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/logging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
)

type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	configPath := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	verify := fs.Bool("verify", false, "only verify that the schema is fully migrated and compatible")
	fixtureRoot := fs.String("fixture-root", "", "directory containing fixture files")
	fixtureMax := fs.Int64("fixture-max-bytes", fixturefs.DefaultMaxBytes, "maximum fixture file size")
	lockTimeout := fs.Duration("lock-timeout", postgres.DefaultMigrationLockTimeout, "maximum wait for the migration lock held by another migrator")
	seedProfiles := fs.Bool("seed-profiles", false, "also register the built-in provider profiles (idempotent)")
	createSchema := fs.Bool("create-schema", false, "create postgres.schema if it does not exist (CREATE SCHEMA IF NOT EXISTS) before migrating")
	provisionNATS := fs.Bool("provision-nats", false, "also provision (or with -verify, verify) the JetStream streams and consumers")
	printConfig := fs.Bool("print-config", false, "print the redacted effective configuration with the source of each postgres setting and exit 0 (connects to nothing)")
	aiCheckFlag := fs.Bool("ai-check", false, "validate the AI provider file and print its non-secret summary (no database, no key) and exit")
	budgetStatus := fs.Bool("budget-status", false, "print the spending summary of every configured budget account and exit")
	budgetUnresolved := fs.Bool("budget-unresolved", false, "list reservations that hold money without a known outcome and exit")
	budgetResolve := fs.String("budget-resolve", "", "reservation id (res-...) to resolve with -actual-usd and -note, then exit")
	actualUSD := fs.String("actual-usd", "", "with -budget-resolve: what the provider really charged (decimal; 0 when the request never ran)")
	resolveNote := fs.String("note", "", "with -budget-resolve: how the cost was established (recorded)")
	var fixtures stringList
	fs.Var(&fixtures, "register-fixture", "fixture path relative to -fixture-root to register (repeatable)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "migrate: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if *lockTimeout <= 0 {
		fmt.Fprintln(os.Stderr, "migrate: -lock-timeout must be positive")
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "migrate: -config or BOOELUO_CONFIG is required")
		return 2
	}
	if len(fixtures) > 0 && (*fixtureRoot == "" || *verify) {
		fmt.Fprintln(os.Stderr, "migrate: -register-fixture requires -fixture-root and cannot be combined with -verify")
		return 2
	}

	if *seedProfiles && *verify {
		fmt.Fprintln(os.Stderr, "migrate: -seed-profiles cannot be combined with -verify")
		return 2
	}
	if *createSchema && *verify {
		fmt.Fprintln(os.Stderr, "migrate: -create-schema cannot be combined with -verify")
		return 2
	}
	if *budgetResolve != "" && (*actualUSD == "" || *resolveNote == "") {
		fmt.Fprintln(os.Stderr, "migrate: -budget-resolve requires -actual-usd and -note")
		return 2
	}

	opts := config.LoadOptions{Role: config.RoleMigrate, Path: *configPath}
	if *provisionNATS {
		opts.AlsoRequire = []config.Dependency{config.DependencyNATS}
	}
	cfg, err := config.Load(opts)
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
	if *aiCheckFlag || *budgetStatus || *budgetUnresolved || *budgetResolve != "" {
		var err error
		if *aiCheckFlag {
			err = aiCheck(cfg, os.Stdout)
		} else {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			err = budgetCommand(ctx, cfg, os.Stdout, *budgetUnresolved, *budgetResolve, *actualUSD, *resolveNote)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "migrate:", err)
			return 1
		}
		return 0
	}
	log, err := logging.New(os.Stderr, logging.Options{Level: cfg.Log.SlogLevel(), Format: cfg.Log.Format, Role: string(cfg.Role)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	// Refuse invalid effective AI routing before connecting to PostgreSQL
	// or provisioning JetStream. Catalog is plan-only: no provider key or
	// inference request. Verification-only migration retains its old scope.
	if !*verify && cfg.ProvidersEnabled() && cfg.Providers.ConfigFile != "" {
		if _, err := checkedAICatalog(cfg); err != nil {
			log.Error("AI configuration check failed", "error", err)
			return 1
		}
	}
	// Non-fatal configuration findings (e.g. a secret configured both as
	// a file and directly; the file is used). They name settings only.
	for _, w := range cfg.Warnings() {
		log.Warn("configuration warning", "warning", w)
	}
	// Effective PostgreSQL target and the source of each setting (no
	// secret values). migrate always uses the top-level postgres block and
	// its own fixed pool size (migratePoolMaxConns), not postgres.max_conns.
	log.Info("postgres configuration", append(cfg.PostgresLogArgs(), "migrate_pool_max_conns", migratePoolMaxConns)...)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := migrate(ctx, cfg, log, *verify, *createSchema, *lockTimeout, *seedProfiles, *fixtureRoot, *fixtureMax, fixtures); err != nil {
		log.Error("migrate failed", "error", err)
		return 1
	}
	if *provisionNATS {
		if err := provision(ctx, cfg, log, *verify); err != nil {
			log.Error("jetstream provisioning failed", "error", err)
			return 1
		}
	}
	return 0
}

// provision creates (or only verifies) the JetStream topology on the
// default backend (top-level nats) and on every named backend
// (nats_backends), each through its own connection and credentials.
func provision(ctx context.Context, cfg *config.Config, log *slog.Logger, verifyOnly bool) error {
	if err := provisionBackend(ctx, cfg.NATS, string(cfg.Role), log.With("backend", "default"), verifyOnly); err != nil {
		return err
	}
	for _, name := range cfg.ResolvedBackends() {
		nc, err := cfg.RequireNamedBackend(name)
		if err != nil {
			return err
		}
		if err := provisionBackend(ctx, nc, string(cfg.Role)+"-"+name, log.With("backend", name), verifyOnly); err != nil {
			return fmt.Errorf("backend %s: %w", name, err)
		}
	}
	return nil
}

func provisionBackend(ctx context.Context, nc config.NATSConfig, name string, log *slog.Logger, verifyOnly bool) error {
	conn, err := natsjs.Connect(ctx, nc, name, log)
	if err != nil {
		return err
	}
	defer conn.Close()
	p := natsjs.NewProvisioner(conn.JetStream(), log)
	if verifyOnly {
		if err := p.Verify(ctx, natsjs.DefaultTopology()); err != nil {
			return err
		}
		log.Info("jetstream topology verified")
		return nil
	}
	if err := p.Provision(ctx, natsjs.DefaultTopology()); err != nil {
		return err
	}
	log.Info("jetstream topology provisioned")
	return nil
}

// migratePoolMaxConns is the fixed pool size of migrate, independent of
// postgres.max_conns (which sizes the long-running roles' pools): a
// one-shot command that applies migrations serially on the connection
// holding the migration advisory lock needs only a small pool. migrate has
// no module override block; it always connects with the top-level postgres
// settings.
const migratePoolMaxConns = 2

// builtinProfiles are the provider profiles registered by -seed-profiles:
// the P0 mock profile and the pinned p2 profiles
// (vision, whole-image embedding, text rerank, region detection, ACG
// comparison; aiwire.PinnedProfiles).
func builtinProfiles() ([]jobs.Profile, error) {
	p2, err := aiwire.PinnedProfiles()
	if err != nil {
		return nil, err
	}
	return append([]jobs.Profile{mock.Profile()}, p2...), nil
}

func migrate(ctx context.Context, cfg *config.Config, log *slog.Logger, verifyOnly, createSchema bool, lockTimeout time.Duration, seedProfiles bool, fixtureRoot string, fixtureMax int64, fixtures []string) error {
	pc, err := postgres.PoolConfig(cfg.Postgres, "booeluo-migrate")
	if err != nil {
		return err
	}
	pc.MaxConns = migratePoolMaxConns
	pool, err := postgres.Connect(ctx, pc)
	if err != nil {
		return err
	}
	defer pool.Close()

	m, err := postgres.NewMigrator(pool, cfg.Postgres.Schema, log)
	if err != nil {
		return err
	}
	m.LockTimeout = lockTimeout
	m.CreateSchema = createSchema
	if verifyOnly {
		if err := m.Verify(ctx); err != nil {
			return err
		}
		log.Info("schema verified", "schema", m.Schema())
		return nil
	}
	applied, err := m.Apply(ctx)
	if err != nil {
		return err
	}
	log.Info("migrations complete", "schema", m.Schema(), "applied", len(applied))

	if seedProfiles {
		profiles := postgres.NewProfileStore(pool)
		builtin, err := builtinProfiles()
		if err != nil {
			return err
		}
		for _, p := range builtin {
			created, err := profiles.Register(ctx, p)
			if err != nil {
				return fmt.Errorf("seed profile %q: %w", p.ID, err)
			}
			log.Info("provider profile registered", "profile_id", p.ID, "dimension", p.Dimension,
				"fingerprint", fmt.Sprintf("%x", p.Fingerprint()), "created", created)
		}
		// The p2 visual vector space and its (document + text query) member.
		vs := postgres.NewVectorStore(pool)
		created, err := vs.CreateSpace(ctx, aiwire.VisualSpace())
		if err != nil {
			return fmt.Errorf("seed vector space: %w", err)
		}
		mcreated, err := vs.AddMember(ctx, aiwire.VisualMember())
		if err != nil {
			return fmt.Errorf("seed vector space member: %w", err)
		}
		log.Info("vector space registered", "space_id", aiwire.VisualSpace().ID, "created", created, "member_created", mcreated)
	}

	if err := provisionAI(ctx, cfg, pool, log); err != nil {
		return err
	}

	if len(fixtures) == 0 {
		return nil
	}
	root, err := fixturefs.Open(fixtureRoot, fixtureMax)
	if err != nil {
		return err
	}
	defer root.Close()
	assets := postgres.NewAssetStore(pool)
	var errs []error
	for _, ref := range fixtures {
		content, err := root.Inspect(ref)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		a, created, err := assets.Register(ctx, content)
		if errors.Is(err, jobs.ErrInputInvalidated) {
			errs = append(errs, fmt.Errorf("register fixture %q: existing asset is invalidated or deleted and is not revived: %w", ref, err))
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("register fixture %q: %w", ref, err))
			continue
		}
		log.Info("fixture registered", "asset_id", a.ID, "revision", a.Revision, "storage_ref", ref,
			"sha256", fmt.Sprintf("%x", a.Content.SHA256), "size", a.Content.Size, "created", created)
	}
	return errors.Join(errs...)
}
