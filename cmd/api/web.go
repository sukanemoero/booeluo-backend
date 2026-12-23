package main

// S7a backend-for-frontend wiring: read models, the Booru BFF, authorized
// media, admin system views and the optional static UI.

import (
	"fmt"
	"log/slog"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsmon"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
)

var (
	_ booru.Browser          = (*moebooru.Client)(nil)
	_ booru.Editor           = (*moebooru.Client)(nil)
	_ api.BooruLinks         = (*postgres.ViewStore)(nil)
	_ api.AssetMediaStore    = (*postgres.ViewStore)(nil)
	_ api.AssetDetailStore   = (*postgres.ViewStore)(nil)
	_ api.ReceiptStore       = (*postgres.ViewStore)(nil)
	_ api.SystemViewStore    = (*postgres.ViewStore)(nil)
	_ api.SearchCatalogStore = (*postgres.ViewStore)(nil)
	_ api.ArtifactReader     = (*artifactfs.Store)(nil)
)

// webWiring fills the S7a stores and options. The returned function
// releases opened roots.
func webWiring(cfg *config.Config, pool *pgxpool.Pool, bc *moebooru.Client, st *api.Stores, opts *api.Options,
	log *slog.Logger) (func(), error) {
	var closers []func()
	done := func() {
		for _, c := range closers {
			c()
		}
	}
	a := cfg.API
	opts.Docs = api.DocsOptions{Enabled: a.Docs.Enabled, TryItOut: a.Docs.TryItOut}
	vs := postgres.NewViewStore(pool)
	st.AssetDetails, st.Receipts, st.System, st.Media, st.Catalog = vs, vs, vs, vs, vs
	opts.ProvidersEnabled = cfg.ProvidersEnabled()
	aiOptions(cfg, pool, opts, log)
	if a.Booru.Enabled {
		if bc == nil {
			return done, fmt.Errorf("api.booru.enabled requires the booru section")
		}
		st.Booru, st.BooruLinks = bc, vs
		if a.Booru.EditMode() != config.BooruEditsOff {
			st.BooruEditor = bc
		}
		log.Info("booru BFF enabled", "instance", string(bc.Instance()), "edits", a.Booru.EditMode())
	}
	if root := a.Media.ArtifactRoot; root != "" {
		as, err := artifactfs.Open(root)
		if err != nil {
			return done, fmt.Errorf("open api.media.artifact_root: %w", err)
		}
		closers = append(closers, func() { _ = as.Close() })
		st.Artifacts = as
		opts.ArtifactCapacity = func() (uint64, uint64, error) {
			var fs syscall.Statfs_t
			if err := syscall.Statfs(root, &fs); err != nil {
				return 0, 0, err
			}
			return fs.Blocks * uint64(fs.Bsize), fs.Bavail * uint64(fs.Bsize), nil
		}
	}
	if len(a.System.NATSMonitors) > 0 {
		opts.BrokerMonitors = map[string]api.BrokerMonitor{}
		for _, m := range a.System.NATSMonitors {
			mon, err := natsmon.New(m.URL)
			if err != nil {
				return done, err
			}
			opts.BrokerMonitors[m.Backend] = mon
		}
	}
	if dir := a.UI.Dir; dir != "" {
		root, err := api.OpenUI(dir)
		if err != nil {
			return done, err
		}
		closers = append(closers, func() { _ = root.Close() })
		opts.UI = root
		log.Info("serving static UI", "index", "index.html")
	}
	return done, nil
}

// aiOptions wires the AI status, the profile bindings of newly admitted
// jobs and the plan availability from the provider file. A provider file
// that cannot be loaded makes every AI plan unavailable here, with the
// reason. It does not keep the API running: the search ports (knowledge.go)
// open the embedding and rerank connections and stop startup when the
// configuration, a key or the budget account cannot be used.
func aiOptions(cfg *config.Config, pool *pgxpool.Pool, opts *api.Options, log *slog.Logger) {
	if cfg.Providers.Managed.Enabled { return }
	if !cfg.ProvidersEnabled() {
		opts.PlanAvailable = aiwire.PlanAvailability(cfg.Providers, nil, "")
		return
	}
	var cat *aiwire.Runtime
	problem := ""
	reg, err := aiwire.LoadRegistry(cfg.Providers)
	if err == nil {
		cat, err = aiwire.Catalog(reg)
	}
	if err != nil {
		problem = jobs.SafeMessage(err.Error())
		log.Error("AI provider configuration is invalid; AI plans are unavailable", "error", err)
	} else {
		opts.SemanticBindings = cat.Bindings()
	}
	opts.PlanAvailable = aiwire.PlanAvailability(cfg.Providers, cat, problem)
	opts.AI = &aiwire.Status{Catalog: cat, Pool: pool, Problem: problem}
}
