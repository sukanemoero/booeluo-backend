package main

// p2-semantic-v3 steps hosted by worker-vision (S4): region_detect (VLM
// region detector, one structured call per revision), compare_select
// (image-origin retrieval over the stored vectors and bounded pair
// planning, no provider call) and compare_pair (one comparison call per
// pair). The provider-backed steps check the external transfer approval
// of every asset immediately before anything is reserved or sent, and run
// through the same campaign budget gate as vision.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	coreregions "github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/regions"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// s4Runtime is one hosted step runtime.
type s4Runtime struct {
	name   string // lifecycle task name
	health string // health check name (^[a-z][a-z0-9_]{0,63}$)
	rt     *worker.Runtime
}

// s4Hosted names the hosted runtimes: lifecycle task name, health check
// name (corehealth: ^[a-z][a-z0-9_]{0,63}$) and durable consumer.
var s4Hosted = []struct {
	name, health, durable string
	h                     worker.Handler
}{
	{name: "region-detect-runtime", health: "region_detect_slots", durable: natsjs.RegionDetectConsumer},
	{name: "compare-select-runtime", health: "compare_select_slots", durable: natsjs.CompareSelectConsumer},
	{name: "compare-pair-runtime", health: "compare_pair_slots", durable: natsjs.ComparePairConsumer},
}

// s4Deps are the shared ports of the S4 steps.
type s4Deps struct {
	pool        *pgxpool.Pool
	conn        *natsjs.Conn
	prov        *aiwire.Runtime
	profiles    *postgres.ProfileStore
	derivatives providerstep.DerivativeSource
	opts        worker.Options
	log         *slog.Logger
}

// startS4 builds the region_detect, compare_select and compare_pair
// runtimes. A provider configuration without the regions or compare
// sections serves none of them (logged): v3 jobs then keep those optional
// steps pending until they are retried or canceled, while v2 is unaffected.
func startS4(ctx context.Context, vc config.VisionConfig, d s4Deps) ([]s4Runtime, error) {
	det, cmp := d.prov.Regions, d.prov.Compare
	emb := d.prov.Registry.Profiles.Embedding
	if det == nil || cmp == nil || emb == nil {
		d.log.Warn("p2-semantic-v3 region/comparison steps are not served: the provider file needs the regions, compare and embedding profiles")
		return nil, nil
	}
	mode := coreregions.SelectionMode(vc.RegionMode)
	if !mode.Valid() {
		return nil, fmt.Errorf("vision.region_mode %q is unknown", vc.RegionMode)
	}
	dp, cp := det.Profile, cmp.Profile
	for _, p := range []jobs.Profile{dp, cp} {
		if err := verifyProfile(ctx, d.profiles, p); err != nil {
			return nil, err
		}
	}
	revs := postgres.NewAttributesStore(d.pool)
	rs := postgres.NewRegionStore(d.pool)
	cs := postgres.NewComparisonStore(d.pool)
	ts := postgres.NewTransferStore(d.pool)
	rc, cc := det.Config, cmp.Config

	policy := coreregions.DefaultPolicy()
	policy.MaxRegions = min(policy.MaxRegions, jobs.P2V3MaxRegions)
	dh, err := regions.NewDetectHandler(regions.DetectOptions{Mode: mode, Policy: policy, Detector: det.Adapter, Profile: &dp,
		Profiles: d.profiles, Revisions: revs, Derivatives: d.derivatives, Classifications: rs, Transfer: ts,
		Guard: det.Conn.Guard(), Commit: rs, Routing: rc.Routing, Upstream: rc.Routing.Upstream(), Price: rc.Prices.Snapshot,
		Bounds: budget.FormatBounds("max_regions", rc.MaxRegions), Log: d.log})
	if err != nil {
		return nil, err
	}
	// Image-origin retrieval over stored vectors only: no provider port,
	// so compare_select never calls a provider.
	search, err := knowledgesvc.NewPostgres(d.pool, knowledgesvc.Ports{}, semantic.DefaultPolicy(), graph.Options{})
	if err != nil {
		return nil, err
	}
	sh, err := comparison.NewSelectHandler(comparison.SelectOptions{Mode: mode, MaxPairs: jobs.P2V3MaxComparePairs, Revisions: revs,
		Candidates:      comparison.SearchSource{Search: search, SpaceID: emb.Space, TopK: vc.CompareCandidates},
		Classifications: rs, Store: cs, Log: d.log})
	if err != nil {
		return nil, err
	}
	ph, err := comparison.NewPairHandler(comparison.PairOptions{Profile: cp, Profiles: d.profiles, Revisions: revs,
		Derivatives: d.derivatives, Transfer: ts, Comparer: cmp.Adapter, Guard: cmp.Conn.Guard(), Store: cs,
		Routing: cc.Routing, Upstream: cc.Routing.Upstream(), Price: cc.Prices.Snapshot,
		Bounds: budget.FormatBounds("max_tokens", cc.MaxTokens), Log: d.log})
	if err != nil {
		return nil, err
	}
	handlers := map[string]worker.Handler{natsjs.RegionDetectConsumer: dh, natsjs.CompareSelectConsumer: sh, natsjs.ComparePairConsumer: ph}
	var out []s4Runtime
	for _, x := range s4Hosted {
		x.h = handlers[x.durable]
		src, err := natsjs.NewPullConsumer(ctx, d.conn.JetStream(), natsjs.JobsStream, x.durable)
		if err != nil {
			return nil, err
		}
		rt, err := worker.New(src, postgres.NewStepStore(d.pool), postgres.NewJobStore(d.pool), x.h, d.opts)
		if err != nil {
			return nil, err
		}
		out = append(out, s4Runtime{name: x.name, health: x.health, rt: rt})
	}
	if len(out) != 3 {
		return nil, errors.New("worker-vision: s4 runtimes incomplete")
	}
	d.log.Info("p2-semantic-v3 region/comparison steps enabled", "detect_profile", dp.ID, "compare_profile", cp.ID,
		"region_mode", mode, "max_regions", policy.MaxRegions, "max_pairs", jobs.P2V3MaxComparePairs)
	return out, nil
}
