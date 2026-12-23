package aiwire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// PostgresDeps wires the native budget ledger and the provider request
// recorder of pool.
func PostgresDeps(pool *pgxpool.Pool, log *slog.Logger) Deps {
	return Deps{
		Recorder: postgres.NewProviderRequestStore(pool),
		Ledger: func(account string) (budget.Ledger, error) {
			return postgres.NewBudgetLedger(pool, account)
		},
		AccountMatches: func(ctx context.Context, account string, spec budget.AccountSpec) (bool, error) {
			return postgres.BudgetAccountMatches(ctx, pool, account, spec)
		},
		Log: log,
	}
}

// Provision registers what the provider file declares, idempotently: the
// bound profiles, the embedding profile's vector space and membership, and
// the budget accounts with their limits (migrate runs it with the
// migration role whenever AI is enabled with a version-2 file). It reads
// no key and sends nothing.
//
// Immutability is enforced by the stores: a profile or vector space that
// already exists under the same id with another definition is a conflict
// (pick a new id); existing jobs and vectors keep the identities they were
// created with. Budget usage is never reset; changed limits apply to the
// next reservation.
func Provision(ctx context.Context, pool *pgxpool.Pool, reg *providers.Registry, log *slog.Logger) error {
	if reg.Legacy() {
		return errors.New("aiwire: a legacy provider file is provisioned with migrate -seed-profiles")
	}
	cat, err := Catalog(reg)
	if err != nil {
		return err
	}
	profiles := postgres.NewProfileStore(pool)
	for _, p := range cat.Profiles() {
		created, err := profiles.Register(ctx, p)
		if errors.Is(err, jobs.ErrConflict) {
			return fmt.Errorf("provider profile %q is already registered with another definition; profiles are immutable, "+
				"so a changed model, parameter, routing or connection needs a new profile id in the provider file: %w", p.ID, err)
		}
		if err != nil {
			return fmt.Errorf("register provider profile %q: %w", p.ID, err)
		}
		log.Info("provider profile registered", "profile_id", p.ID, "capability", p.Capability, "model", p.Model,
			"connection", p.Connection, "fingerprint", fmt.Sprintf("%x", p.Fingerprint()), "created", created)
	}
	if e := cat.Embedding; e != nil {
		// A same-dimension space is not sufficient proof of compatibility.
		if reg.AnalysisPreprocessing == content.AnalysisConditionalV2 {
			var other bool
			if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM vector_space_members WHERE space_id = $1 AND profile_id <> $2)`, e.Space.ID, e.Profile.ID).Scan(&other); err != nil {
				return fmt.Errorf("check conditional embedding space: %w", err)
			}
			if other {
				return fmt.Errorf("conditional preprocessing requires a new embedding space id, not %q: %w", e.Space.ID, jobs.ErrConflict)
			}
		}
		vs := postgres.NewVectorStore(pool)
		created, err := vs.CreateSpace(ctx, e.Space)
		if errors.Is(err, jobs.ErrConflict) {
			return fmt.Errorf("vector space %q already exists with another dimension or metric; vectors of another model or "+
				"dimension need their own space id (profiles.embedding.space): %w", e.Space.ID, err)
		}
		if err != nil {
			return fmt.Errorf("register vector space %q: %w", e.Space.ID, err)
		}
		mcreated, err := vs.AddMember(ctx, e.Member)
		if err != nil {
			return fmt.Errorf("register vector space member %q in %q: %w", e.Member.ProfileID, e.Space.ID, err)
		}
		log.Info("vector space registered", "space_id", e.Space.ID, "dimension", e.Space.Dimension, "created", created,
			"member_created", mcreated)
	}
	for _, rep := range cat.Representations {
		vs := postgres.NewVectorStore(pool)
		if _, err := vs.CreateSpace(ctx, rep.Space); err != nil {
			return fmt.Errorf("register representation space %q: %w", rep.Space.ID, err)
		}
		if _, err := vs.AddMember(ctx, rep.Member); err != nil {
			return fmt.Errorf("register representation member %q: %w", rep.Profile.ID, err)
		}
		log.Info("representation space registered", "representation", rep.Name, "space_id", rep.Space.ID, "profile_id", rep.Profile.ID)
	}
	for _, id := range sortedAccounts(reg) {
		created, err := postgres.EnsureBudgetAccount(ctx, pool, id, reg.Budget.Accounts[id])
		if err != nil {
			return fmt.Errorf("provision budget account %q: %w", id, err)
		}
		log.Info("budget account provisioned", "account", id, "cap_usd", reg.Budget.Accounts[id].CapUSD, "created", created)
	}
	return nil
}

func sortedAccounts(reg *providers.Registry) []string {
	seen := map[string]bool{}
	for _, name := range reg.UsedConnections() {
		if c, ok := reg.Connection(name); ok && c.BudgetAccount != "" {
			seen[c.BudgetAccount] = true
		}
	}
	// Accounts no connection uses yet are provisioned too: the operator
	// declared them.
	for id := range reg.Budget.Accounts {
		seen[id] = true
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		if _, ok := reg.Budget.Accounts[id]; ok {
			out = append(out, id)
		}
	}
	sortStrings(out)
	return out
}

// Status is the AI status source of the API (api.AIStatusSource): the
// configured capabilities from the provider file, their readiness from the
// profile registry, and the budget summary from the ledger. It holds no
// key and reports no endpoint.
type Status struct {
	// Catalog is the plan-only binding of every configured capability.
	Catalog *Runtime
	Pool    *pgxpool.Pool
	// Problem, when set, is a configuration problem that blocks every
	// capability (the provider file could not be used).
	Problem string
}

// AIStatus implements api.AIStatusSource.
func (s *Status) AIStatus(ctx context.Context) (views.AIStatus, error) {
	st := views.AIStatus{Enabled: true, Budget: []views.AIBudget{}}
	blockAll := func(code, reason string) views.AIStatus {
		for _, c := range views.AICapabilityNames {
			st.Capabilities = append(st.Capabilities, views.AICapability{Capability: c, BlockedCode: code, BlockedReason: reason})
		}
		return st
	}
	if s.Catalog == nil {
		return blockAll(views.AIBlockedProviderConfig, s.Problem), nil
	}
	reg := s.Catalog.Registry
	budgets := map[string]views.AIBudget{}
	if !reg.Legacy() {
		for _, id := range sortedAccounts(reg) {
			b := s.budget(ctx, id, reg.Budget.Accounts[id])
			budgets[id] = b
			st.Budget = append(st.Budget, b)
		}
	}
	live, err := liveRoles(ctx, s.Pool)
	if err != nil {
		return views.AIStatus{}, err
	}
	profiles := postgres.NewProfileStore(s.Pool)
	bound := map[string]*jobs.Profile{}
	rt := s.Catalog
	if rt.Vision != nil {
		bound[providers.ProfileVision] = &rt.Vision.Profile
	}
	if rt.Embedding != nil {
		bound[providers.ProfileEmbedding] = &rt.Embedding.Profile
	}
	if rt.Rerank != nil {
		bound[providers.ProfileRerank] = &rt.Rerank.Profile
	}
	if rt.Regions != nil {
		bound[providers.ProfileRegions] = &rt.Regions.Profile
	}
	if rt.Compare != nil {
		bound[providers.ProfileCompare] = &rt.Compare.Profile
	}
	names := append([]string(nil), views.AICapabilityNames...)
	if rt.ContentRating != nil {
		bound[providers.ProfileContentRating] = &rt.ContentRating.Profile
		names = append(names, providers.ProfileContentRating)
	}
	for _, name := range names {
		c := views.AICapability{Capability: name}
		p := bound[name]
		if p == nil {
			c.BlockedCode, c.BlockedReason = views.AIBlockedNotConfigured, "no profile is configured for this capability in the provider file"
			st.Capabilities = append(st.Capabilities, c)
			continue
		}
		c.Configured, c.ProfileID, c.Model, c.Connection = true, p.ID, p.Model, p.Connection
		conn, _ := reg.Connection(p.Connection)
		got, err := profiles.Get(ctx, p.ID)
		switch {
		case errors.Is(err, jobs.ErrNotFound):
			c.BlockedCode, c.BlockedReason = views.AIBlockedProviderConfig, "the profile is not registered yet (run migrate)"
		case err != nil:
			return views.AIStatus{}, err
		case got.Fingerprint() != p.Fingerprint():
			c.BlockedCode, c.BlockedReason = views.AIBlockedProviderConfig,
				"the registered profile differs from the provider file (profiles are immutable: use a new profile id)"
		default:
			if b, ok := budgets[conn.BudgetAccount]; ok && !b.Available {
				c.BlockedCode, c.BlockedReason = views.AIBlockedBudgetExhausted, b.BlockedReason
				if b.CapUSD == "" {
					c.BlockedCode = views.AIBlockedBudgetUnavailable
				}
			} else if role := capabilityRole[name]; role != "" && !live[role] {
				c.BlockedCode, c.BlockedReason = views.AIBlockedWorkerUnavailable,
					"no "+role+" instance is running and ready (start it; with Compose: make compose-up or make ai-up)"
			} else {
				c.Ready = true
			}
		}
		st.Capabilities = append(st.Capabilities, c)
	}
	if e := rt.Embedding; e != nil {
		st.Search.TextQuery, st.Search.SpaceID, st.Search.QueryProfileID = true, e.Space.ID, e.Profile.ID
	}
	if r := rt.Rerank; r != nil {
		st.Search.RerankProfileID = r.Profile.ID
	}
	return st, nil
}

// budget summarizes one account. A ledger that cannot be read is reported
// as unavailable, never as an error of the whole status.
func (s *Status) budget(ctx context.Context, id string, spec budget.AccountSpec) views.AIBudget {
	b := views.AIBudget{Account: id}
	led, err := postgres.NewBudgetLedger(s.Pool, id)
	if err != nil {
		b.BlockedReason = "the budget account id is invalid"
		return b
	}
	ls, err := led.Status(ctx)
	if err != nil {
		b.BlockedReason = "the budget account is not provisioned or the ledger cannot be read (run migrate)"
		return b
	}
	b.CapUSD, b.SettledUSD, b.ReservedUSD, b.UnresolvedUSD, b.RemainingUSD = ls.CapUSD, ls.SettledUSD, ls.InFlightReservedUSD,
		ls.UnresolvedUSD, ls.RemainingTotalUSD
	b.Attempts, b.MaxAttempts = ls.Attempts, ls.MaxAttempts
	b.OpenReservations, b.UnknownReservations = len(ls.OpenPaidReservations), len(ls.UnknownReservations)
	same, err := postgres.BudgetAccountMatches(ctx, s.Pool, id, spec)
	switch {
	case err != nil || !same:
		b.BlockedReason = "the limits in the database differ from the provider file (run migrate)"
	case ls.RemainingAttempts <= 0:
		b.BlockedReason = "the attempt limit of the budget account is reached"
	case isZeroMoney(ls.RemainingTotalUSD):
		b.BlockedReason = "the spending cap of the budget account is reached"
	default:
		b.Available = true
	}
	return b
}

// capabilityRole names the worker role that executes a capability's job
// steps. Reranking runs inside the api role and needs no worker.
var capabilityRole = map[string]string{
	providers.ProfileVision:        "worker-vision",
	providers.ProfileContentRating: "worker-vision",
	providers.ProfileRegions:       "worker-vision",
	providers.ProfileCompare:       "worker-vision",
	providers.ProfileEmbedding:     "worker-embedding",
}

// liveRoles returns the roles with at least one ready, non-stale heartbeat.
func liveRoles(ctx context.Context, pool *pgxpool.Pool) (map[string]bool, error) {
	rows, err := pool.Query(ctx, `SELECT DISTINCT role FROM service_heartbeats
		WHERE status = 'ready' AND last_seen_at > clock_timestamp() - stale_after_ms * interval '1 millisecond'`)
	if err != nil {
		return nil, err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	live := map[string]bool{}
	for _, n := range names {
		live[n] = true
	}
	return live, nil
}

func isZeroMoney(s string) bool {
	for _, c := range s {
		if c != '0' && c != '.' {
			return false
		}
	}
	return true
}

// PlanAvailability returns the api.Options.PlanAvailable function of a
// role: with AI disabled every plan that binds a provider profile is
// unavailable; with AI enabled a plan is available when a profile is
// configured for every capability it binds.
func PlanAvailability(pc config.ProvidersConfig, cat *Runtime, problem string) func(version string) (bool, string) {
	return func(version string) (bool, string) {
		need := jobs.SemanticBindings{}.Requires(version)
		if len(need) == 0 {
			return true, ""
		}
		if !pc.IsEnabled() {
			return false, "AI is disabled on this server"
		}
		if cat == nil {
			return false, "the AI provider configuration could not be loaded: " + problem
		}
		if missing := cat.Bindings().Missing(version); len(missing) > 0 {
			return false, fmt.Sprintf("no provider profile is configured for %v", missing)
		}
		if version == jobs.P2ContentRatingRefreshPlanVersion && (cat.Vision == nil || cat.Vision.Config.AnalysisVersion != providers.VisionAnalysisV3 || !cat.Vision.Config.ContentRating) {
			return false, "content rating refresh requires vision analysis_version v3 and content_rating: true"
		}
		if version == jobs.P2IndependentRatingPlanVersion && (cat.Vision == nil || cat.Vision.Config.ContentRating) {
			return false, "independent rating upload requires ordinary vision with content_rating omitted or false"
		}
		if (version == jobs.P2FineGrainedPlanVersion || version == jobs.P2IndependentRatingPlanVersion) && (cat.Vision == nil || cat.Vision.Config.AnalysisVersion != providers.VisionAnalysisV3) {
			return false, "fine-grained upload requires vision analysis_version v3"
		}
		return true, ""
	}
}
