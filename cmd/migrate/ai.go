package main

// AI provisioning and the operator's budget commands.
//
// With AI enabled and a version-2 provider file, every migrate run
// provisions what the file declares (aiwire.Provision): provider profiles,
// the embedding vector space and the budget accounts with their limits.
// The long-running roles only verify that state at startup, so a changed
// provider file takes effect through migrate (Compose runs it before every
// role), never through a role silently rewriting shared state.
//
//	migrate -ai-check                       validate the provider file; no database, no key
//	migrate -budget-status                  spending summary of every budget account
//	migrate -budget-unresolved              reservations that hold money without a known outcome
//	migrate -budget-resolve res-... -actual-usd 0.01 -note "provider dashboard"
//
// None of them reads a provider key or contacts a provider.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

// errAIDisabled is reported by the AI commands when AI is not enabled.
var errAIDisabled = errors.New("AI is disabled: set providers.enabled / providers.config_file (with Compose: BOOELUO_AI_ENABLED=true in deploy/.env)")

// aiSummary is the non-secret description of the provider file printed by
// -ai-check: no endpoint, key source, path or header.
type aiSummary struct {
	OK                   bool               `json:"ok"`
	Format               string             `json:"format"`
	Connections          []aiConnection     `json:"connections"`
	Profiles             []aiProfile        `json:"profiles"`
	VectorSpace          *aiSpace           `json:"vector_space,omitempty"`
	RepresentationSpaces map[string]aiSpace `json:"representation_spaces,omitempty"`
	Budget               []aiBudgetAccount  `json:"budget_accounts"`
	Plans                map[string]aiPlans `json:"plans"`
}

type aiConnection struct {
	Name          string `json:"name"`
	Dialect       string `json:"dialect"`
	Target        string `json:"target"`
	Auth          string `json:"auth"`
	Billing       string `json:"billing"`
	BudgetAccount string `json:"budget_account"`
}

type aiProfile struct {
	Capability  string `json:"capability"`
	ID          string `json:"id"`
	Connection  string `json:"connection"`
	Model       string `json:"model"`
	Dimension   int    `json:"dimension,omitempty"`
	MaxTokens   int    `json:"max_tokens,omitempty"`
	Fingerprint string `json:"fingerprint"`
}

type aiSpace struct {
	ID        string `json:"id"`
	Dimension int    `json:"dimension"`
	Metric    string `json:"metric"`
}

type aiBudgetAccount struct {
	Account            string `json:"account"`
	CapUSD             string `json:"cap_usd"`
	MaxAttempts        int    `json:"max_attempts"`
	MaxLogicalAttempts int    `json:"max_logical_attempts"`
	MaxConcurrentPaid  int    `json:"max_concurrent_paid"`
}

type aiPlans struct {
	Available bool   `json:"available"`
	Reason    string `json:"reason,omitempty"`
}

// aiCatalog loads and binds the provider file (plan-only).
func aiCatalog(cfg *config.Config) (*aiwire.Runtime, error) {
	if !cfg.ProvidersEnabled() {
		return nil, errAIDisabled
	}
	reg, err := aiwire.LoadRegistry(cfg.Providers)
	if err != nil {
		return nil, err
	}
	return aiwire.Catalog(reg)
}

// checkedAICatalog also validates worker routing. Keep the plain catalog
// for budget status/recovery when an operator is repairing bad routes.
func checkedAICatalog(cfg *config.Config) (*aiwire.Runtime, error) {
	cat, err := aiCatalog(cfg)
	if err != nil {
		return nil, err
	}
	if err := aiwire.ValidateRepresentationRoutes(cfg, cat); err != nil {
		return nil, err
	}
	if err := aiwire.ValidateContentRatingRoute(cfg, cat); err != nil {
		return nil, err
	}
	return cat, nil
}

// aiCheck implements -ai-check.
func aiCheck(cfg *config.Config, out io.Writer) error {
	if cfg.Providers.Managed.Enabled {
		if !cfg.ProvidersEnabled() { return errAIDisabled }
		if _,err:=aiwire.ManagedPolicy(cfg.Providers.Managed.APIAIManagementConfig);err!=nil{return err}
		if _,err:=aiwire.ManagedAccounts(cfg.Providers.Managed);err!=nil{return err}
		if err:=aiwire.CheckManagedRoutes(cfg);err!=nil{return err}
		if cfg.Providers.ConfigFile=="" {
			return json.NewEncoder(out).Encode(map[string]any{"ok":true,"format":"managed registry","database_checked":false,"runtime_verified":false,"provider_requests":0})
		}
	}
	cat, err := checkedAICatalog(cfg)
	if err != nil {
		return err
	}
	reg := cat.Registry
	s := aiSummary{OK: true, Format: "version 2", Connections: []aiConnection{}, Profiles: []aiProfile{}, Budget: []aiBudgetAccount{},
		Plans: map[string]aiPlans{}}
	if reg.Legacy() {
		s.Format = "legacy (unversioned; uses the legacy campaign ledger)"
	}
	names := make([]string, 0, len(reg.Connections))
	for n := range reg.Connections {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		c := reg.Connections[n]
		s.Connections = append(s.Connections, aiConnection{Name: n, Dialect: string(c.Dialect), Target: c.Target,
			Auth: string(c.Auth), Billing: string(c.Billing), BudgetAccount: c.BudgetAccount})
	}
	for _, p := range cat.Profiles() {
		capName := ""
		for _, c := range providers.ProfileCapabilities {
			if id, _, ok := reg.Binding(c); ok && id == p.ID {
				capName = c
			}
		}
		// Representation profiles are derived rather than listed in the
		// static capability bindings, but still serve embedding requests.
		for _, rep := range cat.Representations {
			if rep.Profile.ID == p.ID {
				capName = providers.ProfileEmbedding
				break
			}
		}
		effective := aiProfile{Capability: capName, ID: p.ID, Connection: p.Connection, Model: p.Model,
			Dimension: p.Dimension, Fingerprint: fmt.Sprintf("%x", p.Fingerprint())}
		if cat.Vision != nil && p.ID == cat.Vision.Profile.ID {
			effective.MaxTokens = cat.Vision.Config.MaxTokens
		}
		s.Profiles = append(s.Profiles, effective)
	}
	if e := cat.Embedding; e != nil {
		s.VectorSpace = &aiSpace{ID: e.Space.ID, Dimension: e.Space.Dimension, Metric: string(e.Space.Metric)}
	}
	if len(cat.Representations) > 0 {
		s.RepresentationSpaces = make(map[string]aiSpace, len(cat.Representations))
		for _, rep := range cat.Representations {
			s.RepresentationSpaces[rep.Name] = aiSpace{ID: rep.Space.ID, Dimension: rep.Space.Dimension, Metric: string(rep.Space.Metric)}
		}
	}
	ids := make([]string, 0, len(reg.Budget.Accounts))
	for id := range reg.Budget.Accounts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		a := reg.Budget.Accounts[id].WithDefaults()
		s.Budget = append(s.Budget, aiBudgetAccount{Account: id, CapUSD: a.CapUSD, MaxAttempts: a.MaxAttempts,
			MaxLogicalAttempts: a.MaxLogicalAttempts, MaxConcurrentPaid: a.MaxConcurrentPaid})
	}
	avail := aiwire.PlanAvailability(cfg.Providers, cat, "")
	for _, v := range []string{"p2-semantic-v2", "p2-semantic-v3", "p2-semantic-v3-refresh", "p2-semantic-v4", "p2-semantic-v4-refresh", "p2-semantic-v5", "p2-semantic-v5-refresh"} {
		ok, reason := avail(v)
		s.Plans[v] = aiPlans{Available: ok, Reason: reason}
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}

// provisionAI registers the provider file's profiles, vector space and
// budget accounts. A legacy provider file is not provisioned here (its
// profiles are the built-in ones of -seed-profiles and its budget is the
// legacy campaign ledger).
func provisionAI(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, log *slog.Logger) error {
	if cfg.Federation.IsIntegrated() {
		// Only administrator-declared native budget accounts are provisioned.
		// No legacy Provider YAML profile is opened by integrated migration.
		if _,err:=aiwire.CoreEndpointPolicy(cfg.Providers.Managed.APIAIManagementConfig);err!=nil{return err}
		accounts,err:=aiwire.ManagedAccounts(cfg.Providers.Managed)
		if err!=nil{return err}
		for id,spec:=range accounts{
			if _,err:=postgres.EnsureBudgetAccount(ctx,pool,id,spec);err!=nil{return err}
		}
		return nil
	}
	if !cfg.ProvidersEnabled() {
		return nil
	}
	if cfg.Providers.Managed.Enabled {
		if _,err:=aiwire.ManagedPolicy(cfg.Providers.Managed.APIAIManagementConfig);err!=nil{return err}
		if err:=aiwire.CheckManagedRoutes(cfg);err!=nil{return err}
		accounts,err:=aiwire.ManagedAccounts(cfg.Providers.Managed)
		if err!=nil{return err}
		for id,spec:=range accounts{
			if _,err:=postgres.EnsureBudgetAccount(ctx,pool,id,spec);err!=nil{return err}
		}
		if cfg.Providers.ConfigFile==""{return nil}
	}
	reg, err := aiwire.LoadRegistry(cfg.Providers)
	if err != nil {
		return fmt.Errorf("AI provider configuration: %w", err)
	}
	if reg.Legacy() {
		log.Info("legacy provider file: profiles are registered by -seed-profiles; budget stays with the legacy campaign ledger")
		return nil
	}
	if err := aiwire.Provision(ctx, pool, reg, log); err != nil {
		return fmt.Errorf("AI provisioning: %w", err)
	}
	return nil
}

// budgetCommand implements -budget-status, -budget-unresolved and
// -budget-resolve against the accounts of the provider file.
func budgetCommand(ctx context.Context, cfg *config.Config, out io.Writer, unresolved bool, resolveID, actualUSD, note string) error {
	var configured map[string]bool=map[string]bool{}
	if !cfg.ProvidersEnabled()&&!cfg.Federation.IsIntegrated(){return errAIDisabled}
	if !cfg.Federation.IsIntegrated()&&(!cfg.Providers.Managed.Enabled||cfg.Providers.ConfigFile!=""){
		cat,err:=aiCatalog(cfg)
		if err!=nil{return err}
		if cat.Registry.Legacy(){return errors.New("legacy provider file uses the external ledger")}
		for id:=range cat.Registry.Budget.Accounts{configured[id]=true}
	}
	for id:=range cfg.Providers.Managed.BudgetAccounts{configured[id]=true}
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
	if cfg.Providers.Managed.Enabled||cfg.Federation.IsIntegrated(){
		rows,err:=pool.Query(ctx,"SELECT id FROM budget_accounts ORDER BY id")
		if err!=nil{return err}
		for rows.Next(){var id string;if err:=rows.Scan(&id);err!=nil{rows.Close();return err};configured[id]=true}
		err=rows.Err();rows.Close();if err!=nil{return err}
	}
	ids:=make([]string,0,len(configured))
	for id:=range configured{ids=append(ids,id)}
	sort.Strings(ids)
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if resolveID != "" {
		// The reservation id names its account implicitly: try each
		// configured account; exactly one holds it.
		for _, id := range ids {
			led, err := postgres.NewBudgetLedger(pool, id)
			if err != nil {
				return err
			}
			err = led.Resolve(ctx, resolveID, actualUSD, note)
			if errors.Is(err, jobs.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			st, err := led.Status(ctx)
			if err != nil {
				return err
			}
			return enc.Encode(map[string]any{"resolved": resolveID, "account": st})
		}
		return fmt.Errorf("reservation %s was not found in any configured budget account", resolveID)
	}
	if unresolved {
		all := []postgres.UnresolvedReservation{}
		for _, id := range ids {
			led, err := postgres.NewBudgetLedger(pool, id)
			if err != nil {
				return err
			}
			u, err := led.Unresolved(ctx)
			if err != nil {
				return err
			}
			all = append(all, u...)
		}
		return enc.Encode(map[string]any{"unresolved": all})
	}
	accounts := []any{}
	for _, id := range ids {
		led, err := postgres.NewBudgetLedger(pool, id)
		if err != nil {
			return err
		}
		st, err := led.Status(ctx)
		if err != nil {
			accounts = append(accounts, map[string]any{"account": id, "ok": false, "error": "not provisioned or unreadable (run migrate)"})
			continue
		}
		accounts = append(accounts, st)
	}
	return enc.Encode(map[string]any{"accounts": accounts})
}
