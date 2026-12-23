package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aimanager"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

const legacyImportFile="/etc/booeluo/import/providers.yaml"
const legacyImportSecrets="/run/secrets/ai"

// A separate operator process. It never starts HTTP listeners, heartbeats,
// workers, provider clients, migrations or background provider tests.
func runLegacyImport(ctx context.Context,cfg *config.Config,mode,review string,out io.Writer)error{
	if !cfg.ProvidersEnabled()||!cfg.Providers.Managed.Enabled{return errors.New("managed AI must be enabled")}
	if (mode=="check"||mode=="preview"||mode=="state"||mode=="status"||mode=="key-init-check")&&review!=""{return errors.New("review ID is import-only")}
	ctx,cancel:=context.WithTimeout(ctx,3*time.Minute);defer cancel()
	pc,err:=postgres.PoolConfig(cfg.Postgres,"booeluo-ai-import")
	if err!=nil{return errors.New("database configuration unavailable")}
	pool,err:=pgxpool.NewWithConfig(ctx,pc);if err!=nil{return errors.New("database connection unavailable")};defer pool.Close()
	if mode=="key-init-check" {
		unused,err:=postgres.AIRegistryCredentialAuthorityUnused(ctx,pool)
		if err!=nil{return errors.New("cannot verify credential authority state; check database connectivity and migrations")}
		if !unused{return errors.New("credential authority has been initialized; restore the original master key")}
		_,err=fmt.Fprintln(out,"uninitialized")
		return err
	}
	enc:=json.NewEncoder(out);enc.SetIndent("","  ")
	if mode=="state"||mode=="status"{
		store:=postgres.NewAIRegistryReleaseStore(pool)
		if mode=="state"{
			rev,err:=store.ActiveRevision(ctx);if err!=nil{return err}
			if rev>0{_,err=fmt.Fprintln(out,"active")}else{_,err=fmt.Fprintln(out,"pending")}
			return err
		}
		active,err:=store.ActiveConfiguration(ctx);if err!=nil{return err}
		usage:=&aiwire.ManagedStatus{Pool:pool}
		accounts,next,err:=usage.BudgetUsage(ctx,"",100);if err!=nil{return err}
		return enc.Encode(struct{
			airegistry.ActiveConfiguration
			Budget []views.AIBudget `json:"budget"`
			BudgetNextAfter string `json:"budget_next_after,omitempty"`
		}{active,accounts,next})
	}
	policy,err:=aiwire.ManagedPolicy(cfg.Providers.Managed.APIAIManagementConfig);if err!=nil{return err}
	reg,err:=providers.LoadRegistry(legacyImportFile,providers.RegistryOptions{SecretsDir:legacyImportSecrets})
	if err!=nil{
		switch {
		case errors.Is(err,fs.ErrPermission):return errors.New("cannot read legacy provider YAML: permission denied; check container UID and SELinux bind labels")
		case errors.Is(err,fs.ErrNotExist):return errors.New("cannot read legacy provider YAML: file not found; check the import bind source")
		default:return errors.New("cannot load/validate legacy provider YAML; run make ai-check BOOELUO_AI_MODE=legacy for static v2 diagnostics (no inference)")
		}
	}
	plan,err:=aimanager.PlanLegacyImport(reg,policy);if err!=nil{return err}
	if mode=="check"{
		state,err:=aimanager.InspectLegacyImport(ctx,pool,plan);if err!=nil{return err}
		if state.AlreadyPublished{return enc.Encode(state)}
		if state.ActiveRevision!=0||(state.CandidateRevision!=0&&!state.AlreadyImported){return errors.New("existing release or candidate differs from import; refusing automatic replacement")}
		if err:=aimanager.CheckLegacyImportCredentials(plan,cfg.Providers.Managed.CredentialKeyFile,legacyImportSecrets);err!=nil{return err}
		return enc.Encode(map[string]any{"ok":true,"review_id":plan.ReviewID,"warnings":plan.Warnings,"provider_requests":0,"runtime_verified":false})
	}
	if mode=="preview"{
		state,err:=aimanager.InspectLegacyImport(ctx,pool,plan);if err!=nil{return err}
		return enc.Encode(struct{Plan *aimanager.LegacyImportPlan `json:"plan"`; State aimanager.LegacyImportState `json:"state"`}{plan,state})
	}
	// Executing apply/draft explicitly authorizes the exact locally parsed
	// plan; a supplied review ID still binds the operation to a preview.
	if review==""{review=plan.ReviewID}
	state,err:=aimanager.ApplyLegacyImport(ctx,pool,policy,plan,review,cfg.Providers.Managed.CredentialKeyFile,legacyImportSecrets)
	if err!=nil{return err}
	if mode=="apply"&&!state.AlreadyPublished{
		state,err=aimanager.PublishLegacyImport(ctx,pool,policy,plan,state,cfg.Providers.Managed.CredentialKeyFile)
		if err!=nil{
			// Candidate may already be committed. Report the stage and keep
			// all state for a safe resume, never auto-retry uncertain sends.
			_ = enc.Encode(state)
			return fmt.Errorf("candidate retained; first publication failed: %w",err)
		}
	}
	return enc.Encode(state)
}
