package main

import (
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"context"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aicredentials"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aimanager"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

func aiManagementServices(cfg config.APIAIManagementConfig, pool *pgxpool.Pool, aiEnabled bool, log *slog.Logger) (airegistry.DraftStore, airegistry.CredentialManager, *aimanager.Tests, *aimanager.Configurations, error) {
	if !cfg.Enabled {
		return nil, nil, nil, nil, nil
	}
	policy, err := aiwire.ManagedPolicy(cfg)
	if err != nil { return nil, nil, nil, nil, err }
	drafts := aimanager.NewDrafts(postgres.NewAIRegistryDraftStore(pool), policy)
	configurations := aimanager.NewConfigurations(postgres.NewAIRegistryReleaseStore(pool), drafts)
	newTests:=func(reader airegistry.CredentialReader)*aimanager.Tests{
		tests:=aimanager.NewTests(postgres.NewAIRegistryTestStore(pool),drafts,reader,aiEnabled,log)
		tests.SetInference(func(ctx context.Context,d aiwire.ManagedDefinition,t airegistry.TestRecord,key secrets.Secret,check providers.ManagedSendCheck)airegistry.TestResult{
			return aiwire.RunManagedInferenceTest(ctx,pool,policy,d,t,key,check,aiwire.PostgresDeps(pool,log))
		})
		return tests
	}
	if cfg.CredentialKeyFile == "" {
		return drafts, nil, newTests(nil), configurations, nil
	}
	cipher, err := aicredentials.Load(cfg.CredentialKeyFile)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("api.ai_management: credential authority key is unavailable or invalid")
	}
	credentials := postgres.NewAICredentialStore(pool, cipher)
	return drafts, aimanager.NewCredentials(credentials, drafts), newTests(credentials), configurations, nil
}
