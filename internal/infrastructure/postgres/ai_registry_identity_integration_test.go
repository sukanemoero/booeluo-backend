package postgres

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationAIRegistryIdentity(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	store := NewAIRegistryIdentityStore(pool)

	if _, err := store.GetExecutionIdentity(ctx, "unmapped-v1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("empty registry lookup: %v", err)
	}
	if _, err := store.GetExecutionIdentity(ctx, "../invalid"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("invalid execution ID: %v", err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	refuse := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err == nil {
			t.Fatal("invalid identity mutation accepted")
		}
	}
	exec("INSERT INTO budget_accounts (id, cap_usd, smoke_cap_usd, max_attempts) VALUES ('registry-test', 0, 0, 1)")
	exec("INSERT INTO ai_registry_connections (id) VALUES ('example')")
	exec("INSERT INTO ai_registry_connection_versions (connection_id, revision, dialect, target, budget_account_id) VALUES ('example', 1, 'openai_compatible', 'custom', 'registry-test')")
	exec("INSERT INTO ai_registry_models (id) VALUES ('model')")
	refuse("INSERT INTO ai_registry_model_versions (model_id, revision, connection_id, connection_revision, model_name, model_revision) VALUES ('model', 1, 'example', 99, 'vision', '1')")
	exec("INSERT INTO ai_registry_model_versions (model_id, revision, connection_id, connection_revision, model_name, model_revision) VALUES ('model', 1, 'example', 1, 'vision', '1')")
	profile := jobs.Profile{ID: "vision-execution-v1", Capability: jobs.CapabilityVision,
		Provider: "custom", Model: "vision", ModelRevision: "1",
		PreprocessingFingerprint: "raw-v1", Connection: "example", ContractVersion: "vision-v1"}
	if _, err := NewProfileStore(pool).Register(ctx, profile); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO ai_registry_profiles (id) VALUES ('vision')")
	refuse("INSERT INTO ai_registry_profile_versions (profile_id, revision, model_id, model_revision, execution_profile_id, binding) VALUES ('vision', 1, 'model', 1, 'unknown-v1', 'vision')")
	exec("INSERT INTO ai_registry_profile_versions (profile_id, revision, model_id, model_revision, execution_profile_id, binding) VALUES ('vision', 1, 'model', 1, 'vision-execution-v1', 'vision')")
	exec("INSERT INTO ai_registry_strategies (id) VALUES ('fixed')")
	refuse("INSERT INTO ai_registry_strategy_versions (strategy_id, revision, binding, primary_profile_id, primary_profile_revision) VALUES ('fixed', 1, 'compare', 'vision', 1)")
	exec("INSERT INTO ai_registry_strategy_versions (strategy_id, revision, binding, primary_profile_id, primary_profile_revision) VALUES ('fixed', 1, 'vision', 'vision', 1)")

	want := AIExecutionIdentity{Profile: airegistry.Ref{ID: "vision", Revision: 1},
		Model: airegistry.Ref{ID: "model", Revision: 1}, Connection: airegistry.Ref{ID: "example", Revision: 1},
		ExecutionID: "vision-execution-v1", Binding: "vision"}
	if got, err := store.GetExecutionIdentity(ctx, profile.ID); err != nil || got != want {
		t.Fatalf("identity = %+v, %v; want %+v", got, err, want)
	}
	refuse("UPDATE ai_registry_connection_versions SET target = 'openai' WHERE connection_id = 'example'")
	refuse("UPDATE ai_registry_model_versions SET model_name = 'other' WHERE model_id = 'model'")
	refuse("UPDATE ai_registry_profile_versions SET binding = 'compare' WHERE profile_id = 'vision'")
	refuse("DELETE FROM ai_registry_strategy_versions WHERE strategy_id = 'fixed'")
	refuse("DELETE FROM ai_registry_profile_versions WHERE profile_id = 'vision'")
	refuse("INSERT INTO ai_registry_profile_versions (profile_id, revision, model_id, model_revision, execution_profile_id, binding) VALUES ('vision', 2, 'model', 1, 'vision-execution-v1', 'vision')")
	// New connection/model revisions must never reinterpret the original
	// physical profile or cause the exact-version read to select latest.
	exec("INSERT INTO ai_registry_connection_versions (connection_id, revision, dialect, target, budget_account_id) VALUES ('example', 2, 'openai_compatible', 'custom', 'registry-test')")
	exec("INSERT INTO ai_registry_model_versions (model_id, revision, connection_id, connection_revision, model_name, model_revision) VALUES ('model', 2, 'example', 2, 'vision-next', '2')")
	if got, err := store.GetExecutionIdentity(ctx, profile.ID); err != nil || got != want {
		t.Fatalf("historical identity changed: %+v, %v", got, err)
	}
}
