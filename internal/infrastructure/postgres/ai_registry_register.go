package postgres

import (
	"context"
	"errors"
	"math"
	"regexp"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// These are internal identity-registration contracts, not public draft DTOs.
// They describe definitions already validated/materialized by a trusted
// configuration service. Registration never reads credentials, creates a
// provider client, activates a release or modifies a physical profile.
type AIConnectionIdentity struct {
	Dialect       string
	Target        string
	BudgetAccount string
}

type AIModelIdentity struct {
	Connection airegistry.Ref
	Name       string
	Revision   string // upstream model revision, or explicitly unpinned
}

type AIProfileIdentity struct {
	Model      airegistry.Ref
	Binding    string
	Space      string
	Execution  jobs.Profile // exact existing, validated physical definition
}

type AIStrategyIdentity struct {
	Binding string
	Primary airegistry.Ref
}

var (
	aiConnectionID = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
	aiIdentityText = regexp.MustCompile("^[!-~]{1,128}$")
)

// expected=0 creates a new logical identity. An edit requires the current
// latest revision. Concurrent edits of the same logical resource serialize
// on its parent row; a stale writer must reread, never silently overwrite.
type registryAppendSQL struct {
	createParent string
	lockParent   string
	latest       string
}

var (
	connectionAppend = registryAppendSQL{
		"INSERT INTO ai_registry_connections (id) VALUES ($1) ON CONFLICT DO NOTHING",
		"SELECT id FROM ai_registry_connections WHERE id=$1 FOR UPDATE",
		"SELECT coalesce(max(revision),0) FROM ai_registry_connection_versions WHERE connection_id=$1",
	}
	modelAppend = registryAppendSQL{
		"INSERT INTO ai_registry_models (id) VALUES ($1) ON CONFLICT DO NOTHING",
		"SELECT id FROM ai_registry_models WHERE id=$1 FOR UPDATE",
		"SELECT coalesce(max(revision),0) FROM ai_registry_model_versions WHERE model_id=$1",
	}
	profileAppend = registryAppendSQL{
		"INSERT INTO ai_registry_profiles (id) VALUES ($1) ON CONFLICT DO NOTHING",
		"SELECT id FROM ai_registry_profiles WHERE id=$1 FOR UPDATE",
		"SELECT coalesce(max(revision),0) FROM ai_registry_profile_versions WHERE profile_id=$1",
	}
	strategyAppend = registryAppendSQL{
		"INSERT INTO ai_registry_strategies (id) VALUES ($1) ON CONFLICT DO NOTHING",
		"SELECT id FROM ai_registry_strategies WHERE id=$1 FOR UPDATE",
		"SELECT coalesce(max(revision),0) FROM ai_registry_strategy_versions WHERE strategy_id=$1",
	}
)

func (s *AIRegistryIdentityStore) appendRevision(ctx context.Context, sql registryAppendSQL, id string, expected int64, insert func(pgx.Tx, int64) error) (airegistry.Ref, error) {
	if !(airegistry.Ref{ID: id, Revision: 1}).Valid() || expected < 0 || expected == math.MaxInt64 {
		return airegistry.Ref{}, jobs.ErrInvalidArgument
	}
	next := expected + 1
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if expected == 0 {
			tag, err := tx.Exec(ctx, sql.createParent, id)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return jobs.ErrConflict
			}
		}
		var locked string
		if err := tx.QueryRow(ctx, sql.lockParent, id).Scan(&locked); err != nil {
			return wrapNotFound(err, "AI registry identity")
		}
		var latest int64
		if err := tx.QueryRow(ctx, sql.latest, id).Scan(&latest); err != nil {
			return err
		}
		if latest != expected {
			return jobs.ErrConflict
		}
		return insert(tx, next)
	})
	if err != nil {
		return airegistry.Ref{}, mapErr(err)
	}
	return airegistry.Ref{ID: id, Revision: next}, nil
}

func (s *AIRegistryIdentityStore) RegisterConnection(ctx context.Context, id string, expected int64, d AIConnectionIdentity) (airegistry.Ref, error) {
	if !aiConnectionID.MatchString(id) || !aiConnectionID.MatchString(d.BudgetAccount) ||
		!slices.Contains([]string{"openrouter", "groq", "litellm", "ollama", "vllm", "openai", "custom"}, d.Target) ||
		(d.Dialect != "openrouter" && d.Dialect != "openai_compatible") ||
		(d.Dialect == "openrouter") != (d.Target == "openrouter") {
		return airegistry.Ref{}, jobs.ErrInvalidArgument
	}
	return s.appendRevision(ctx, connectionAppend, id, expected, func(tx pgx.Tx, rev int64) error {
		_, err := tx.Exec(ctx, "INSERT INTO ai_registry_connection_versions (connection_id, revision, dialect, target, budget_account_id) VALUES ($1,$2,$3,$4,$5)",
			id, rev, d.Dialect, d.Target, d.BudgetAccount)
		return err
	})
}

func (s *AIRegistryIdentityStore) RegisterModel(ctx context.Context, id string, expected int64, d AIModelIdentity) (airegistry.Ref, error) {
	if !d.Connection.Valid() || !aiIdentityText.MatchString(d.Name) || !aiIdentityText.MatchString(d.Revision) {
		return airegistry.Ref{}, jobs.ErrInvalidArgument
	}
	return s.appendRevision(ctx, modelAppend, id, expected, func(tx pgx.Tx, rev int64) error {
		_, err := tx.Exec(ctx, "INSERT INTO ai_registry_model_versions (model_id, revision, connection_id, connection_revision, model_name, model_revision) VALUES ($1,$2,$3,$4,$5,$6)",
			id, rev, d.Connection.ID, d.Connection.Revision, d.Name, d.Revision)
		return err
	})
}

// registryBinding describes physical capability and minimum document scope.
// Capability alone cannot distinguish vision from rating or representation
// builders: the trusted caller must also validate the exact adapter contract
// and supplied physical fingerprint before invoking RegisterProfile.
func registryBinding(binding string) (jobs.Capability, string, bool) {
	switch binding {
	case "vision", "content_rating":
		return jobs.CapabilityVision, "", true
	case "regions":
		return jobs.CapabilityDetection, "", true
	case "compare":
		return jobs.CapabilityComparison, "", true
	case "rerank":
		return jobs.CapabilityRerank, "", true
	case "embedding":
		return jobs.CapabilityEmbedding, "full", true
	case "semantic", "affective", "subject":
		return jobs.CapabilityEmbedding, "text", true
	case "region_embedding":
		return jobs.CapabilityEmbedding, "region", true
	case "enriched":
		return jobs.CapabilityEmbedding, "enriched", true
	default:
		return "", "", false
	}
}

func (s *AIRegistryIdentityStore) RegisterProfile(ctx context.Context, id string, expected int64, d AIProfileIdentity) (airegistry.Ref, error) {
	capability, scope, ok := registryBinding(d.Binding)
	if !ok || !d.Model.Valid() || d.Execution.Capability != capability ||
		d.Execution.ContractVersion == "" || d.Execution.Connection == "" ||
		(scope != "") != (d.Space != "") {
		return airegistry.Ref{}, jobs.ErrInvalidArgument
	}
	if err := d.Execution.Validate(); err != nil {
		return airegistry.Ref{}, err
	}
	return s.appendRevision(ctx, profileAppend, id, expected, func(tx pgx.Tx, rev int64) error {
		var connection, target, model, upstream string
		err := tx.QueryRow(ctx,
			"SELECT m.connection_id,c.target,m.model_name,m.model_revision FROM ai_registry_model_versions m JOIN ai_registry_connection_versions c ON c.connection_id=m.connection_id AND c.revision=m.connection_revision WHERE m.model_id=$1 AND m.revision=$2",
			d.Model.ID, d.Model.Revision).Scan(&connection, &target, &model, &upstream)
		if err != nil {
			return wrapNotFound(err, "AI model revision")
		}
		if d.Execution.Connection != connection || d.Execution.Provider != target ||
			d.Execution.Model != model || d.Execution.ModelRevision != upstream {
			return jobs.ErrConflict
		}
		physical, err := getProfile(ctx, tx, d.Execution.ID)
		if err != nil {
			return err
		}
		var fingerprint []byte
		if err := tx.QueryRow(ctx, "SELECT fingerprint FROM provider_profiles WHERE id=$1 FOR KEY SHARE", physical.ID).Scan(&fingerprint); err != nil {
			return wrapNotFound(err, "physical profile")
		}
		want := d.Execution.Fingerprint()
		if physical.Fingerprint() != want || !slices.Equal(fingerprint, want[:]) {
			return jobs.ErrConflict
		}
		if scope != "" {
			var role string
			var scopes []string
			err := tx.QueryRow(ctx, "SELECT role,input_scopes FROM vector_space_members WHERE space_id=$1 AND profile_id=$2 FOR KEY SHARE",
				d.Space, d.Execution.ID).Scan(&role, &scopes)
			if err != nil {
				return wrapNotFound(err, "AI vector space member")
			}
			if (role != "both" && role != "document") || !slices.Contains(scopes, scope) {
				return jobs.ErrInvalidArgument
			}
		}
		_, err = tx.Exec(ctx, "INSERT INTO ai_registry_profile_versions (profile_id,revision,model_id,model_revision,execution_profile_id,binding,space_id) VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''))",
			id, rev, d.Model.ID, d.Model.Revision, d.Execution.ID, d.Binding, d.Space)
		return err
	})
}

func (s *AIRegistryIdentityStore) RegisterStrategy(ctx context.Context, id string, expected int64, d AIStrategyIdentity) (airegistry.Ref, error) {
	if _, _, ok := registryBinding(d.Binding); !ok || !d.Primary.Valid() {
		return airegistry.Ref{}, jobs.ErrInvalidArgument
	}
	return s.appendRevision(ctx, strategyAppend, id, expected, func(tx pgx.Tx, rev int64) error {
		_, err := tx.Exec(ctx, "INSERT INTO ai_registry_strategy_versions (strategy_id,revision,binding,primary_profile_id,primary_profile_revision) VALUES ($1,$2,$3,$4,$5)",
			id, rev, d.Binding, d.Primary.ID, d.Primary.Revision)
		return err
	})
}

// IsAIRegistryConflict is the internal version CAS contract used by later
// management handlers. No database error details need reach HTTP callers.
func IsAIRegistryConflict(err error) bool {
	return errors.Is(err, jobs.ErrConflict) || errors.Is(err, airegistry.ErrConflict)
}
