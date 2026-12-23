package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// LoadCandidateView loads a complete capability-scoped view of a sealed
// candidate. It is a preview, never an active-release read or send
// authorization. All candidates initially have PolicyAllowed=false. A
// trusted service must independently apply current destination, transfer,
// adapter and authorization policy before resolving even a preview.
func (s *AIRegistryReleaseStore) LoadCandidateView(ctx context.Context, revision int64, binding string) (airegistry.View, error) {
	if _, _, ok := registryBinding(binding); !ok || revision <= 0 {
		return airegistry.View{}, jobs.ErrInvalidArgument
	}
	v := airegistry.View{Revision: revision, Binding: binding}
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{
		IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var sealed bool
		if err := tx.QueryRow(ctx, "SELECT sealed FROM ai_registry_releases WHERE revision=$1", revision).Scan(&sealed); err != nil {
			return wrapNotFound(err, "AI configuration release")
		}
		if !sealed {
			return jobs.ErrConflict
		}
		var pid, sid *string
		var prev, srev *int64
		err := tx.QueryRow(ctx,
			"SELECT profile_id,profile_revision,strategy_id,strategy_revision,auto_first FROM ai_registry_release_bindings WHERE release_revision=$1 AND binding=$2",
			revision, binding).Scan(&pid, &prev, &sid, &srev, &v.AutoFirst)
		if err != nil && err != pgx.ErrNoRows {
			return err
		}
		if pid != nil && prev != nil {
			v.Default.Profile = &airegistry.Ref{ID: *pid, Revision: *prev}
		}
		if sid != nil && srev != nil {
			v.Default.Strategy = &airegistry.Ref{ID: *sid, Revision: *srev}
		}

		rows, err := tx.Query(ctx, `
			SELECT p.profile_id,p.revision,p.execution_profile_id,
			       coalesce(e.contract_version,''),coalesce(p.space_id,''),
			       coalesce(m.role,''),coalesce(m.input_scopes,ARRAY[]::text[]),
			       rp.priority,i.created_at
			FROM ai_registry_release_profiles rp
			JOIN ai_registry_profile_versions p ON p.profile_id=rp.profile_id AND p.revision=rp.profile_revision
			JOIN ai_registry_profiles i ON i.id=p.profile_id
			JOIN provider_profiles e ON e.id=p.execution_profile_id
			LEFT JOIN vector_space_members m ON m.space_id=p.space_id AND m.profile_id=p.execution_profile_id
			WHERE rp.release_revision=$1 AND rp.binding=$2
			ORDER BY rp.priority,i.created_at,p.profile_id,p.revision
			LIMIT $3`, revision, binding, maxCandidateMembers+1)
		if err != nil {
			return err
		}
		for rows.Next() {
			p := airegistry.Candidate{Binding: binding, Enabled: true}
			if err := rows.Scan(&p.Ref.ID, &p.Ref.Revision, &p.ExecutionID, &p.Contract, &p.Space,
				&p.Role, &p.Scopes, &p.Priority, &p.RegisteredAt); err != nil {
				rows.Close()
				return err
			}
			v.Profiles = append(v.Profiles, p)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(v.Profiles) > maxCandidateMembers {
			return airegistry.ErrIncompleteView
		}
		rows, err = tx.Query(ctx,
			"SELECT strategy_id,strategy_revision,primary_profile_id,primary_profile_revision FROM ai_registry_release_strategies WHERE release_revision=$1 AND binding=$2 ORDER BY strategy_id LIMIT $3",
			revision, binding, maxCandidateMembers+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			st := airegistry.Strategy{Binding: binding, Enabled: true}
			if err := rows.Scan(&st.Ref.ID, &st.Ref.Revision, &st.Primary.ID, &st.Primary.Revision); err != nil {
				return err
			}
			v.Strategies = append(v.Strategies, st)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(v.Strategies) > maxCandidateMembers {
			return airegistry.ErrIncompleteView
		}
		return nil
	})
	if err != nil {
		return airegistry.View{}, fmt.Errorf("postgres: read AI candidate view: %w", mapErr(err))
	}
	v.Complete = true
	return v, nil
}
