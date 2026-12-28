package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

type CoreRuntimeStatusStore struct{pool *pgxpool.Pool}
func NewCoreRuntimeStatusStore(pool *pgxpool.Pool)*CoreRuntimeStatusStore{return &CoreRuntimeStatusStore{pool:pool}}

// BudgetPresence reveals no money amounts, reservations or other user activity.
// No allowance is created or changed by diagnostics.
func(s *CoreRuntimeStatusStore)BudgetPresence(ctx context.Context,connection int64)(string,error){
	var attempts,paid bool
	err:=s.pool.QueryRow(ctx,`SELECT attempts<max_attempts, cap_usd>settled_usd+reserved_open_usd+unresolved_usd
		FROM budget_accounts WHERE id=$1`,fmt.Sprintf("core-conn-%d",connection)).Scan(&attempts,&paid)
	if errors.Is(err,pgx.ErrNoRows){return "missing",nil}
	if err!=nil{return "unavailable",err}
	if !attempts{return "attempts_exhausted",nil}
	if !paid{return "no_paid_capacity",nil}
	return "configured",nil
}

// Only the requester's own recent Core-bound attempts are evidence. A
// connection/model revision may be used by many profiles, so the result is
// the most recent observation, never a guarantee for every binding.
func(s *CoreRuntimeStatusStore)Observe(ctx context.Context,principal string,g federation.RuntimeContext)(federation.RuntimeObservation,error){
	key:=""
	switch g.Kind{
	case "connection":key="core_connection_revision_id"
	case "model":key="core_model_revision_id"
	case "profile","strategy":key="core_root_revision_id"
	default:return federation.RuntimeObservation{State:"unavailable"},nil
	}
	var o federation.RuntimeObservation
	var at time.Time
	err:=s.pool.QueryRow(ctx,`SELECT r.state, COALESCE(r.finished_at,r.created_at),COALESCE(r.http_status,0)
		FROM jobs j
		JOIN core_execution_snapshots cs ON cs.job_id=j.id::text
		JOIN provider_requests r ON r.job_id=j.id
		JOIN provider_profiles p ON p.id=r.profile_id
		WHERE j.principal=$1 AND r.created_at>=now()-interval '7 days'
		  AND p.id LIKE 'core-%'
		  AND p.params::jsonb->>'core_root_resource_id'=cs.core_resource_id::text
		  AND p.params::jsonb->>'core_root_revision_id'=cs.core_revision_id::text
		  AND p.params::jsonb->>$2::text=$3::bigint::text
		ORDER BY r.created_at DESC,r.id DESC LIMIT 1`,principal,key,g.RevisionID).Scan(&o.State,&at,&o.HTTPStatus)
	if errors.Is(err,pgx.ErrNoRows){return federation.RuntimeObservation{State:"not_observed"},nil}
	if err!=nil{return federation.RuntimeObservation{State:"unavailable"},err}
	at=at.UTC();o.ObservedAt=&at
	return o,nil
}
