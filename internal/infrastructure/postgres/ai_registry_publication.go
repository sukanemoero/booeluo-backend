package postgres

import (
    "context"
    "encoding/json"
    "strings"

    "github.com/jackc/pgx/v5"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func(s *AIRegistryReleaseStore) ActiveRevision(ctx context.Context)(int64,error){
    var n int64
    err:=s.pool.QueryRow(ctx,"SELECT coalesce(active_revision,0) FROM ai_registry_configuration_head WHERE singleton").Scan(&n)
    return n,err
}

// Require every currently live peer in the role to support exact managed
// pins, not just one compatible peer that shares its durable consumer.
const managedRoleAvailableSQL = `SELECT
    EXISTS (SELECT 1 FROM service_heartbeats h JOIN ai_registry_role_observations o USING(instance_id)
      WHERE h.role=$1 AND o.role=h.role AND h.status='ready'
        AND h.last_seen_at + h.stale_after_ms * interval '1 millisecond' > clock_timestamp()
        AND o.seen_at > clock_timestamp()-interval '30 seconds')
    AND NOT EXISTS (SELECT 1 FROM service_heartbeats h LEFT JOIN ai_registry_role_observations o USING(instance_id)
      WHERE h.role=$1 AND h.status<>'stopped'
        AND h.last_seen_at + h.stale_after_ms * interval '1 millisecond' > clock_timestamp()
        AND (o.instance_id IS NULL OR o.role<>h.role OR o.seen_at<=clock_timestamp()-interval '30 seconds'))`

func(s *AIRegistryReleaseStore) ManagedRoleAvailable(ctx context.Context,role string)(bool,error){
    var ok bool
    err:=s.pool.QueryRow(ctx,managedRoleAvailableSQL,role).Scan(&ok)
    return ok,err
}

func(s *AIRegistryReleaseStore) Publish(ctx context.Context,req airegistry.PublicationRequest,rollback bool,actor string)(airegistry.Publication,error){
    out:=airegistry.Publication{SourceRevision:req.SourceRevision,PreviousRevision:req.ExpectedActiveRevision,Action:"activate"}
    if rollback{out.Action="rollback"}
    if req.SourceRevision<=0||req.ExpectedActiveRevision<0||strings.TrimSpace(actor)==""||len(actor)>128{return out,airegistry.ErrInvalidDraft}
    err:=pgx.BeginFunc(ctx,s.pool,func(tx pgx.Tx)error{
        var active,draft int64
        if err:=tx.QueryRow(ctx,"SELECT coalesce(active_revision,0),coalesce(draft_revision,0) FROM ai_registry_configuration_head WHERE singleton FOR UPDATE").Scan(&active,&draft);err!=nil{return err}
        if active!=req.ExpectedActiveRevision || (!rollback&&draft!=req.SourceRevision){return airegistry.ErrConflict}
        if rollback{
            var exists bool
            if err:=tx.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM ai_registry_publications WHERE revision=$1)",req.SourceRevision).Scan(&exists);err!=nil{return err}
            if !exists{return airegistry.ErrInvalidSelection}
        }
        var sealed bool
        if err:=tx.QueryRow(ctx,"SELECT sealed FROM ai_registry_releases WHERE revision=$1",req.SourceRevision).Scan(&sealed);err!=nil{return wrapNotFound(err,"configuration")}
        if !sealed{return airegistry.ErrIncompleteView}
        var vision,embedding bool
        if err:=tx.QueryRow(ctx,`SELECT coalesce(bool_or(binding IN ('vision','content_rating','regions','compare')),false),
            coalesce(bool_or(binding IN ('embedding','semantic','affective','subject','region_embedding','enriched')),false)
            FROM ai_registry_release_profiles WHERE release_revision=$1`,req.SourceRevision).Scan(&vision,&embedding);err!=nil{return err}
        roles:=[]string{"api"}
        if vision{roles=append(roles,"worker-vision")}
        if embedding{roles=append(roles,"worker-embedding")}
        for _,role:=range roles{
            var ok bool
            if err:=tx.QueryRow(ctx,managedRoleAvailableSQL,role).Scan(&ok);err!=nil{return err}
            if !ok{return airegistry.ErrRuntimeUnavailable}
        }
        if err:=tx.QueryRow(ctx,"INSERT INTO ai_registry_releases(actor) VALUES($1) RETURNING revision",actor).Scan(&out.Revision);err!=nil{return err}
        for _,sql:=range []string{
            "INSERT INTO ai_registry_release_profiles(release_revision,profile_id,profile_revision,binding,priority) SELECT $1,profile_id,profile_revision,binding,priority FROM ai_registry_release_profiles WHERE release_revision=$2",
            "INSERT INTO ai_registry_release_strategies(release_revision,strategy_id,strategy_revision,binding,primary_profile_id,primary_profile_revision) SELECT $1,strategy_id,strategy_revision,binding,primary_profile_id,primary_profile_revision FROM ai_registry_release_strategies WHERE release_revision=$2",
            "INSERT INTO ai_registry_release_bindings(release_revision,binding,profile_id,profile_revision,strategy_id,strategy_revision,auto_first) SELECT $1,binding,profile_id,profile_revision,strategy_id,strategy_revision,auto_first FROM ai_registry_release_bindings WHERE release_revision=$2",
        }{if _,err:=tx.Exec(ctx,sql,out.Revision,req.SourceRevision);err!=nil{return err}}
        if _,err:=tx.Exec(ctx,"UPDATE ai_registry_releases SET sealed=true WHERE revision=$1",out.Revision);err!=nil{return err}
        if _,err:=tx.Exec(ctx,"INSERT INTO ai_registry_publications(revision,source_revision,previous_revision,action,actor) VALUES($1,$2,NULLIF($3::bigint,0),$4,$5)",out.Revision,req.SourceRevision,active,out.Action,actor);err!=nil{return err}
        _,err:=tx.Exec(ctx,"UPDATE ai_registry_configuration_head SET active_revision=$1 WHERE singleton",out.Revision)
        return err
    })
    if err!=nil{return airegistry.Publication{},err}
    return out,nil
}

func(s *AIRegistryReleaseStore) ObserveRole(ctx context.Context,role,id string,clients map[string]int)error{
    raw,err:=json.Marshal(clients);if err!=nil{return err}
    _,err=s.pool.Exec(ctx,`INSERT INTO ai_registry_role_observations(instance_id,role,observed_revision,clients)
        SELECT $1::uuid,$2,coalesce(active_revision,0),$3::jsonb FROM ai_registry_configuration_head WHERE singleton
        ON CONFLICT(instance_id) DO UPDATE SET observed_revision=excluded.observed_revision,clients=excluded.clients,seen_at=clock_timestamp()`,id,role,string(raw))
    return err
}

func(s *AIRegistryReleaseStore) ActiveConfiguration(ctx context.Context)(airegistry.ActiveConfiguration,error){
    out:=airegistry.ActiveConfiguration{Observations:[]airegistry.RoleObservation{}}
    var active int64
    if err:=s.pool.QueryRow(ctx,"SELECT coalesce(active_revision,0),coalesce(draft_revision,0) FROM ai_registry_configuration_head WHERE singleton").Scan(&active,&out.DraftRevision);err!=nil{return out,err}
    var err error
    out.Configuration,err=s.ReadConfiguration(ctx,active);if err!=nil{return out,err}
    rows,err:=s.pool.Query(ctx,`SELECT o.role,o.instance_id::text,o.observed_revision,o.seen_at,o.clients
        FROM ai_registry_role_observations o JOIN service_heartbeats h USING(instance_id)
        WHERE h.role=o.role AND h.status='ready'
        AND h.last_seen_at + h.stale_after_ms * interval '1 millisecond' > clock_timestamp()
        AND o.seen_at>clock_timestamp()-interval '30 seconds'
        ORDER BY o.role,o.instance_id LIMIT 128`)
    if err!=nil{return out,err};defer rows.Close()
    for rows.Next(){
        var o airegistry.RoleObservation
        if err:=rows.Scan(&o.Role,&o.InstanceID,&o.ObservedRevision,&o.SeenAt,&o.Clients);err!=nil{return out,err}
        out.Observations=append(out.Observations,o)
    }
    return out,rows.Err()
}
