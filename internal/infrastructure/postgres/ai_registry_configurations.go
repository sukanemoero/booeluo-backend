package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func (s *AIRegistryReleaseStore) DraftConfiguration(ctx context.Context)(airegistry.Configuration,error){
	var revision int64
	if err:=s.pool.QueryRow(ctx,"SELECT coalesce(draft_revision,0) FROM ai_registry_configuration_head WHERE singleton").Scan(&revision);err!=nil{return airegistry.Configuration{},err}
	return s.ReadConfiguration(ctx,revision)
}

// Sealed release rows never change; the pointer can change without
// changing the snapshot observed by this read.
func(s *AIRegistryReleaseStore) ReadConfiguration(ctx context.Context,revision int64)(airegistry.Configuration,error){
	out:=airegistry.Configuration{Revision:revision,Profiles:[]airegistry.ConfigurationProfile{},Strategies:[]airegistry.Ref{},Bindings:[]airegistry.ConfigurationBinding{}}
	if revision==0{return out,nil}
	if revision<0{return airegistry.Configuration{},jobs.ErrInvalidArgument}
	err:=pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.RepeatableRead,AccessMode:pgx.ReadOnly},func(tx pgx.Tx)error{
		err:=tx.QueryRow(ctx,"SELECT actor,created_at FROM ai_registry_releases WHERE revision=$1 AND sealed",revision).Scan(&out.Actor,&out.CreatedAt)
		if err!=nil{return wrapNotFound(err,"configuration")}
		rows,err:=tx.Query(ctx,"SELECT profile_id,profile_revision,priority FROM ai_registry_release_profiles WHERE release_revision=$1 ORDER BY binding,priority,profile_id LIMIT $2",revision,maxCandidateMembers+1)
		if err!=nil{return err}
		for rows.Next(){
			var p airegistry.ConfigurationProfile
			if err:=rows.Scan(&p.Profile.ID,&p.Profile.Revision,&p.Priority);err!=nil{rows.Close();return err}
			out.Profiles=append(out.Profiles,p)
		}
		rows.Close()
		if err:=rows.Err();err!=nil{return err}
		if len(out.Profiles)>maxCandidateMembers{return airegistry.ErrIncompleteView}
		rows,err=tx.Query(ctx,"SELECT strategy_id,strategy_revision FROM ai_registry_release_strategies WHERE release_revision=$1 ORDER BY strategy_id LIMIT $2",revision,maxCandidateMembers+1)
		if err!=nil{return err}
		for rows.Next(){
			var st airegistry.Ref
			if err:=rows.Scan(&st.ID,&st.Revision);err!=nil{rows.Close();return err}
			out.Strategies=append(out.Strategies,st)
		}
		rows.Close()
		if err:=rows.Err();err!=nil{return err}
		if len(out.Strategies)>maxCandidateMembers{return airegistry.ErrIncompleteView}
		rows,err=tx.Query(ctx,"SELECT binding,profile_id,profile_revision,strategy_id,strategy_revision,auto_first FROM ai_registry_release_bindings WHERE release_revision=$1 ORDER BY binding LIMIT 12",revision)
		if err!=nil{return err}
		defer rows.Close()
		for rows.Next(){
			var b airegistry.ConfigurationBinding
			var pid,sid *string
			var prev,srev *int64
			if err:=rows.Scan(&b.Binding,&pid,&prev,&sid,&srev,&b.AutoFirst);err!=nil{return err}
			if pid!=nil&&prev!=nil{b.DefaultProfile=&airegistry.Ref{ID:*pid,Revision:*prev}}
			if sid!=nil&&srev!=nil{b.DefaultStrategy=&airegistry.Ref{ID:*sid,Revision:*srev}}
			out.Bindings=append(out.Bindings,b)
		}
		if len(out.Bindings)>11{return airegistry.ErrIncompleteView}
		return rows.Err()
	})
	if err!=nil{return airegistry.Configuration{},err}
	return out,nil
}

func(s *AIRegistryReleaseStore) ListConfigurations(ctx context.Context,before int64,limit int)(airegistry.ConfigurationPage,error){
	if before<0||limit<1||limit>20{return airegistry.ConfigurationPage{},jobs.ErrInvalidArgument}
	rows,err:=s.pool.Query(ctx,"SELECT revision FROM ai_registry_releases WHERE sealed AND ($1::bigint=0 OR revision<$1) ORDER BY revision DESC LIMIT $2",before,limit+1)
	if err!=nil{return airegistry.ConfigurationPage{},err}
	var revisions []int64
	for rows.Next(){var rev int64;if err:=rows.Scan(&rev);err!=nil{rows.Close();return airegistry.ConfigurationPage{},err};revisions=append(revisions,rev)}
	rows.Close()
	if err:=rows.Err();err!=nil{return airegistry.ConfigurationPage{},err}
	out:=airegistry.ConfigurationPage{Items:[]airegistry.Configuration{}}
	if len(revisions)>limit{out.NextBefore=revisions[limit-1];revisions=revisions[:limit]}
	for _,rev:=range revisions{cfg,err:=s.ReadConfiguration(ctx,rev);if err!=nil{return airegistry.ConfigurationPage{},err};out.Items=append(out.Items,cfg)}
	return out,nil
}
