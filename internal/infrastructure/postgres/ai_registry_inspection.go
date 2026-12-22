package postgres

import (
	"context"
	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func(s *AIRegistryDraftStore) ListRevisions(ctx context.Context,k airegistry.Kind,id string,before int64,limit int)(airegistry.RevisionPage,error){
	out:=airegistry.RevisionPage{Items:[]airegistry.Draft{}}
	if !airegistry.ValidID(k,id)||before<0||limit<1||limit>100{return out,airegistry.ErrInvalidDraft}
	if _,err:=s.GetDraft(ctx,k,id,0);err!=nil{return out,err}
	rows,err:=s.pool.Query(ctx,`SELECT kind,id,revision,definition,created_at FROM ai_registry_draft_versions
	 WHERE kind=$1 AND id=$2 AND ($3::bigint=0 OR revision<$3) ORDER BY revision DESC LIMIT $4`,k,id,before,limit+1)
	if err!=nil{return out,err};defer rows.Close()
	for rows.Next(){v,err:=readDraft(rows);if err!=nil{return out,err};if len(out.Items)==limit{out.NextBefore=out.Items[limit-1].Revision;break};out.Items=append(out.Items,v)}
	return out,rows.Err()
}
func(s *AIRegistryDraftStore) Dependencies(ctx context.Context,k airegistry.Kind,id string,limit int)(airegistry.DependencyReport,error){
	out:=airegistry.DependencyReport{Kind:k,ID:id,References:[]airegistry.Dependency{}}
	if !airegistry.ValidID(k,id)||limit<1||limit>100{return out,airegistry.ErrInvalidDraft}
	head,err:=s.GetDraft(ctx,k,id,0);if err!=nil{return out,err};out.HeadRevision=head.Revision
	err=s.pool.QueryRow(ctx,`SELECT CASE $1::text
	 WHEN 'connections' THEN EXISTS(SELECT 1 FROM ai_registry_connections WHERE id=$2)
	 WHEN 'models' THEN EXISTS(SELECT 1 FROM ai_registry_models WHERE id=$2)
	 WHEN 'profiles' THEN EXISTS(SELECT 1 FROM ai_registry_profiles WHERE id=$2)
	 WHEN 'strategies' THEN EXISTS(SELECT 1 FROM ai_registry_strategies WHERE id=$2)
	 ELSE true END,
	 $1='connections' AND EXISTS(SELECT 1 FROM ai_registry_credentials WHERE connection_id=$2 AND NOT revoked)`,k,id).Scan(&out.Registered,&out.CredentialConfigured)
	if err!=nil{return out,err}
	rows,err:=s.pool.Query(ctx,`SELECT v.kind,v.id,v.revision FROM ai_registry_draft_versions v JOIN ai_registry_drafts d ON d.kind=v.kind AND d.id=v.id
	 WHERE v.dependency_kind=$1 AND v.dependency_id=$2 AND NOT d.deleted ORDER BY v.kind,v.id,v.revision LIMIT $3`,k,id,limit+1)
	if err!=nil{return out,err};defer rows.Close()
	for rows.Next(){var dep airegistry.Dependency;if err:=rows.Scan(&dep.Kind,&dep.Ref.ID,&dep.Ref.Revision);err!=nil{return out,err};out.Referenced=true;if len(out.References)==limit{out.Truncated=true;break};out.References=append(out.References,dep)}
	if err:=rows.Err();err!=nil{return out,err}
	out.Deletable=!out.Referenced&&!out.Registered&&!out.CredentialConfigured
	return out,nil
}
