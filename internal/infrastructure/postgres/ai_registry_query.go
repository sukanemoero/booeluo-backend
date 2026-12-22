package postgres

import (
    "context"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

// PublishedManagedBinding excludes never-activated candidates. Historical
// published identities remain resolvable for explicit existing spaces.
func(s *AIRegistryReleaseStore) PublishedManagedBinding(ctx context.Context,id string)(string,error){
    var binding string
    err:=s.pool.QueryRow(ctx,`SELECT p.binding FROM ai_registry_profile_versions p
      WHERE p.execution_profile_id=$1 AND EXISTS(SELECT 1 FROM ai_registry_release_profiles rp
        JOIN ai_registry_publications a ON a.revision=rp.release_revision
        WHERE rp.profile_id=p.profile_id AND rp.profile_revision=p.revision)`,id).Scan(&binding)
    if err!=nil{return "",wrapNotFound(err,"published managed profile")}
    return binding,nil
}

func(s *AIRegistryReleaseStore) PublishedQueryMember(ctx context.Context,space string)(string,error){
    rows,err:=s.pool.Query(ctx,`SELECT p.execution_profile_id FROM ai_registry_profile_versions p
        JOIN vector_space_members m ON m.space_id=p.space_id AND m.profile_id=p.execution_profile_id
        WHERE p.space_id=$1 AND m.role IN ('query','both') AND 'text'=ANY(m.input_scopes)
        AND EXISTS(SELECT 1 FROM ai_registry_release_profiles rp JOIN ai_registry_publications a ON a.revision=rp.release_revision
            WHERE rp.profile_id=p.profile_id AND rp.profile_revision=p.revision)
        LIMIT 2`,space)
    if err!=nil{return "",err};defer rows.Close()
    var ids []string
    for rows.Next(){var id string;if err:=rows.Scan(&id);err!=nil{return "",err};ids=append(ids,id)}
    if err:=rows.Err();err!=nil{return "",err}
    if len(ids)!=1{return "",airegistry.ErrNotConfigured}
    return ids[0],nil
}
