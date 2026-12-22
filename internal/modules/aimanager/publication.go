package aimanager

import (
    "context"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

func(s *Configurations) EnablePublication(enabled bool){s.publicationEnabled=enabled}
var _ airegistry.Publisher=(*Configurations)(nil)
func(s *Configurations) ActiveConfiguration(ctx context.Context)(airegistry.ActiveConfiguration,error){
    return s.store.ActiveConfiguration(ctx)
}
func(s *Configurations) PublishConfiguration(ctx context.Context,p airegistry.PublicationRequest,rollback bool,actor string)(airegistry.Publication,error){
    if !s.publicationEnabled{return airegistry.Publication{},airegistry.ErrAIConfigDisabled}
    // Recompile exact immutable source before the transactional CAS. Runtime
    // availability remains a separate gate; this never calls a provider.
    if _,err:=s.ValidateConfiguration(ctx,p.SourceRevision);err!=nil{return airegistry.Publication{},err}
    return s.store.Publish(ctx,p,rollback,actor)
}
