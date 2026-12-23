package aimanager

import (
	"context"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

type Configurations struct{
	store *postgres.AIRegistryReleaseStore
	drafts *Drafts
	publicationEnabled bool
}
func NewConfigurations(store *postgres.AIRegistryReleaseStore,drafts *Drafts)*Configurations{return &Configurations{store:store,drafts:drafts}}
var _ airegistry.ConfigurationManager=(*Configurations)(nil)

func(s *Configurations) DraftConfiguration(ctx context.Context)(airegistry.Configuration,error){return s.store.DraftConfiguration(ctx)}
func(s *Configurations) ListConfigurations(ctx context.Context,before int64,limit int)(airegistry.ConfigurationPage,error){return s.store.ListConfigurations(ctx,before,limit)}

func(s *Configurations) compile(ctx context.Context,ref airegistry.Ref)(postgres.AIManagedMaterialization,error){
	var out postgres.AIManagedMaterialization
	if !ref.Valid(){return out,airegistry.ErrInvalidDraft}
	p,err:=s.drafts.GetDraft(ctx,airegistry.Profiles,ref.ID,ref.Revision)
	if err!=nil{return out,err}
	mref:=p.Definition.Profile.Model
	m,err:=s.drafts.GetDraft(ctx,airegistry.Models,mref.ID,mref.Revision)
	if err!=nil{return out,err}
	cref:=m.Definition.Model.Connection
	c,err:=s.drafts.GetDraft(ctx,airegistry.Connections,cref.ID,cref.Revision)
	if err!=nil{return out,err}
	return s.compilePinned(p,m,c,content.AnalysisConditionalV2)
}

func(s *Configurations) compilePinned(p,m,c airegistry.Draft,preprocessing string)(postgres.AIManagedMaterialization,error){
	compiled,err:=aiwire.CompileManagedProfile(aiwire.ManagedDefinition{Profile:p,Model:m,Connection:c,AnalysisPreprocessing:preprocessing},s.drafts.policy)
	if err!=nil{return postgres.AIManagedMaterialization{},err}
	return postgres.AIManagedMaterialization{Profile:p,Model:m,Connection:c,AnalysisPreprocessing:preprocessing,Execution:compiled.Profile,Space:compiled.Space,Member:compiled.Member},nil
}

func(s *Configurations) SaveConfiguration(ctx context.Context,edit airegistry.ConfigurationEdit,defaultsOnly bool,actor string)(airegistry.Configuration,error){
	if edit.ExpectedRevision<0||len(edit.Profiles)>128||len(edit.Strategies)>128||len(edit.Bindings)>11||edit.Bindings==nil{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
	if defaultsOnly{
		if edit.Profiles!=nil||edit.Strategies!=nil{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
		current,err:=s.store.DraftConfiguration(ctx)
		if err!=nil{return airegistry.Configuration{},err}
		if current.Revision!=edit.ExpectedRevision{return airegistry.Configuration{},airegistry.ErrConflict}
		edit.Profiles,edit.Strategies=current.Profiles,current.Strategies
	}else if edit.Profiles==nil||edit.Strategies==nil{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
	if len(edit.Profiles)>128||len(edit.Strategies)>128{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
	r:=postgres.CandidateRelease{Actor:actor}
	var compiled []postgres.AIManagedMaterialization
	var strategies []airegistry.Draft
	seen:=map[string]bool{}
	for _,p:=range edit.Profiles{
		if !p.Profile.Valid()||seen[p.Profile.ID]||p.Priority<0||p.Priority>1000000{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
		seen[p.Profile.ID]=true
		m,err:=s.compile(ctx,p.Profile)
		if err!=nil{return airegistry.Configuration{},err}
		compiled=append(compiled,m)
		r.Profiles=append(r.Profiles,postgres.ReleaseProfile{Profile:p.Profile,Binding:m.Profile.Definition.Profile.Binding,Priority:p.Priority})
	}
	seen=map[string]bool{}
	for _,ref:=range edit.Strategies{
		if !ref.Valid()||seen[ref.ID]{return airegistry.Configuration{},airegistry.ErrInvalidDraft}
		seen[ref.ID]=true
		st,err:=s.drafts.GetDraft(ctx,airegistry.Strategies,ref.ID,ref.Revision)
		if err!=nil{return airegistry.Configuration{},err}
		strategies=append(strategies,st)
		r.Strategies=append(r.Strategies,postgres.ReleaseStrategy{Strategy:ref,Binding:st.Definition.Strategy.Binding,Primary:st.Definition.Strategy.Primary})
	}
	for _,b:=range edit.Bindings{
		if !airegistry.ValidBinding(b.Binding){return airegistry.Configuration{},airegistry.ErrInvalidDraft}
		r.Bindings=append(r.Bindings,postgres.ReleaseBinding{Binding:b.Binding,Default:airegistry.Selection{Profile:b.DefaultProfile,Strategy:b.DefaultStrategy},AutoFirst:b.AutoFirst})
	}
	revision,err:=s.store.MaterializeCandidate(ctx,r,compiled,strategies,edit.ExpectedRevision)
	if err!=nil{return airegistry.Configuration{},err}
	return s.store.ReadConfiguration(ctx,revision)
}

// revalidate ensures deployment policy and the adapter contract still
// produce the exact stored immutable identity. No key lookup or network.
func(s *Configurations) revalidate(ctx context.Context,id string) error{
	stored,err:=s.store.LoadManagedDefinition(ctx,id)
	if err!=nil{return err}
	compiled,err:=s.compilePinned(stored.Profile,stored.Model,stored.Connection,stored.AnalysisPreprocessing)
	if err!=nil{return err}
	if compiled.Execution.Fingerprint()!=stored.Execution.Fingerprint(){return airegistry.ErrIncompatible}
	return nil
}

func(s *Configurations) ValidateConfiguration(ctx context.Context,rev int64)(airegistry.ConfigurationValidation,error){
	out:=airegistry.ConfigurationValidation{Revision:rev,ExecutionProfiles:[]string{}}
	if rev<=0{return out,airegistry.ErrInvalidDraft}
	cfg,err:=s.store.ReadConfiguration(ctx,rev)
	if err!=nil{return out,err}
	// All bindings are read, including profiles not selected as defaults.
	for _,binding:=range []string{"vision","content_rating","regions","compare","embedding","semantic","affective","subject","region_embedding","enriched","rerank"}{
		view,err:=s.store.LoadCandidateView(ctx,cfg.Revision,binding)
		if err!=nil{return out,err}
		for _,p:=range view.Profiles{
			if err:=s.revalidate(ctx,p.ExecutionID);err!=nil{return out,err}
			out.ExecutionProfiles=append(out.ExecutionProfiles,p.ExecutionID)
		}
	}
	if len(out.ExecutionProfiles)!=len(cfg.Profiles){return out,airegistry.ErrIncompleteView}
	out.Valid=true
	return out,nil
}

func(s *Configurations) PreviewConfiguration(ctx context.Context,p airegistry.ConfigurationPreview)(airegistry.Resolution,error){
	if p.Revision<=0||!airegistry.ValidBinding(p.Requirement.Binding){return airegistry.Resolution{},airegistry.ErrInvalidSelection}
	view,err:=s.store.LoadCandidateView(ctx,p.Revision,p.Requirement.Binding)
	if err!=nil{return airegistry.Resolution{},err}
	for i:=range view.Profiles{
		err:=s.revalidate(ctx,view.Profiles[i].ExecutionID)
		switch{
		case err==nil:view.Profiles[i].PolicyAllowed=true
		case errors.Is(err,aiendpoint.ErrNotAllowed),errors.Is(err,airegistry.ErrIncompatible),errors.Is(err,jobs.ErrNotFound): // unavailable, no substitution for explicit choice
		default:return airegistry.Resolution{},err
		}
	}
	return airegistry.Resolve(p.Requirement,p.Requested,view)
}
