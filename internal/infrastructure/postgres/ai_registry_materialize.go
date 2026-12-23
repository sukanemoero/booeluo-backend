package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// AIManagedMaterialization is an internal, already adapter-compiled
// definition. HTTP clients cannot supply physical profiles or fingerprints.
type AIManagedMaterialization struct {
	Profile, Model, Connection airegistry.Draft
	AnalysisPreprocessing string
	Execution jobs.Profile
	Space *vectors.Space
	Member *vectors.Member
}

func draftRef(d airegistry.Draft) airegistry.Ref {
	return airegistry.Ref{ID:d.ID, Revision:d.Revision}
}

func validMaterialization(m AIManagedMaterialization) bool {
	p, model, c := m.Profile, m.Model, m.Connection
	if p.Kind!=airegistry.Profiles || model.Kind!=airegistry.Models || c.Kind!=airegistry.Connections ||
		p.Definition.Validate(p.Kind)!=nil || model.Definition.Validate(model.Kind)!=nil || c.Definition.Validate(c.Kind)!=nil ||
		p.Definition.Profile.Model!=draftRef(model) || model.Definition.Model.Connection!=draftRef(c) ||
		p.Definition.CheckDependency(p.Kind,model.Definition)!=nil ||
		m.Execution.Validate()!=nil || !strings.HasPrefix(m.Execution.ID,"ai-") ||
		m.Execution.ContractVersion=="" || m.Execution.Connection!=c.ID ||
		m.Execution.Provider!=c.Definition.Connection.Target || m.Execution.Model!=model.Definition.Model.Name ||
		m.Execution.ModelRevision!=model.Definition.Model.UpstreamRevision {
		return false
	}
	capability,scope,ok:=registryBinding(p.Definition.Profile.Binding)
	if !ok || m.Execution.Capability!=capability {return false}
	if scope=="" {return m.Space==nil && m.Member==nil}
	return m.Space!=nil && m.Member!=nil &&
		m.Space.Validate()==nil && m.Member.Validate()==nil &&
		m.Space.ID==p.Definition.Profile.Space && m.Space.Dimension==p.Definition.Profile.Dimensions &&
		m.Space.Dimension==m.Execution.Dimension && m.Member.SpaceID==m.Space.ID &&
		m.Member.ProfileID==m.Execution.ID &&
		(m.Member.Role==vectors.RoleBoth || m.Member.Role==vectors.RoleDocument) &&
		slices.Contains(m.Member.Scopes,vectors.InputScope(scope))
}

// verifyMaterializedDraft locks the logical head against deletion and
// confirms the immutable payload used by the offline compiler. A newer
// head does not change a specifically selected historical revision.
func verifyMaterializedDraft(ctx context.Context,tx pgx.Tx,d airegistry.Draft) error {
	if !airegistry.ValidID(d.Kind,d.ID)||d.Revision<1{return airegistry.ErrInvalidDraft}
	raw,err:=json.Marshal(d.Definition)
	if err!=nil{return err}
	var same bool
	err=tx.QueryRow(ctx,`SELECT v.definition=$4::jsonb
		FROM ai_registry_drafts h JOIN ai_registry_draft_versions v ON v.kind=h.kind AND v.id=h.id
		WHERE h.kind=$1 AND h.id=$2 AND v.revision=$3 AND NOT h.deleted FOR SHARE OF h`,
		d.Kind,d.ID,d.Revision,string(raw)).Scan(&same)
	if err!=nil{return wrapNotFound(err,"AI draft revision")}
	if !same{return jobs.ErrConflict}
	return nil
}

func ensureAIIdentity(ctx context.Context,tx pgx.Tx,parent,insert,verify string,args ...any) error {
	if _,err:=tx.Exec(ctx,parent,args[0]);err!=nil{return err}
	if _,err:=tx.Exec(ctx,insert,args...);err!=nil{return err}
	var same bool
	if err:=tx.QueryRow(ctx,verify,args...).Scan(&same);err!=nil{return err}
	if !same{return jobs.ErrConflict}
	return nil
}

func materializeManagedSpace(ctx context.Context,tx pgx.Tx,m AIManagedMaterialization) error {
	if m.Space==nil{return nil}
	sp,member:=*m.Space,*m.Member
	fp:=sp.Fingerprint()
	tag,err:=tx.Exec(ctx,`INSERT INTO vector_spaces(id,dimension,metric,normalization,description,fingerprint)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING`,sp.ID,sp.Dimension,sp.Metric,sp.Normalization,sp.Description,fp[:])
	if err!=nil{return err}
	if tag.RowsAffected()==1 {
		if _,err:=tx.Exec(ctx,"INSERT INTO ai_registry_managed_spaces(space_id,execution_profile_id) VALUES($1,$2)",sp.ID,m.Execution.ID);err!=nil{return err}
	}
	var same bool
	if err:=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM vector_spaces sp JOIN ai_registry_managed_spaces ms ON ms.space_id=sp.id
		WHERE sp.id=$1 AND sp.fingerprint=$2 AND ms.execution_profile_id=$3)`,sp.ID,fp[:],m.Execution.ID).Scan(&same);err!=nil{return err}
	if !same{return fmt.Errorf("%w: managed embedding needs a new vector space",jobs.ErrConflict)}
	scopes:=make([]string,len(member.Scopes))
	for i,scope:=range member.Scopes{scopes[i]=string(scope)}
	if _,err:=tx.Exec(ctx,`INSERT INTO vector_space_members(space_id,dimension,profile_id,role,input_scopes)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(space_id,profile_id) DO NOTHING`,sp.ID,sp.Dimension,member.ProfileID,member.Role,scopes);err!=nil{return err}
	if err:=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM vector_space_members
		WHERE space_id=$1 AND dimension=$2 AND profile_id=$3 AND role=$4 AND input_scopes @> $5 AND input_scopes <@ $5)`,
		sp.ID,sp.Dimension,member.ProfileID,member.Role,scopes).Scan(&same);err!=nil{return err}
	if !same{return jobs.ErrConflict}
	return nil
}

func materializeManagedProfile(ctx context.Context,tx pgx.Tx,m AIManagedMaterialization) error {
	c,model,p:=m.Connection,m.Model,m.Profile
	cd,md,pd:=c.Definition.Connection,model.Definition.Model,p.Definition.Profile
	if err:=ensureAIIdentity(ctx,tx,connectionAppend.createParent,
		"INSERT INTO ai_registry_connection_versions(connection_id,revision,dialect,target,budget_account_id) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
		"SELECT EXISTS(SELECT 1 FROM ai_registry_connection_versions WHERE connection_id=$1 AND revision=$2 AND dialect=$3 AND target=$4 AND budget_account_id=$5)",
		c.ID,c.Revision,cd.Dialect,cd.Target,cd.BudgetAccount);err!=nil{return err}
	if err:=ensureAIIdentity(ctx,tx,modelAppend.createParent,
		"INSERT INTO ai_registry_model_versions(model_id,revision,connection_id,connection_revision,model_name,model_revision) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
		"SELECT EXISTS(SELECT 1 FROM ai_registry_model_versions WHERE model_id=$1 AND revision=$2 AND connection_id=$3 AND connection_revision=$4 AND model_name=$5 AND model_revision=$6)",
		model.ID,model.Revision,c.ID,c.Revision,md.Name,md.UpstreamRevision);err!=nil{return err}
	if _,err:=registerProfile(ctx,tx,m.Execution);err!=nil{return err}
	if err:=materializeManagedSpace(ctx,tx,m);err!=nil{return err}
	if err:=ensureAIIdentity(ctx,tx,profileAppend.createParent,
		"INSERT INTO ai_registry_profile_versions(profile_id,revision,model_id,model_revision,execution_profile_id,binding,space_id) VALUES($1,$2,$3,$4,$5,$6,NULLIF($7,'')) ON CONFLICT DO NOTHING",
		"SELECT EXISTS(SELECT 1 FROM ai_registry_profile_versions WHERE profile_id=$1 AND revision=$2 AND model_id=$3 AND model_revision=$4 AND execution_profile_id=$5 AND binding=$6 AND space_id IS NOT DISTINCT FROM NULLIF($7,''))",
		p.ID,p.Revision,model.ID,model.Revision,m.Execution.ID,pd.Binding,pd.Space);err!=nil{return err}
	args:=[]any{m.Execution.ID,p.ID,p.Revision,model.ID,model.Revision,c.ID,c.Revision,m.AnalysisPreprocessing}
	if _,err:=tx.Exec(ctx,`INSERT INTO ai_registry_execution_definitions(execution_profile_id,profile_id,profile_revision,model_id,model_revision,connection_id,connection_revision,analysis_preprocessing)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`,args...);err!=nil{return err}
	var same bool
	if err:=tx.QueryRow(ctx,`SELECT EXISTS(SELECT 1 FROM ai_registry_execution_definitions
		WHERE execution_profile_id=$1 AND profile_id=$2 AND profile_revision=$3 AND model_id=$4 AND model_revision=$5
		AND connection_id=$6 AND connection_revision=$7 AND analysis_preprocessing=$8)`,args...).Scan(&same);err!=nil{return err}
	if !same{return jobs.ErrConflict}
	return nil
}

// MaterializeCandidate atomically registers all compiled physical profiles,
// binds their exact draft versions, and seals the candidate. No active
// release pointer, provider requests, credentials or job state are changed.
func(s *AIRegistryReleaseStore) MaterializeCandidate(ctx context.Context,r CandidateRelease,profiles []AIManagedMaterialization,strategies []airegistry.Draft,expectedDraft int64)(int64,error){
	if expectedDraft<0{return 0,jobs.ErrInvalidArgument}
	if err:=validateCandidateRelease(r);err!=nil{return 0,err}
	if len(profiles)!=len(r.Profiles)||len(strategies)!=len(r.Strategies)||len(profiles)>128||len(strategies)>128{return 0,jobs.ErrInvalidArgument}
	byProfile:=map[airegistry.Ref]ReleaseProfile{}
	for _,p:=range r.Profiles{byProfile[p.Profile]=p}
	byStrategy:=map[airegistry.Ref]ReleaseStrategy{}
	for _,st:=range r.Strategies{byStrategy[st.Strategy]=st}
	var drafts []airegistry.Draft
	for _,m:=range profiles{
		if !validMaterialization(m){return 0,jobs.ErrInvalidArgument}
		ref:=draftRef(m.Profile)
		p,ok:=byProfile[ref]
		if !ok||p.Binding!=m.Profile.Definition.Profile.Binding{return 0,jobs.ErrInvalidArgument}
		delete(byProfile,ref)
		drafts=append(drafts,m.Connection,m.Model,m.Profile)
	}
	for _,d:=range strategies{
		ref:=draftRef(d)
		st,ok:=byStrategy[ref]
		if !ok||d.Kind!=airegistry.Strategies||d.Definition.Validate(d.Kind)!=nil||d.Definition.Strategy.Binding!=st.Binding||d.Definition.Strategy.Primary!=st.Primary{return 0,jobs.ErrInvalidArgument}
		delete(byStrategy,ref)
		drafts=append(drafts,d)
	}
	// Parent-before-child lock order matches draft mutation. Materializers
	// also serialize with one another to avoid overlapping registration.
	rank:=map[airegistry.Kind]int{airegistry.Connections:0,airegistry.Models:1,airegistry.Profiles:2,airegistry.Strategies:3}
	slices.SortFunc(drafts,func(a,b airegistry.Draft)int{
		if rank[a.Kind]!=rank[b.Kind]{return rank[a.Kind]-rank[b.Kind]}
		return strings.Compare(a.ID,b.ID)
	})
	var release int64
	err:=pgx.BeginFunc(ctx,s.pool,func(tx pgx.Tx)error{
		if _,err:=tx.Exec(ctx,"SELECT pg_advisory_xact_lock(hashtext('ai_registry_materialize_v1'))");err!=nil{return err}
		var current int64
		if err:=tx.QueryRow(ctx,"SELECT coalesce(draft_revision,0) FROM ai_registry_configuration_head WHERE singleton FOR UPDATE").Scan(&current);err!=nil{return err}
		if current!=expectedDraft{return airegistry.ErrConflict}
		for _,d:=range drafts{if err:=verifyMaterializedDraft(ctx,tx,d);err!=nil{return err}}
		for _,m:=range profiles{if err:=materializeManagedProfile(ctx,tx,m);err!=nil{return err}}
		for _,d:=range strategies{
			st:=d.Definition.Strategy
			if err:=ensureAIIdentity(ctx,tx,strategyAppend.createParent,
				"INSERT INTO ai_registry_strategy_versions(strategy_id,revision,binding,primary_profile_id,primary_profile_revision) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
				"SELECT EXISTS(SELECT 1 FROM ai_registry_strategy_versions WHERE strategy_id=$1 AND revision=$2 AND binding=$3 AND primary_profile_id=$4 AND primary_profile_revision=$5)",
				d.ID,d.Revision,st.Binding,st.Primary.ID,st.Primary.Revision);err!=nil{return err}
		}
		var err error
		release,err=createCandidateTx(ctx,tx,r)
		if err!=nil{return err}
		_,err=tx.Exec(ctx,"UPDATE ai_registry_configuration_head SET draft_revision=$1 WHERE singleton",release)
		return err
	})
	if err!=nil{return 0,mapErr(err)}
	return release,nil
}

// LoadManagedDefinition returns only explicitly materialized managed
// identities. It never resolves a current draft head in place of a pin.
func(s *AIRegistryReleaseStore) LoadManagedDefinition(ctx context.Context,id string)(AIManagedMaterialization,error){
	var out AIManagedMaterialization
	if !jobs.ValidProfileID(id){return out,jobs.ErrInvalidArgument}
	var p,m,c airegistry.Ref
	err:=s.pool.QueryRow(ctx,`SELECT profile_id,profile_revision,model_id,model_revision,connection_id,connection_revision,analysis_preprocessing
		FROM ai_registry_execution_definitions WHERE execution_profile_id=$1`,id).
		Scan(&p.ID,&p.Revision,&m.ID,&m.Revision,&c.ID,&c.Revision,&out.AnalysisPreprocessing)
	if err!=nil{return out,wrapNotFound(err,"managed execution definition")}
	load:=func(kind airegistry.Kind,ref airegistry.Ref)(airegistry.Draft,error){
		return readDraft(s.pool.QueryRow(ctx,"SELECT kind,id,revision,definition,created_at FROM ai_registry_draft_versions WHERE kind=$1 AND id=$2 AND revision=$3",kind,ref.ID,ref.Revision))
	}
	if out.Profile,err=load(airegistry.Profiles,p);err!=nil{return out,err}
	if out.Model,err=load(airegistry.Models,m);err!=nil{return out,err}
	if out.Connection,err=load(airegistry.Connections,c);err!=nil{return out,err}
	out.Execution,err=getProfile(ctx,s.pool,id)
	return out,err
}
