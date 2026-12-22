package aimanager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aicredentials"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

// LegacyImportPlan is a credential-free, deterministic review of the
// translation. Source paths and secret references never appear in JSON.
type LegacyImportPlan struct {
	Version string `json:"version"`
	ReviewID string `json:"review_id"`
	Drafts []airegistry.Draft `json:"drafts"`
	Candidate airegistry.ConfigurationEdit `json:"candidate"`
	BudgetAccounts []LegacyImportAccount `json:"budget_accounts"`
	Warnings []string `json:"warnings"`
	ProviderRequests int `json:"provider_requests"`
	RuntimeVerified bool `json:"runtime_verified"`
	sources map[string]providers.ConnectionSpec
	accounts map[string]budget.AccountSpec
}

type LegacyImportAccount struct {
	ID string `json:"id"`
	CapUSD string `json:"cap_usd"`
	MaxAttempts int `json:"max_attempts"`
	MaxLogicalAttempts int `json:"max_logical_attempts"`
	MaxConcurrentPaid int `json:"max_concurrent_paid"`
	HasOpeningBalance bool `json:"has_opening_balance"`
}

type legacyProfile struct {
	binding, connection, model string
	draft airegistry.ProfileDraft
}

func importID(prefix string, v any) string {
	raw, err := json.Marshal(v)
	if err != nil { return "" }
	sum := sha256.Sum256(raw)
	return prefix + hex.EncodeToString(sum[:16])
}

func importRef(id string) airegistry.Ref { return airegistry.Ref{ID: id, Revision: 1} }

func importPrices(p providers.Prices) *airegistry.PriceDraft {
	if p == (providers.Prices{}) { return nil }
	return &airegistry.PriceDraft{PromptPerM:p.PromptPerM, CompletionPerM:p.CompletionPerM, ImagePerM:p.ImagePerM, RequestUSD:p.RequestUSD, Snapshot:p.Snapshot}
}

func importAdapter(route providers.Routing, o airegistry.AdapterOptions) *airegistry.AdapterOptions {
	o.ZDR = route.ZDR != nil && *route.ZDR
	if o == (airegistry.AdapterOptions{}) { return nil }
	return &o
}

func importChat(binding, connection string, c providers.ChatJSONConfig, o airegistry.AdapterOptions) legacyProfile {
	o.ReasoningEffort, o.MaxLongSide, o.MaxImageBytes = c.ReasoningEffort, c.MaxLongSide, c.MaxImageBytes
	return legacyProfile{binding:binding, connection:connection, model:c.Model,
		draft:airegistry.ProfileDraft{Binding:binding, RoutingOnly:c.Routing.Only, Prices:importPrices(c.Prices),
			MaxOutputTokens:c.MaxTokens, Temperature:&c.Temperature, Adapter:importAdapter(c.Routing,o)}}
}

func importEmbedding(binding, connection string, c providers.EmbeddingConfig) legacyProfile {
	return legacyProfile{binding:binding, connection:connection, model:c.Model,
		draft:airegistry.ProfileDraft{Binding:binding, Dimensions:c.Dimensions, RoutingOnly:c.Routing.Only,
			Prices:importPrices(c.Prices), Adapter:importAdapter(c.Routing,airegistry.AdapterOptions{
				InputType:c.InputType, MaxLongSide:c.MaxLongSide, MaxImageBytes:c.MaxImageBytes})}}
}

// PlanLegacyImport uses the actual strict v2 loader and offline catalog.
// No DB writes, credential reads, budget reservations or provider calls.
func PlanLegacyImport(reg *providers.Registry, policy aiendpoint.Policy) (*LegacyImportPlan,error) {
	if reg == nil || reg.Version != providers.RegistryVersion { return nil,errors.New("import requires version: 2 provider YAML; unversioned campaign ledgers are not supported") }
	rt,err:=aiwire.Catalog(reg)
	if err!=nil{return nil,fmt.Errorf("legacy catalog is invalid: %w",err)}
	plan:=&LegacyImportPlan{Version:"legacy-import.v1", Drafts:[]airegistry.Draft{}, BudgetAccounts:[]LegacyImportAccount{},
		Warnings:[]string{
			"New managed execution identities and vector spaces: historical vectors/jobs remain unchanged; embeddings must be regenerated in the new spaces.",
			"OpenRouter routing enforces require_parameters=true and data_collection=deny; requested upstreams and ZDR=true are preserved.",
			"Upstream model revision is unpinned (as in YAML); no provider availability has been verified.",
			"Import first creates a candidate. Default operator apply validates and publishes only the initial release; draft-only mode is available. No provider inference is verified.",
		},
		Candidate:airegistry.ConfigurationEdit{Profiles:[]airegistry.ConfigurationProfile{},Strategies:[]airegistry.Ref{},Bindings:[]airegistry.ConfigurationBinding{}},
		sources:map[string]providers.ConnectionSpec{},accounts:map[string]budget.AccountSpec{}}
	if reg.AnalysisPreprocessing!=content.AnalysisConditionalV2 {
		plan.Warnings=append(plan.Warnings,"Legacy preprocessing differs: imported candidates use conditional-v2, not the original execution contract.")
	}
	var profiles []legacyProfile
	if v:=rt.Vision;v!=nil {
		c:=v.Config
		if c.AnalysisVersion!=providers.VisionAnalysisV3{return nil,errors.New("import requires Vision analysis_version v3; older vision contracts cannot be silently translated")}
		profiles=append(profiles,importChat("vision",reg.Profiles.Vision.Connection,
			providers.ChatJSONConfig{Model:c.Model,Routing:c.Routing,MaxTokens:c.MaxTokens,Temperature:c.Temperature,
				ReasoningEffort:c.ReasoningEffort,MaxLongSide:c.MaxLongSide,MaxImageBytes:c.MaxImageBytes,Prices:c.Prices},
			airegistry.AdapterOptions{VisionValidationPolicy:c.ValidationPolicy,VisionOutputPolicy:c.OutputPolicy,VisionContentRating:c.ContentRating,
				VisionCompletionCap:c.CompletionCap,VisionProviderMaxTokens:c.ProviderMaxTokens,VisionProviderContextTokens:c.ProviderContextTokens}))
	}
	if v:=rt.ContentRating;v!=nil{profiles=append(profiles,importChat("content_rating",reg.Profiles.ContentRating.Connection,v.Config,airegistry.AdapterOptions{RatingDetailContract:reg.Profiles.ContentRating.DetailContract}))}
	if v:=reg.Profiles.Regions;v!=nil{profiles=append(profiles,importChat("regions",v.Connection,v.ChatJSONConfig,airegistry.AdapterOptions{MaxRegions:v.MaxRegions}))}
	if v:=reg.Profiles.Compare;v!=nil{profiles=append(profiles,importChat("compare",v.Connection,v.ChatJSONConfig,airegistry.AdapterOptions{}))}
	if v:=reg.Profiles.Embedding;v!=nil{profiles=append(profiles,importEmbedding("embedding",v.Connection,v.EmbeddingConfig))}
	for _,v:=range reg.Representations{
		binding:=v.Name
		if binding=="region"{binding="region_embedding"}
		profiles=append(profiles,importEmbedding(binding,v.Connection,v.Config))
	}
	if v:=reg.Profiles.Rerank;v!=nil{
		profiles=append(profiles,legacyProfile{binding:"rerank",connection:v.Connection,model:v.Model,draft:airegistry.ProfileDraft{
			Binding:"rerank",RoutingOnly:v.Routing.Only,Prices:importPrices(v.Prices),TopN:10,Adapter:importAdapter(v.Routing,airegistry.AdapterOptions{})}})
		plan.Warnings=append(plan.Warnings,"Rerank uses a managed top_n default of 10; review this parameter.")
	}
	if len(profiles)==0||len(profiles)>11{return nil,airegistry.ErrInvalidDraft}
	sort.Slice(profiles,func(i,j int)bool{return profiles[i].binding<profiles[j].binding})
	conns:=map[string]airegistry.Draft{}
	models:=map[string]airegistry.Draft{}
	modelBindings:=map[string][]string{}
	modelKey:=func(p legacyProfile)string{return p.connection+"\x00"+p.model}
	for _,p:=range profiles{modelBindings[modelKey(p)]=append(modelBindings[modelKey(p)],p.binding)}
	for _,p:=range profiles{
		if _,ok:=conns[p.connection];ok{continue}
		s,ok:=reg.Connection(p.connection);if !ok{return nil,airegistry.ErrInvalidDraft}
		// Managed dispatch deliberately has fixed paths and transport security.
		// Do not silently discard custom paths, TLS identity, headers or proxy.
		if len(s.Headers)!=0||s.TLS!=(providers.TLSConfig{})||s.ProxyURL!=""||
			(s.Paths.Chat!=""&&s.Paths.Chat!="chat/completions")||
			(s.Paths.Embeddings!=""&&s.Paths.Embeddings!="embeddings")||
			(s.Paths.Rerank!=""&&s.Paths.Rerank!="rerank"){
			return nil,fmt.Errorf("connection %s uses transport settings unsupported by managed dispatch",p.connection)
		}
		if s.ConnectTimeout%time.Millisecond!=0||s.RequestTimeout%time.Millisecond!=0{return nil,fmt.Errorf("connection %s has sub-millisecond timeouts",p.connection)}
		endpoint,err:=policy.Approve(s.BaseURL)
		if err!=nil{return nil,fmt.Errorf("connection %s: endpoint_not_allowed",p.connection)}
		def:=airegistry.Definition{Connection:&airegistry.ConnectionDraft{
			Dialect:string(s.Dialect),Target:s.Target,BaseURL:endpoint.BaseURL(),Auth:string(s.Auth),Billing:string(s.Billing),
			BudgetAccount:s.BudgetAccount,ConnectTimeoutMS:s.ConnectTimeout.Milliseconds(),RequestTimeoutMS:s.RequestTimeout.Milliseconds(),
			MaxRequestBytes:s.MaxRequestBytes,MaxResponseBytes:s.MaxResponseBytes}}
		if err:=def.Validate(airegistry.Connections);err!=nil{return nil,fmt.Errorf("connection %s: %w",p.connection,err)}
		id:=importID("import-conn-",struct{Name string;Definition airegistry.Definition}{p.connection,def})
		if id==""{return nil,airegistry.ErrInvalidDraft}
		if s.Auth==providers.AuthAPIKey&&s.APIKeyEnv!=""{return nil,fmt.Errorf("connection %s: api_key_env import is unsupported; use a dedicated key file",p.connection)}
		d:=airegistry.Draft{Kind:airegistry.Connections,ID:id,Revision:1,Definition:def}
		conns[p.connection]=d;plan.sources[id]=s
		plan.Drafts=append(plan.Drafts,d)
		spec,ok:=reg.Budget.Accounts[s.BudgetAccount];if !ok{return nil,airegistry.ErrInvalidDraft}
		plan.accounts[s.BudgetAccount]=spec
	}
	for _,p:=range profiles{
		conn:=conns[p.connection]
		for _,cap:=range providers.ManagedCapabilities(p.binding){
			if !plan.sources[conn.ID].Supports(cap){return nil,fmt.Errorf("%s: source connection does not declare required capability",p.binding)}
		}
		if _,ok:=models[modelKey(p)];ok{continue}
		bindings:=modelBindings[modelKey(p)]
		slices.Sort(bindings)
		def:=airegistry.Definition{Model:&airegistry.ModelDraft{Connection:importRef(conn.ID),Name:p.model,UpstreamRevision:"unpinned",Bindings:bindings}}
		id:=importID("import-model-",def)
		if id==""{return nil,airegistry.ErrInvalidDraft}
		d:=airegistry.Draft{Kind:airegistry.Models,ID:id,Revision:1,Definition:def}
		models[modelKey(p)]=d;plan.Drafts=append(plan.Drafts,d)
	}
	for _,p:=range profiles{
		conn,model:=conns[p.connection],models[modelKey(p)]
		p.draft.Model=importRef(model.ID)
		if p.draft.Dimensions>0{p.draft.Space=importID("import-space-"+p.binding+"-",p.draft)}
		def:=airegistry.Definition{Profile:&p.draft}
		id:=importID("import-"+p.binding+"-",def)
		if id==""{return nil,airegistry.ErrInvalidDraft}
		d:=airegistry.Draft{Kind:airegistry.Profiles,ID:id,Revision:1,Definition:def}
		compiled,err:=aiwire.CompileManagedProfile(aiwire.ManagedDefinition{Profile:d,Model:model,Connection:conn,AnalysisPreprocessing:content.AnalysisConditionalV2},policy)
		if err!=nil{return nil,fmt.Errorf("%s: managed adapter cannot compile: %w",p.binding,err)}
		ep,err:=policy.Approve(conn.Definition.Connection.BaseURL);if err!=nil{return nil,err}
		free:=conn.Definition.Connection.Billing=="free"||budget.IsFree(compiled.Profile.Model)
		if free&&!ep.AllowsFreeBilling(){plan.Warnings=append(plan.Warnings,p.binding+": free billing is blocked by deployment policy; runtime will refuse dispatch.")}
		if !free&&p.draft.Prices==nil{plan.Warnings=append(plan.Warnings,p.binding+": no reviewed price; runtime will refuse paid dispatch.")}
		ref:=importRef(id)
		plan.Drafts=append(plan.Drafts,d)
		plan.Candidate.Profiles=append(plan.Candidate.Profiles,airegistry.ConfigurationProfile{Profile:ref,Priority:100})
		plan.Candidate.Bindings=append(plan.Candidate.Bindings,airegistry.ConfigurationBinding{Binding:p.binding,DefaultProfile:&ref})
	}
	ids:=make([]string,0,len(plan.accounts))
	for id:=range plan.accounts{ids=append(ids,id)}
	sort.Strings(ids)
	for _,id:=range ids{
		s:=plan.accounts[id].WithDefaults()
		plan.BudgetAccounts=append(plan.BudgetAccounts,LegacyImportAccount{ID:id,CapUSD:s.CapUSD,MaxAttempts:s.MaxAttempts,
			MaxLogicalAttempts:s.MaxLogicalAttempts,MaxConcurrentPaid:s.MaxConcurrentPaid,HasOpeningBalance:s.Opening!=nil})
	}
	// Bind review to typed definitions and budget specs (including opening
	// balances), never secret values. DB state is not part of the fingerprint,
	// so an interrupted identical import can be resumed.
	plan.ReviewID=importID("review-",struct{Plan *LegacyImportPlan;Accounts map[string]budget.AccountSpec}{plan,plan.accounts})
	if plan.ReviewID==""{return nil,airegistry.ErrInvalidDraft}
	return plan,nil
}

type LegacyImportState struct {
	CandidateRevision int64 `json:"candidate_revision"`
	ActiveRevision int64 `json:"active_revision"`
	AlreadyPublished bool `json:"already_published"`
	Publication *airegistry.Publication `json:"publication,omitempty"`
	Warnings []string `json:"warnings"`
	AlreadyImported bool `json:"already_imported"`
	BudgetAccounts map[string]string `json:"budget_account_status"`
	ProviderRequests int `json:"provider_requests"`
	RuntimeVerified bool `json:"runtime_verified"`
}

func sameImportCandidate(current airegistry.Configuration,edit airegistry.ConfigurationEdit)bool{
	return slices.Equal(current.Profiles,edit.Profiles)&&slices.Equal(current.Strategies,edit.Strategies)&&reflect.DeepEqual(current.Bindings,edit.Bindings)
}

// InspectLegacyImport reads the candidate and account state. An existing
// different candidate is not an invitation to replace it.
func InspectLegacyImport(ctx context.Context,pool *pgxpool.Pool,plan *LegacyImportPlan)(LegacyImportState,error){
	store:=postgres.NewAIRegistryReleaseStore(pool)
	current,err:=store.DraftConfiguration(ctx);if err!=nil{return LegacyImportState{},err}
	active,err:=store.ActiveConfiguration(ctx);if err!=nil{return LegacyImportState{},err}
	state:=LegacyImportState{CandidateRevision:current.Revision,ActiveRevision:active.Configuration.Revision,AlreadyImported:current.Revision>0&&sameImportCandidate(current,plan.Candidate),AlreadyPublished:active.Configuration.Revision>0&&sameImportCandidate(active.Configuration,plan.Candidate),Warnings:plan.Warnings,BudgetAccounts:map[string]string{}}
	for _,a:=range plan.BudgetAccounts{
		same,err:=postgres.BudgetAccountMatches(ctx,pool,a.ID,plan.accounts[a.ID])
		switch{
		case errors.Is(err,jobs.ErrNotFound):state.BudgetAccounts[a.ID]="create_only"
		case err!=nil:return state,err
		case same:state.BudgetAccounts[a.ID]="preserve_existing"
		default:state.BudgetAccounts[a.ID]="preserve_existing_limits_differ_from_yaml"
		}
	}
	return state,nil
}

func legacyImportKey(s providers.ConnectionSpec,dir string)(secrets.Secret,error){
	if s.APIKeyEnv!=""{return secrets.Secret{},errors.New("api_key_env import is unsupported; use a dedicated legacy key file")}
	name:=filepath.Base(s.APIKeyFile)
	if !filepath.IsAbs(dir)||filepath.Dir(filepath.Clean(s.APIKeyFile))!=filepath.Clean(dir)||name=="."||name==".."{
		return secrets.Secret{},errors.New("legacy credential must be a single file in the dedicated import secrets directory")
	}
	raw,err:=secrets.ReadDirKey(dir,name,secrets.MaxLineBytes+2)
	if err!=nil{return secrets.Secret{},errors.New("legacy credential file is unavailable")}
	defer clear(raw)
	value,err:=secrets.Normalize(raw,secrets.ModeLine)
	if err!=nil||len(value)>secrets.MaxLineBytes{return secrets.Secret{},airegistry.ErrCredentialInvalid}
	for i:=0;i<len(value);i++{if value[i]<0x21||value[i]>0x7e{return secrets.Secret{},airegistry.ErrCredentialInvalid}}
	return secrets.New(value),nil
}

// CheckLegacyImportCredentials validates the actual mounted authority and legacy
// secret files without provisioning, changing the registry, or contacting a provider.
// Used only for explicitly requested initial-import preflight, never normal startup.
func CheckLegacyImportCredentials(plan *LegacyImportPlan,keyFile,secretsDir string)error{
	checked:=false
	for _,d:=range plan.Drafts{
		if d.Kind!=airegistry.Connections||d.Definition.Connection.Auth!="api_key"{continue}
		if !checked{
			if keyFile==""{return fmt.Errorf("%w: configure BOOELUO_AI_MASTER_KEY_FILE; restore the original key for existing credentials",airegistry.ErrCredentialAuthority)}
			if _,err:=aicredentials.Load(keyFile);err!=nil{return fmt.Errorf("%w: check master key format, container readability and SELinux labels; never replace an existing key",airegistry.ErrCredentialAuthority)}
			checked=true
		}
		if _,err:=legacyImportKey(plan.sources[d.ID],secretsDir);err!=nil{return fmt.Errorf("connection %s: %w",d.ID,err)}
	}
	return nil
}

// ApplyLegacyImport uses the normal audited create/CAS ports. No UPDATE of
// existing definitions/credentials, no automatic publication. Resources
// are individually committed; after interruption the same review can resume.
func ApplyLegacyImport(ctx context.Context,pool *pgxpool.Pool,policy aiendpoint.Policy,plan *LegacyImportPlan,review,keyFile,secretsDir string)(LegacyImportState,error){
	if review==""||review!=plan.ReviewID{return LegacyImportState{},errors.New("review ID does not match this import; run ai-import-preview")}
	state,err:=InspectLegacyImport(ctx,pool,plan);if err!=nil{return state,err}
	if state.AlreadyPublished{return state,nil}
	if state.ActiveRevision!=0{return state,errors.New("an existing active release differs from this import; use normal registry management")}
	if state.AlreadyImported{return state,nil}
	if state.CandidateRevision!=0{return state,errors.New("existing candidate differs from import; refusing to replace it")}
	drafts:=NewDrafts(postgres.NewAIRegistryDraftStore(pool),policy)
	configs:=NewConfigurations(postgres.NewAIRegistryReleaseStore(pool),drafts)
	mutation:=airegistry.Mutation{Actor:"operator:legacy-import",RequestID:plan.ReviewID}
	existing:=map[string]bool{}
	var credentialStore *Credentials
	keys:=map[string]secrets.Secret{}
	// Preflight all existing drafts and all needed credentials before writing.
	for _,d:=range plan.Drafts{
		got,err:=drafts.GetDraft(ctx,d.Kind,d.ID,0)
		if err==nil{
			a,aErr:=json.Marshal(got.Definition);b,bErr:=json.Marshal(d.Definition)
			if got.Revision!=1||aErr!=nil||bErr!=nil||string(a)!=string(b){return state,fmt.Errorf("%s/%s conflicts with existing head",d.Kind,d.ID)}
			existing[string(d.Kind)+"/"+d.ID]=true
		}else if !errors.Is(err,airegistry.ErrDraftNotFound){return state,err}
		if d.Kind!=airegistry.Connections||d.Definition.Connection.Auth!="api_key"{continue}
		if credentialStore==nil{
			cipher,err:=aicredentials.Load(keyFile);if err!=nil{return state,airegistry.ErrCredentialAuthority}
			credentialStore=NewCredentials(postgres.NewAICredentialStore(pool,cipher),drafts)
		}
		if err==nil{
			status,err:=credentialStore.CredentialStatus(ctx,importRef(d.ID));if err!=nil{return state,err}
			if status.Revoked{return state,airegistry.ErrCredentialRevoked}
			if status.Configured{continue}
			if status.Generation!=0{return state,airegistry.ErrConflict}
		}
		key,err:=legacyImportKey(plan.sources[d.ID],secretsDir)
		if err!=nil{return state,fmt.Errorf("connection %s: %w",d.ID,err)}
		keys[d.ID]=key
	}
	for _,a:=range plan.BudgetAccounts{
		if _,err:=postgres.EnsureImportedBudgetAccount(ctx,pool,a.ID,plan.accounts[a.ID]);err!=nil{return state,fmt.Errorf("budget account %s: %w",a.ID,err)}
	}
	for _,d:=range plan.Drafts{
		if !existing[string(d.Kind)+"/"+d.ID]{
			saved,err:=drafts.SaveDraft(ctx,d.Kind,d.ID,0,d.Definition,mutation);if err!=nil{return state,err}
			if saved.Revision!=1{return state,airegistry.ErrConflict}
		}
		if d.Kind==airegistry.Connections{
			if key,ok:=keys[d.ID];ok{
				if _,err:=credentialStore.SetCredential(ctx,importRef(d.ID),0,key,mutation);err!=nil{return state,err}
				delete(keys,d.ID)
			}
		}
	}
	cfg,err:=configs.SaveConfiguration(ctx,plan.Candidate,false,mutation.Actor);if err!=nil{return state,err}
	state.CandidateRevision=cfg.Revision
	return state,nil
}


// PublishLegacyImport completes only the initial release. It is not an
// arbitrary candidate publisher: a different candidate or active release,
// changed draft head, missing/revoked credential or changed policy fails.
// The normal transactional publication CAS remains the final authority.
func PublishLegacyImport(ctx context.Context,pool *pgxpool.Pool,policy aiendpoint.Policy,plan *LegacyImportPlan,state LegacyImportState,keyFile string)(LegacyImportState,error){
	store:=postgres.NewAIRegistryReleaseStore(pool)
	active,err:=store.ActiveConfiguration(ctx)
	if err!=nil{return state,err}
	state.ActiveRevision=active.Configuration.Revision
	if state.ActiveRevision>0{
		if !sameImportCandidate(active.Configuration,plan.Candidate){return state,errors.New("existing active release differs; refusing automatic replacement")}
		state.AlreadyPublished=true
		return state,nil
	}
	current,err:=store.DraftConfiguration(ctx)
	if err!=nil{return state,err}
	if current.Revision<=0||current.Revision!=state.CandidateRevision||!sameImportCandidate(current,plan.Candidate){
		return state,airegistry.ErrConflict
	}
	drafts:=NewDrafts(postgres.NewAIRegistryDraftStore(pool),policy)
	var credentials *postgres.AICredentialStore
	for _,d:=range plan.Drafts{
		head,err:=drafts.GetDraft(ctx,d.Kind,d.ID,0)
		if err!=nil{return state,err}
		a,aErr:=json.Marshal(head.Definition);b,bErr:=json.Marshal(d.Definition)
		if head.Revision!=d.Revision||aErr!=nil||bErr!=nil||string(a)!=string(b){return state,airegistry.ErrConflict}
		if d.Kind!=airegistry.Connections||d.Definition.Connection.Auth!="api_key"{continue}
		if credentials==nil{
			cipher,err:=aicredentials.Load(keyFile)
			if err!=nil{return state,airegistry.ErrCredentialAuthority}
			credentials=postgres.NewAICredentialStore(pool,cipher)
		}
		// Confirm that the imported ciphertext can be opened by this
		// authority, without emitting the secret or contacting a provider.
		if _,_,err:=credentials.ResolveCredential(ctx,importRef(d.ID));err!=nil{return state,err}
	}
	configs:=NewConfigurations(store,drafts)
	configs.EnablePublication(true)
	validation,err:=configs.ValidateConfiguration(ctx,current.Revision)
	if err!=nil{return state,err}
	if !validation.Valid{return state,airegistry.ErrIncompatible}
	// Only the explicit no-runtime error guarantees that publication did
	// not happen. Never retry transport/DB errors with an unknown outcome.
	waitCtx,cancel:=context.WithTimeout(ctx,60*time.Second)
	defer cancel()
	for{
		pub,err:=configs.PublishConfiguration(waitCtx,airegistry.PublicationRequest{
			SourceRevision:current.Revision,ExpectedActiveRevision:0},false,"operator:legacy-import")
		if err==nil{
			state.ActiveRevision=pub.Revision
			state.Publication=&pub
			return state,nil
		}
		if !errors.Is(err,airegistry.ErrRuntimeUnavailable){return state,err}
		select{
		case <-waitCtx.Done():return state,airegistry.ErrRuntimeUnavailable
		case <-time.After(time.Second):
		}
	}
}
