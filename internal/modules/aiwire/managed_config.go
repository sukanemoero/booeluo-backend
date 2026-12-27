package aiwire

import (
	"fmt"
	"log/slog"
	"net/netip"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aicredentials"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// ManagedPolicy constructs the same deployment allowlist in every role.
// Neither offline validation nor construction of a lazy runtime dials it.
func ManagedPolicy(cfg config.APIAIManagementConfig)(aiendpoint.Policy,error){
	rules,err:=managedEndpointRules(cfg)
	if err!=nil{return aiendpoint.Policy{},err}
	policy,err:=aiendpoint.New(rules)
	if err!=nil{return aiendpoint.Policy{},fmt.Errorf("invalid managed AI destination policy")}
	return policy,nil
}

// CoreEndpointPolicy retains public HTTPS and uses exact deployment rules
// for private addresses and explicit free billing. It does not dial.
func CoreEndpointPolicy(cfg config.APIAIManagementConfig)(aiendpoint.DynamicPolicy,error){
	rules,err:=managedEndpointRules(cfg)
	if err!=nil{return aiendpoint.DynamicPolicy{},err}
	return aiendpoint.NewDynamic(aiendpoint.DynamicOptions{AllowPublicHTTPS:true,ApprovedPrivate:rules})
}

func managedEndpointRules(cfg config.APIAIManagementConfig)([]aiendpoint.Rule,error){
	if len(cfg.Destinations)>1024{return nil,fmt.Errorf("too many managed AI destinations")}
	rules:=make([]aiendpoint.Rule,0,len(cfg.Destinations))
	for _,d:=range cfg.Destinations{
		if len(d.PrivateIPs)>16{return nil,fmt.Errorf("too many managed AI private addresses")}
		r:=aiendpoint.Rule{BaseURL:d.BaseURL,Public:d.Public,AllowUnauthenticated:d.AllowUnauthenticated,AllowedUpstreams:d.AllowedUpstreams,AllowFreeBilling:d.AllowFreeBilling}
		for _,raw:=range d.PrivateIPs{
			ip,err:=netip.ParseAddr(raw)
			if err!=nil{return nil,fmt.Errorf("invalid managed AI private address")}
			r.PrivateIPs=append(r.PrivateIPs,ip)
		}
		rules=append(rules,r)
	}
	return rules,nil
}

func ManagedAccounts(cfg config.ManagedProvidersConfig)(map[string]budget.AccountSpec,error){
	if len(cfg.BudgetAccounts)>128{return nil,fmt.Errorf("too many managed budget accounts")}
	out:=make(map[string]budget.AccountSpec,len(cfg.BudgetAccounts))
	for id,b:=range cfg.BudgetAccounts{
		a:=(budget.AccountSpec{CapUSD:b.CapUSD,MaxAttempts:b.MaxAttempts,MaxLogicalAttempts:b.MaxLogicalAttempts,MaxConcurrentPaid:b.MaxConcurrentPaid}).WithDefaults()
		if !budget.ValidAccountID(id)||a.Validate()!=nil{return nil,fmt.Errorf("invalid managed budget account configuration")}
		out[id]=a
	}
	return out,nil
}

// CheckManagedRoutes prevents a single role from consuming managed steps
// on a different broker from the one it has actually opened. Check every
// hosted capability, even when the initial registry has no profiles.
func CheckManagedRoutes(cfg *config.Config)error{
	if !cfg.Providers.Managed.Enabled{return nil}
	plan,err:=cfg.RoutePlan()
	if err!=nil{return err}
	for _,group:=range [][]string{
		{jobs.P2VisionStep,jobs.P2RegionDetectStep,jobs.P2CompareSelectStep,jobs.P2ContentRatingStep,"compare_pair"},
		{jobs.P0EmbeddingStep,jobs.P2EmbedImageStep,"index",jobs.P2EmbedSemanticStep,jobs.P2EmbedAffectiveStep,jobs.P2EmbedSubjectStep,jobs.P2EmbedRegionStep,jobs.P2EmbedEnrichedStep},
	}{
		backend:=plan.BackendFor(group[0])
		for _,step:=range group[1:]{if plan.BackendFor(step)!=backend{return fmt.Errorf("managed AI step %s must share backend %q",step,backend)}}
	}
	return nil
}

// OpenManaged is lazy and role-local; empty registry startup is valid.
// The optional master key is loaded only by API/worker execution roles.
func OpenManaged(pc config.ProvidersConfig,pool *pgxpool.Pool,log *slog.Logger)(*ManagedRuntime,error){
	if !pc.Managed.Enabled||!pc.IsEnabled(){return nil,nil}
	policy,err:=ManagedPolicy(pc.Managed.APIAIManagementConfig)
	if err!=nil{return nil,err}
	var reader ManagedCredentialReader
	if pc.Managed.CredentialKeyFile!=""{
		cipher,err:=aicredentials.Load(pc.Managed.CredentialKeyFile)
		if err!=nil{return nil,fmt.Errorf("managed AI credential authority key unavailable: providers.managed.credential_key_file (BOOELUO_PROVIDERS_MANAGED_CREDENTIAL_KEY_FILE) must be a readable file holding one base64-encoded 32-byte key")}
		reader=postgres.NewAICredentialStore(pool,cipher)
	}
	return NewManagedRuntime(postgres.NewAIRegistryReleaseStore(pool),postgres.NewVectorStore(pool),reader,policy,PostgresDeps(pool,log),ManagedRuntimeOptions{
		MaxClients:16,MaxWaiters:32,MaxConnectionsPerClient:2,IdleTTL:5*time.Minute,FailureTTL:10*time.Second,
		Enabled:pc.IsEnabled,
	})
}
