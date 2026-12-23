package aiwire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

type ManagedCredentialReader interface {
	airegistry.CredentialReader
	CredentialStatus(context.Context,airegistry.Ref)(airegistry.CredentialStatus,error)
}

type managedConnectionKey struct{
	Ref airegistry.Ref
	Generation int64
	Definition airegistry.ConnectionDraft
}

type ManagedRuntimeOptions struct{
	MaxClients int
	MaxWaiters int
	MaxConnectionsPerClient int
	IdleTTL,FailureTTL time.Duration
	// Deployment kill switch. The callback must be safe for concurrent use.
	Enabled func()bool
}

// ManagedRuntime loads exact materialized definitions and shares clients
// per connection revision and credential generation. It has no active
// configuration cache: old jobs use their persisted physical profile ID.
type ManagedRuntime struct{
	store *postgres.AIRegistryReleaseStore
	vectors *postgres.VectorStore
	credentials ManagedCredentialReader
	policy aiendpoint.Policy
	deps Deps
	options ManagedRuntimeOptions
	clients *ResourcePool[managedConnectionKey,*Conn]
}

func NewManagedRuntime(store *postgres.AIRegistryReleaseStore,vs *postgres.VectorStore,credentials ManagedCredentialReader,policy aiendpoint.Policy,deps Deps,o ManagedRuntimeOptions)(*ManagedRuntime,error){
	if store==nil||vs==nil||deps.Ledger==nil||deps.Recorder==nil||o.Enabled==nil||o.MaxConnectionsPerClient<1||o.MaxConnectionsPerClient>16{return nil,ErrRuntimePoolConfig}
	r:=&ManagedRuntime{store:store,vectors:vs,credentials:credentials,policy:policy,deps:deps,options:o}
	var err error
	r.clients,err=NewResourcePool(o.MaxClients,o.MaxWaiters,o.IdleTTL,o.FailureTTL,r.openConnection,func(c *Conn){c.Client.CloseIdleConnections()})
	if err!=nil{return nil,err}
	return r,nil
}

type managedAuthorizationKey struct{}
type managedAuthorization struct{
	key managedConnectionKey
	profile jobs.Profile
	allowFree bool
	authorize func(context.Context)error
	valid atomic.Bool
}

type ManagedLease struct{
	Runtime *Runtime
	key managedConnectionKey
	profile jobs.Profile
	allowFree bool
	lease *ResourceLease[managedConnectionKey,*Conn]
	released atomic.Bool
}

// Authorize establishes the operation-specific dispatch check. The caller
// must provide a fresh asset-transfer or query authorization check; no
// provider HTTP request is permitted with the original caller context.
// The returned cancel must be called before the lease is released.
func(l *ManagedLease) Authorize(ctx context.Context,check func(context.Context)error)(context.Context,func(),error){
	if l==nil||l.released.Load()||check==nil{return ctx,func(){},providers.ErrManagedDispatch}
	a:=&managedAuthorization{key:l.key,profile:l.profile,allowFree:l.allowFree,authorize:func(ctx context.Context)error{
		if l.released.Load(){return providers.ErrManagedDispatch}
		return check(ctx)
	}}
	a.valid.Store(true)
	return context.WithValue(ctx,managedAuthorizationKey{},a),func(){a.valid.Store(false)},nil
}

func(l *ManagedLease) Release(){
	if l!=nil&&l.released.CompareAndSwap(false,true){l.lease.Release()}
}

func(r *ManagedRuntime) openConnection(ctx context.Context,k managedConnectionKey)(*Conn,error){
	if !r.options.Enabled(){return nil,providers.ErrManagedDispatch}
	var key secrets.Secret
	if k.Definition.Auth=="api_key"{
		if r.credentials==nil{return nil,airegistry.ErrCredentialAuthority}
		var gen int64
		var err error
		key,gen,err=r.credentials.ResolveCredential(ctx,k.Ref)
		if err!=nil{return nil,err}
		if gen!=k.Generation{return nil,airegistry.ErrConflict}
	}
	ledger,err:=r.deps.Ledger(k.Definition.BudgetAccount)
	if err!=nil{return nil,err}
	// Only the native durable ledger can grant a managed dispatch permit.
	native,ok:=ledger.(interface{CapacityAccount()string})
	if !ok||native.CapacityAccount()!=k.Definition.BudgetAccount{return nil,providers.ErrManagedDispatch}
	gate,err:=budget.NewGate(ledger,budget.PhaseCampaign,r.deps.Log)
	if err!=nil{return nil,err}
	// The database remains the cross-process paid capacity authority.
	gate.WithPaidSlots(r.options.MaxConnectionsPerClient)
	m:=providers.ManagedConnection{Ref:k.Ref,Definition:k.Definition,
		Capabilities:[]providers.Capability{providers.CapVision,providers.CapEmbeddingText,providers.CapEmbeddingImage,providers.CapEmbeddingMixed,providers.CapRerankText}}
	check:=func(ctx context.Context)error{
		a,ok:=ctx.Value(managedAuthorizationKey{}).(*managedAuthorization)
		if !r.options.Enabled()||!ok||!a.valid.Load()||a.key!=k{return providers.ErrManagedDispatch}
		if _,err:=r.policy.Approve(k.Definition.BaseURL);err!=nil{return err}
		if k.Definition.Auth=="api_key"{
			if err:=r.credentials.CheckCredentialGeneration(ctx,k.Ref,k.Generation);err!=nil{return err}
		}
		if err:=a.authorize(ctx);err!=nil{return err}
		if !budget.ConsumeDispatchPermit(ctx,k.Definition.BudgetAccount,k.Ref.ID,a.profile.ID,a.profile.Model,a.allowFree){return providers.ErrManagedDispatch}
		return nil
	}
	client,err:=providers.NewManagedClient(m,r.policy,key,r.options.MaxConnectionsPerClient,false,check)
	if err!=nil{return nil,err}
	spec:=providers.ConnectionSpec{Connection:client.Connection(),Auth:providers.AuthMode(k.Definition.Auth),Billing:providers.Billing(k.Definition.Billing),BudgetAccount:k.Definition.BudgetAccount}
	return &Conn{Spec:spec,Client:client,Gate:gate,Recorder:r.deps.Recorder,Loopback:IsLoopbackURL(spec.BaseURL)},nil
}

// Acquire does not perform inference. It verifies the exact stored
// physical fingerprint and vector membership before constructing a live
// adapter, and rejects an unexpected capability instead of substituting.
func(r *ManagedRuntime) Acquire(ctx context.Context,executionID,binding string)(*ManagedLease,error){
	if !r.options.Enabled(){return nil,providers.ErrManagedDispatch}
	stored,err:=r.store.LoadManagedDefinition(ctx,executionID)
	if err!=nil{return nil,err}
	d:=ManagedDefinition{Profile:stored.Profile,Model:stored.Model,Connection:stored.Connection,AnalysisPreprocessing:stored.AnalysisPreprocessing}
	compiled,err:=CompileManagedProfile(d,r.policy)
	if err!=nil{return nil,err}
	if compiled.Profile.Fingerprint()!=stored.Execution.Fingerprint()||stored.Profile.Definition.Profile.Binding!=binding{return nil,airegistry.ErrIncompatible}
	if compiled.Space!=nil{
		sp,fp,err:=r.vectors.Space(ctx,compiled.Space.ID)
		if err!=nil{return nil,err}
		if fp!=sp.Fingerprint()||fp!=compiled.Space.Fingerprint(){return nil,airegistry.ErrIncompatible}
		m,err:=r.vectors.Member(ctx,sp.ID,executionID)
		if err!=nil{return nil,err}
		actual,want:=slices.Clone(m.Scopes),slices.Clone(compiled.Member.Scopes)
		slices.Sort(actual);slices.Sort(want)
		if m.Role!=compiled.Member.Role||!slices.Equal(actual,want){return nil,airegistry.ErrIncompatible}
	}
	def:=*d.Connection.Definition.Connection
	endpoint,err:=r.policy.Approve(def.BaseURL)
	if err!=nil{return nil,err}
	free:=def.Billing=="free"||budget.IsFree(stored.Execution.Model)
	if free&&!endpoint.AllowsFreeBilling(){return nil,airegistry.ErrNotAllowed}
	// No unknown price may silently become zero. The ledger permit also
	// enforces a strictly positive actual reservation for paid requests.
	if !free&&d.Profile.Definition.Profile.Prices==nil{return nil,airegistry.ErrNotAllowed}
	k:=managedConnectionKey{Ref:airegistry.Ref{ID:d.Connection.ID,Revision:d.Connection.Revision},Definition:def}
	if def.Auth=="api_key"{
		if r.credentials==nil{return nil,airegistry.ErrCredentialAuthority}
		status,err:=r.credentials.CredentialStatus(ctx,k.Ref)
		if err!=nil{return nil,err}
		if status.Revoked{return nil,airegistry.ErrCredentialRevoked}
		if !status.Configured||status.Generation<=0{return nil,airegistry.ErrCredentialMissing}
		k.Generation=status.Generation
	}
	lease,err:=r.clients.Acquire(ctx,k)
	if err!=nil{return nil,err}
	rt,err:=bindManagedProfile(d,r.policy,lease.Value)
	if err!=nil{lease.Release();return nil,err}
	if len(rt.Profiles())!=1||rt.Profiles()[0].Fingerprint()!=stored.Execution.Fingerprint(){
		lease.Release();return nil,airegistry.ErrIncompatible
	}
	return &ManagedLease{Runtime:rt,key:k,profile:stored.Execution,allowFree:free&&endpoint.AllowsFreeBilling(),lease:lease},nil
}

// SpaceForExecution is a local pinned-space lookup for downstream
// comparison selection; it does not initialize a provider client.
func(r *ManagedRuntime) SpaceForExecution(ctx context.Context,id string)(vectors.Space,error){
	stored,err:=r.store.LoadManagedDefinition(ctx,id)
	if err!=nil{return vectors.Space{},err}
	if stored.Execution.Capability!=jobs.CapabilityEmbedding{return vectors.Space{},airegistry.ErrIncompatible}
	compiled,err:=CompileManagedProfile(ManagedDefinition{Profile:stored.Profile,Model:stored.Model,Connection:stored.Connection,AnalysisPreprocessing:stored.AnalysisPreprocessing},r.policy)
	if err!=nil{return vectors.Space{},err}
	if compiled.Profile.Fingerprint()!=stored.Execution.Fingerprint()||compiled.Space==nil{return vectors.Space{},airegistry.ErrIncompatible}
	sp,fp,err:=r.vectors.Space(ctx,compiled.Space.ID)
	if err!=nil{return vectors.Space{},err}
	if fp!=sp.Fingerprint()||fp!=compiled.Space.Fingerprint(){return vectors.Space{},airegistry.ErrIncompatible}
	return sp,nil
}

func(r *ManagedRuntime) Stats()ResourcePoolStats{return r.clients.Stats()}
func(r *ManagedRuntime) Close(){r.clients.Close()}
func(r *ManagedRuntime) RunMaintenance(ctx context.Context)error{
	t:=time.NewTicker(min(r.options.IdleTTL,30*time.Second))
	defer t.Stop()
	for{select{case <-ctx.Done():return nil;case <-t.C:r.clients.EvictIdle()}}
}

// IsManagedExecutionID is only a namespace discriminator. The database
// must still prove that the physical ID is a materialized definition.
func IsManagedExecutionID(id string)bool{
	return len(id)==59&&id[:3]=="ai-"&&jobs.ValidProfileID(id)
}

func ManagedRuntimeFailure(err error)error{
	if errors.Is(err,context.Canceled)||errors.Is(err,context.DeadlineExceeded){return err}
	return fmt.Errorf("managed profile unavailable: %w",err)
}
