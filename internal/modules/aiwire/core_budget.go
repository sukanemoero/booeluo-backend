package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

// CoreBudgetAccount is an operator-owned native ledger account, stable
// across all revisions of a Connection. Registry users cannot select a
// different account or create/reset a spending allowance. Provision it
// explicitly before admitting Core provider work.
func CoreBudgetAccount(connectionResourceID int64) string {
	return fmt.Sprintf("core-conn-%d", connectionResourceID)
}

// BindCoreBudget attaches the existing native budget authority and final
// single-use dispatch fence to a freshly resolved worker binding. It never
// provisions an account or changes any balance or limits.
func BindCoreBudget(ctx context.Context, b *ResolvedBinding, policy aiendpoint.DynamicPolicy, deps Deps) error {
	if b == nil || b.Client == nil || b.ConnectionRevision.ResourceID < 1 || deps.Ledger == nil || deps.Recorder == nil {
		return errors.New("aiwire: Core budget authority is unavailable")
	}
	free,err:=validateCoreBudgetPolicy(b,policy,b.HasAPIKey)
	if err!=nil{return err}
	account := CoreBudgetAccount(b.ConnectionRevision.ResourceID)
	ledger, err := deps.Ledger(account)
	if err != nil { return err }
	native, ok := ledger.(interface{ CapacityAccount() string })
	if !ok || native.CapacityAccount() != account {
		return errors.New("aiwire: native Core budget account required")
	}
	status, err := ledger.Status(ctx)
	if err != nil { return err }
	if !status.OK || status.TestLedger || status.Account != account || status.MaxConcurrentPaid < 1 {
		return errors.New("aiwire: operator budget account not ready")
	}
	gate, err := budget.NewGate(ledger, budget.PhaseCampaign, deps.Log)
	if err != nil { return err }
	// The durable ledger is the cross-process capacity authority. No
	// allowance is enlarged based on a user-controlled registry field.
	gate.WithPaidSlots(status.MaxConcurrentPaid)
	billing := budget.BillingEstimated
	if b.Dialect == providers.DialectOpenRouter { billing = budget.BillingReported }
	if free { billing = budget.BillingFree }
	check := func(ctx context.Context) error {
		if _, err := approveCoreBindingEndpoint(b, policy); err != nil { return err }
		if err := providerstep.CheckTransferAuthorization(ctx); err != nil { return err }
		if !budget.ConsumeDispatchPermit(ctx, account, b.Profile.Connection, b.Profile.ID, b.ModelCode, free) {
			return providers.ErrManagedDispatch
		}
		return nil
	}
	client, err := b.Client.WithCoreInferenceCheck(check)
	if err != nil { return err }
	b.Client = client
	b.Guard = providerstep.Guard{Gate: gate, Recorder: deps.Recorder, Connection: b.Profile.Connection, Dialect: string(b.Dialect), Billing: billing}
	return b.Guard.Validate()
}

func validateCorePrice(b *ResolvedBinding, model map[string]any) error {
	pricing, ok := model["pricing"].(map[string]any)
	if !ok || b.Prices.Snapshot == "" {
		return errors.New("aiwire: paid inference requires a reviewed price snapshot and provenance")
	}
	if currency, exists := pricing["currency"]; exists && currency != "USD" {
		return errors.New("aiwire: Core budget only accepts USD price snapshots")
	}
	switch b.Profile.Capability {
	case jobs.CapabilityRerank:
		if b.Prices.RequestUSD == "" && b.Prices.PromptPerM == "" {
			return errors.New("aiwire: paid rerank requires a request_usd or input_per_1m_usd price")
		}
	case jobs.CapabilityVision, jobs.CapabilityDetection, jobs.CapabilityComparison:
		if b.Prices.PromptPerM == "" || b.Prices.CompletionPerM == "" {
			return errors.New("aiwire: paid generation requires input and output prices")
		}
	case jobs.CapabilityEmbedding:
		if b.Prices.PromptPerM == "" {
			return errors.New("aiwire: paid embedding requires an input price")
		}
		switch b.Role {
		case jobs.BindingEmbedding, jobs.BindingRegionEmbedding, jobs.BindingEnriched:
			if b.Prices.ImagePerM == "" {
				return errors.New("aiwire: paid image embedding requires an image price")
			}
		}
	default:
		if b.Prices.PromptPerM == "" {
			return errors.New("aiwire: paid inference requires a reviewed input price and provenance")
		}
	}
	return nil
}

// CompileCoreApplyPlan shares the worker's actual adapter and policy checks,
// without resolving secrets or reserving money. The ledger and live ACL
// remain authoritative when a worker dispatches.
func CompileCoreApplyPlan(snap federation.StoredSnapshot,target string,policy aiendpoint.DynamicPolicy)(jobs.Plan,[]CoreMaterialization,error){
	plan,mats,err:=CompileCoreReprocessPlan(snap,target)
	if err!=nil{return jobs.Plan{},nil,err}
	for _,m:=range mats{
		b,err:=resolveSnapshotBinding(snap,m.Role,nil,nil,nil,true)
		if err!=nil{return jobs.Plan{},nil,err}
		if b.CredentialRef!=""&&b.CredentialVersion<1{return jobs.Plan{},nil,errors.New("aiwire: credential version must be pinned")}
		if _,err:=validateCoreBudgetPolicy(b,policy,b.CredentialRef!="");err!=nil{return jobs.Plan{},nil,err}
	}
	return plan,mats,nil
}

func validateCoreBudgetPolicy(b *ResolvedBinding,policy aiendpoint.DynamicPolicy,hasKey bool)(bool,error){
	var connection, model map[string]any
	if err := json.Unmarshal(b.ConnectionRevision.Settings, &connection); err != nil { return false, err }
	if err := json.Unmarshal(b.ModelRevision.Settings, &model); err != nil { return false, err }
	// A cumulative native ledger cannot enforce a resettable daily allowance.
	if _, exists := connection["budget_usd_daily"]; exists {
		return false, errors.New("aiwire: daily Core budget policy is not implemented; configure an operator-owned cumulative account")
	}
	endpoint, err := approveCoreBindingEndpoint(b, policy)
	if err != nil { return false, err }
	if !hasKey && !endpoint.AllowsUnauthenticated() {
		return false, errors.New("aiwire: provider endpoint requires an approved credential")
	}
	if hasKey && !endpoint.TLS() {
		return false, errors.New("aiwire: provider credential requires HTTPS")
	}
	localZeroCost := connection["protocol"] == "http-json" && !hasKey && endpoint.AllowsUnauthenticated()
	free := localZeroCost || budget.IsFree(b.ModelCode)
	if free && !localZeroCost && (!endpoint.AllowsFreeBilling() || (b.Dialect == providers.DialectOpenRouter && !endpoint.AllowsUpstreams(b.Routing.Only))) {
		return false, errors.New("aiwire: free billing is not approved for this endpoint")
	}
	if !free {
		if err := validateCorePrice(b, model); err != nil { return false, err }
	}
	return free,nil
}

func approveCoreBindingEndpoint(b *ResolvedBinding, policy aiendpoint.DynamicPolicy) (aiendpoint.Endpoint, error) {
	var settings map[string]any
	if err := json.Unmarshal(b.ConnectionRevision.Settings, &settings); err != nil {
		return aiendpoint.Endpoint{}, err
	}
	scope, _ := settings["endpoint_policy"].(string)
	return policy.ApproveScoped(b.Endpoint, scope)
}
