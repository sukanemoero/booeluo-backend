package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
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
	var connection, model map[string]any
	if err := json.Unmarshal(b.ConnectionRevision.Settings, &connection); err != nil { return err }
	if err := json.Unmarshal(b.ModelRevision.Settings, &model); err != nil { return err }
	// A cumulative native ledger cannot enforce a resettable daily allowance.
	if _, exists := connection["budget_usd_daily"]; exists {
		return errors.New("aiwire: daily Core budget policy is not implemented; configure an operator-owned cumulative account")
	}
	endpoint, err := policy.Approve(b.Endpoint)
	if err != nil { return err }
	if !b.HasAPIKey && !endpoint.AllowsUnauthenticated() {
		return errors.New("aiwire: provider endpoint requires an approved credential")
	}
	if b.HasAPIKey && !endpoint.TLS() {
		return errors.New("aiwire: provider credential requires HTTPS")
	}
	free := budget.IsFree(b.ModelCode)
	if free && (!endpoint.AllowsFreeBilling() || (b.Dialect == providers.DialectOpenRouter && !endpoint.AllowsUpstreams(b.Routing.Only))) {
		return errors.New("aiwire: free billing is not approved for this endpoint")
	}
	if !free {
		if err := validateCorePrice(b, model); err != nil { return err }
	}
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
		if _, err := policy.Approve(b.Endpoint); err != nil { return err }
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
	if !ok || b.Prices.Snapshot == "" || b.Prices.PromptPerM == "" {
		return errors.New("aiwire: paid inference requires a reviewed input price and provenance")
	}
	if currency, exists := pricing["currency"]; exists && currency != "USD" {
		return errors.New("aiwire: Core budget only accepts USD price snapshots")
	}
	switch b.Profile.Capability {
	case jobs.CapabilityVision, jobs.CapabilityDetection, jobs.CapabilityComparison:
		if b.Prices.CompletionPerM == "" { return errors.New("aiwire: paid generation requires an output price") }
	case jobs.CapabilityEmbedding:
		switch b.Role {
		case jobs.BindingEmbedding, jobs.BindingRegionEmbedding, jobs.BindingEnriched:
			if b.Prices.ImagePerM == "" { return errors.New("aiwire: paid image embedding requires an image price") }
		}
	}
	return nil
}
