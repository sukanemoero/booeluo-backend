// Package providerstep holds what provider-backed step handlers (vision,
// real embedding, later rerank/comparison) share: the ports for verified
// preprocessing derivatives, the budget-guarded call, and the mapping of
// classified provider failures to worker failures.
package providerstep

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Derivative is a verified preprocessing artifact with its bytes.
type Derivative struct {
	Artifact content.Artifact
	Data     []byte
}

// Image converts the derivative to a provider image after re-verifying
// its digest and size against the artifact manifest.
func (d Derivative) Image() (provider.Image, error) {
	a := d.Artifact
	if int64(len(d.Data)) != a.Size || sha256.Sum256(d.Data) != a.SHA256 {
		return provider.Image{}, fmt.Errorf("%w: derivative bytes do not match the artifact manifest", jobs.ErrInputMismatch)
	}
	return provider.Image{MediaType: a.MediaType, Data: d.Data, SHA256: a.SHA256,
		Width: a.Transform.OutputWidth, Height: a.Transform.OutputHeight}, nil
}

// DerivativeSource returns the remote-model whole-image derivative of a
// verified stored revision (implemented by the upload security / image
// preprocessing team: long side <= 1536, EXIF orientation applied, no
// metadata). Errors: jobs.ErrNotFound when the derivative does not exist
// (yet), jobs.ErrInputMismatch when stored bytes do not match their
// digest, jobs.ErrInputInvalidated when the revision is no longer active.
type DerivativeSource interface {
	WholeImage(ctx context.Context, ref content.RevisionRef) (Derivative, error)
}

// Guard runs provider calls through the budget gate of the connection's
// budget account and records them.
type Guard struct {
	Gate       *budget.Gate
	Recorder   budget.Recorder
	Connection string
	Dialect    string
	// Billing is the connection's billing mode ("" = reported).
	Billing budget.Billing
}

// Validate checks the guard.
func (g Guard) Validate() error {
	if g.Gate == nil {
		return errors.New("providerstep: budget gate is required")
	}
	if g.Connection == "" || g.Dialect == "" {
		return errors.New("providerstep: connection and dialect are required")
	}
	return nil
}

// CallSpec describes one step attempt's provider call.
type CallSpec struct {
	Capability   jobs.Capability
	RequestClass string
	Profile      jobs.Profile
	Routing      any
	Upstream     string
	EstimatedUSD string
	InputDigest  [32]byte
	InputSummary map[string]any
	Purpose      string
	Price        string
	Bounds       string
	// LogicalID overrides the default job/step-derived logical ID for non-job
	// provider calls (e.g., synchronous Core Search query embedding and rerank).
	LogicalID    string
	Task         worker.Task
	// Transfer and AssetIDs identify all assets in this request. Managed
	// dispatch rechecks these at the actual HTTP boundary, after reservation.
	Transfer transfer.Checker
	AssetIDs []string
}

// Run executes call under the gate, bound to the task's job/step/lease.
// The logical ID is derived from the job step, so the ledger's
// per-logical-id cap bounds the attempts of one step across retries.
func (g Guard) Run(ctx context.Context, s CallSpec, call budget.Call) (budget.Settlement, error) {
	routing, _ := json.Marshal(s.Routing)
	summary := inputSummaryWithCompletionLimit(s.InputSummary, s.Profile.Params, s.RequestClass)
	t := s.Task
	logicalID := s.LogicalID
	if logicalID == "" {
		logicalID = budget.LogicalID(string(s.Capability), t.Job.ID, t.Step.ID)
	}
	rec := budget.RequestRecord{
		Capability: s.Capability, RequestClass: s.RequestClass, Connection: g.Connection, Dialect: g.Dialect,
		ProfileID: s.Profile.ID, Model: s.Profile.Model, Routing: routing,
		LogicalID:    logicalID,
		EstimatedUSD: s.EstimatedUSD, InputDigest: s.InputDigest, InputSummary: summary,
		JobID: t.Job.ID, StepID: t.Step.ID, Attempt: t.Lease.Attempt, FencingToken: t.Lease.FencingToken,
	}
	ctx = withTransferAuthorization(ctx, s.Transfer, s.AssetIDs)
	return g.Gate.Execute(ctx, g.Recorder, budget.Spec{Record: rec, Upstream: s.Upstream, Purpose: s.Purpose,
		PriceSnapshot: s.Price, Bounds: s.Bounds, Billing: g.Billing}, call)
}

// Failure maps an error of a guarded provider call to a worker failure
// with its class. Transient failures honor the provider's Retry-After.
// A canceled context is returned unchanged (the runtime classifies it).
func Failure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var wait *jobs.CapacityWait
	if errors.As(err, &wait) {
		return wait
	}
	pe, ok := provider.AsError(err)
	if !ok {
		return worker.Transient("provider_error", "provider call failed", err)
	}
	f := &worker.Failure{Failure: jobs.Failure{Category: pe.Class.Category(), Code: pe.Code, Message: jobs.SafeMessage(pe.Message), Class: pe.Class}, Err: err}
	if f.Category == jobs.CategoryTransient {
		f.RetryAfter = max(pe.RetryAfter, 0)
	}
	if err := f.Failure.Validate(); err != nil {
		return worker.Transient("provider_error", "provider call failed", pe)
	}
	return f
}

// DerivativeFailure maps derivative source errors.
func DerivativeFailure(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, jobs.ErrInputInvalidated):
		return err
	case errors.Is(err, jobs.ErrInputMismatch):
		return classified(jobs.ClassDataIntegrity, "derivative_mismatch", "derivative bytes do not match their manifest", err)
	case errors.Is(err, jobs.ErrNotFound):
		return worker.TransientAfter("derivative_unavailable", "preprocessing derivative is not available yet", 30*time.Second, err)
	case errors.Is(err, jobs.ErrInvalidArgument):
		return classified(jobs.ClassInvalidInput, "derivative_invalid", "preprocessing derivative is invalid", err)
	}
	return worker.Transient("derivative_unavailable", "preprocessing derivative could not be read", err)
}

func classified(c jobs.FailureClass, code, msg string, err error) error {
	return &worker.Failure{Failure: jobs.Failure{Category: c.Category(), Code: code, Message: msg, Class: c}, Err: err}
}

// Classified returns a worker failure of class c.
func Classified(c jobs.FailureClass, code, msg string, err error) error {
	return classified(c, code, msg, err)
}

// VerifyProfile checks that the registered profile has exactly the
// pinned definition.
func VerifyProfile(ctx context.Context, get func(context.Context, string) (jobs.Profile, error), want jobs.Profile) error {
	jobs.ReportPhase(ctx, jobs.PhaseProfileValidation)
	got, err := get(ctx, want.ID)
	if errors.Is(err, jobs.ErrNotFound) {
		return classified(jobs.ClassBlockedAuthPaymentConfig, "profile_not_found", "bound provider profile is not registered", err)
	}
	if err != nil {
		return worker.Transient("store_unavailable", "load profile failed", err)
	}
	if got.Fingerprint() != want.Fingerprint() {
		return classified(jobs.ClassBlockedAuthPaymentConfig, "profile_mismatch", "registered profile differs from the worker's pinned profile", nil)
	}
	return nil
}

// InputDigest hashes identities (never content).
func InputDigest(parts ...string) [32]byte {
	return jobs.RequestHash(append([]string{"provider_input.v1"}, parts...)...)
}

// CodeTransferNotApproved is the failure code of a step refused because
// an asset it would send has no external transfer approval.
const CodeTransferNotApproved = "transfer_not_approved"

// RequireTransfer checks, before any reservation or send, that every asset
// carries an active external transfer approval (transfer.Require). A
// refusal is a typed, non-retryable failure (blocked_auth_payment_config,
// code transfer_not_approved: owner action needed) and nothing is sent;
// a checker error is transient. A nil checker refuses.
func RequireTransfer(ctx context.Context, c transfer.Checker, assetIDs ...string) error {
	jobs.ReportPhase(ctx, jobs.PhaseTransferApproval)
	err := transfer.Require(ctx, c, assetIDs...)
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, transfer.ErrNotApproved):
		return classified(jobs.ClassBlockedAuthPaymentConfig, CodeTransferNotApproved,
			"the asset is not approved for external transfer; nothing was sent", err)
	}
	return worker.Transient("store_unavailable", "transfer approval check failed", err)
}
