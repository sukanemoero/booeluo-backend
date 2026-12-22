package aiwire

import (
	"context"
	"errors"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// ManagedStep is the worker-side dispatcher for one provider-backed
// capability. Existing handlers still perform derivative verification,
// budget accounting, result validation and fenced commits. Managed
// dispatch additionally rechecks the actual request's transfer approval.
type ManagedStep struct {
	Name string
	Binding string
	Runtime *ManagedRuntime
	Legacy worker.Handler
	Build func(*Runtime)(worker.Handler,error)
}

func (h *ManagedStep) Step() string {return h.Name}

func (h *ManagedStep) Handle(ctx context.Context,t worker.Task)(worker.Commit,error){
	if !IsManagedExecutionID(t.Step.ProfileID) {
		if h.Legacy==nil||h.Legacy.Step()!=h.Name {
			return nil,providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig,"profile_unsupported","no handler for the pinned legacy profile",nil)
		}
		return h.Legacy.Handle(ctx,t)
	}
	if h.Runtime==nil||h.Build==nil||t.Step.Name!=h.Name {
		return nil,providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig,"profile_unsupported","managed execution is not configured for this step",nil)
	}
	l,err:=h.Runtime.Acquire(ctx,t.Step.ProfileID,h.Binding)
	if err!=nil{return nil,managedStepFailure(ctx,err)}
	defer l.Release()
	handler,err:=h.Build(l.Runtime)
	if err!=nil||handler==nil||handler.Step()!=h.Name {
		return nil,providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig,"profile_unsupported","cannot construct the pinned managed handler",nil)
	}
	dispatchCtx,revoke,err:=l.Authorize(ctx,providerstep.CheckTransferAuthorization)
	if err!=nil{return nil,managedStepFailure(ctx,err)}
	defer revoke()
	// Handle performs the HTTP call before returning its fenced commit.
	// Only immutable results remain in the commit closure; the client
	// lease and operation authorization end here.
	return handler.Handle(dispatchCtx,t)
}

func managedStepFailure(ctx context.Context,err error)error{
	if ctx.Err()!=nil{return ctx.Err()}
	switch {
	case errors.Is(err,ErrRuntimeCapacity):
		return worker.TransientAfter("managed_runtime_capacity","managed provider runtime capacity is busy",5*time.Second,nil)
	case errors.Is(err,jobs.ErrNotFound),errors.Is(err,airegistry.ErrNotConfigured),
		errors.Is(err,airegistry.ErrIncompatible),errors.Is(err,airegistry.ErrNotAllowed),
		errors.Is(err,airegistry.ErrCredentialMissing),errors.Is(err,airegistry.ErrCredentialRevoked),
		errors.Is(err,airegistry.ErrCredentialAuthority),errors.Is(err,aiendpoint.ErrNotAllowed),
		errors.Is(err,providers.ErrManagedDispatch):
		return providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig,"managed_profile_unavailable","the pinned managed provider configuration is unavailable",nil)
	default:
		return worker.Transient("managed_runtime_unavailable","managed provider runtime is unavailable",nil)
	}
}
