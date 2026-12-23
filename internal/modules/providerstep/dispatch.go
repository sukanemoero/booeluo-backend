package providerstep

import (
	"context"
	"errors"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

type transferAuthorizationKey struct{}
type transferAuthorization struct {
	checker transfer.Checker
	assetIDs []string
}

// Each guarded attempt installs its own complete asset set, even if
// absent. An authorization from an outer context must never authorize
// a different call.
func withTransferAuthorization(ctx context.Context, checker transfer.Checker, ids []string) context.Context {
	return context.WithValue(ctx, transferAuthorizationKey{}, transferAuthorization{checker:checker,assetIDs:slices.Clone(ids)})
}

// CheckTransferAuthorization checks the actual guarded request's inputs.
// In particular, a comparison requires both assets, not just the origin
// job's asset. Missing context, missing checker and empty IDs deny sends.
func CheckTransferAuthorization(ctx context.Context) error {
	a,ok:=ctx.Value(transferAuthorizationKey{}).(transferAuthorization)
	if !ok||a.checker==nil||len(a.assetIDs)==0||len(a.assetIDs)>2 {
		return errors.New("provider transfer authorization missing")
	}
	for _,id:=range a.assetIDs {
		if id=="" {return transfer.ErrNotApproved}
	}
	return transfer.Require(ctx,a.checker,a.assetIDs...)
}
