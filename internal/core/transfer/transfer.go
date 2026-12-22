// Package transfer defines the owner approval that gates sending an
// asset's image bytes (or any derivative of them: whole-image
// derivatives, region crops) to an external model provider (S4).
//
// Rules:
//   - An asset is transferable only while it carries an active approval of
//     scope external_model, granted by its owner or an administrator.
//     Absence of an approval means "not approved" (default deny).
//   - Approval is per asset (all of its revisions) and revocable; a
//     revoked approval is kept for audit and a later grant is a new row.
//   - Every module that sends image bytes to an external service checks
//     the approval immediately before the send (Require). A refusal is a
//     blocked_auth_payment_config failure (owner action needed), never a
//     retry, and nothing is sent.
//   - Local processing (decoding, crops, measurements, local detectors)
//     does not need an approval.
//
// The package has no infrastructure dependency.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// ScopeExternalModel approves sending image bytes to an external model
// provider (vision, detection, comparison, embeddings).
const ScopeExternalModel = "external_model"

// ErrNotApproved: the asset has no active external transfer approval.
var ErrNotApproved = errors.New("transfer: asset is not approved for external transfer")

// Approval is one grant (Revoked set once revoked).
type Approval struct {
	ID         string
	AssetID    string
	Scope      string
	ApprovedBy string
	ApprovedAt time.Time
	Note       string
	RevokedBy  string
	RevokedAt  *time.Time
}

// Active reports whether the approval is in force.
func (a Approval) Active() bool { return a.RevokedAt == nil }

// Checker answers whether an asset may be sent externally.
type Checker interface {
	// ExternalTransferApproved reports whether the asset is active and
	// carries an active approval of scope external_model.
	ExternalTransferApproved(ctx context.Context, assetID string) (bool, error)
}

// Require returns nil when every asset is approved, an error wrapping
// ErrNotApproved naming the first unapproved asset, or the checker's
// error. A nil checker denies everything.
func Require(ctx context.Context, c Checker, assetIDs ...string) error {
	if len(assetIDs) == 0 {
		return fmt.Errorf("%w: no asset given", jobs.ErrInvalidArgument)
	}
	if c == nil {
		return fmt.Errorf("%w: no approval checker configured", ErrNotApproved)
	}
	for _, id := range assetIDs {
		ok, err := c.ExternalTransferApproved(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: asset %s", ErrNotApproved, id)
		}
	}
	return nil
}

// Static is a fixed checker for tests and offline tools.
type Static map[string]bool

// ExternalTransferApproved implements Checker.
func (s Static) ExternalTransferApproved(_ context.Context, id string) (bool, error) {
	return s[id], nil
}
