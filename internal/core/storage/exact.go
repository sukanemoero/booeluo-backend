package storage

import (
	"context"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

var ErrExactBusy=errors.New("another exact upload operation is unresolved or active")

type ExactCandidate struct {
	AssetID string
	Revision int
	Generation int64
	PostID int64
}

// ExactResolver is the optional fenced extension used by the ingestion
// adapter after the full input security gate. The claim survives crashes;
// only byte-identical, verified, owner-visible originals are reusable.
type ExactResolver interface{
	ClaimExact(context.Context,jobs.Lease,string)(*ExactCandidate,error)
	CompleteExactReuse(context.Context,jobs.Lease,string,StoredContent,ExactCandidate)(Record,error)
}
