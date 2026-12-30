package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// ImageQueryPin is the entire durable search input. No bearer, original or
// derivative can be persisted in the search queue.
type ImageQueryPin struct {
	AssetID    string                       `json:"asset_id"`
	Revision   int                          `json:"revision"`
	Generation int64                        `json:"generation"`
	Source     federation.NativeMediaSource `json:"source"`
}

func (s *NativeMediaLinkStore) PinImageQuery(ctx context.Context, owner string, source federation.NativeMediaSource) (ImageQueryPin, error) {
	var empty ImageQueryPin
	link, _, err := s.ResolveNativeMedia(ctx, owner, source, false)
	if err != nil {
		if errors.Is(err, federation.ErrNativeMediaUnlinked) {
			return empty, transfer.ErrNotApproved
		}
		return empty, err
	}
	if link.State != "linked" || !link.Source.Same(source) {
		return empty, jobs.ErrInputInvalidated
	}
	approved, err := NewTransferStore(s.pool).ExternalTransferApproved(ctx, link.AssetID)
	if err != nil {
		return empty, err
	}
	if !approved {
		return empty, transfer.ErrNotApproved
	}
	return ImageQueryPin{link.AssetID, link.AssetRevision, link.Generation, source}, nil
}

// Search snapshots have no jobs row. Recheck the task, asset generation,
// live owner and consent on every dispatch gate, including transport retries.
// The Core peer independently checks the immutable media binding.
func (s *CoreSnapshotStore) imageQuerySource(ctx context.Context, jobID string) (*federation.NativeMediaSource, error) {
	var owner string
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT owner_principal, payload_json FROM core_search_tasks
		WHERE snapshot_job_id=$1 AND kind='embed_image' AND state='running' AND expires_at>now()`, jobID).Scan(&owner, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var pin ImageQueryPin
	if json.Unmarshal(raw, &pin) != nil || pin.Source.Validate() != nil || !jobs.ValidTraceID(pin.AssetID) {
		return nil, jobs.ErrInputInvalidated
	}
	current, err := NewNativeMediaLinkStore(s.pool).PinImageQuery(ctx, owner, pin.Source)
	if err != nil {
		return nil, err
	}
	if current.AssetID != pin.AssetID || current.Revision != pin.Revision || current.Generation != pin.Generation {
		return nil, jobs.ErrInputInvalidated
	}
	return &pin.Source, nil
}
