package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// AssetStore persists input assets and their immutable revisions.
type AssetStore struct {
	pool *pgxpool.Pool
}

// NewAssetStore returns an AssetStore using pool.
func NewAssetStore(pool *pgxpool.Pool) *AssetStore { return &AssetStore{pool: pool} }

// Register records verified content (typically from fixturefs.Root.Inspect)
// as revision 1 of a new asset keyed by (source type, storage reference).
//
// It is idempotent: registering identical content (same digest and size)
// under an existing key returns the existing asset with created=false.
// Different content under an existing key returns jobs.ErrConflict; P0 does
// not create new revisions implicitly. Identical content under a key whose
// current revision was invalidated, or whose asset was deleted, returns
// jobs.ErrInputInvalidated: the asset is not usable and re-registering does
// not revive it.
func (s *AssetStore) Register(ctx context.Context, c jobs.AssetContent) (asset jobs.Asset, created bool, err error) {
	if c.SourceType == jobs.SourceCoreNative {
		return jobs.Asset{}, false, jobs.ErrInvalidArgument // only the verified Core link store may register it
	}
	if err := c.Validate(); err != nil {
		return jobs.Asset{}, false, err
	}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `
			INSERT INTO assets (source_type, source_key) VALUES ($1, $2)
			ON CONFLICT (source_type, source_key) DO NOTHING
			RETURNING id`, c.SourceType, c.StorageRef).Scan(&id)
		switch {
		case err == nil:
			created = true
			if _, err := tx.Exec(ctx, `
				INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref)
				VALUES ($1, 1, $2, $3, $4)`, id, c.SHA256[:], c.Size, c.StorageRef); err != nil {
				return fmt.Errorf("postgres: insert asset revision: %w", err)
			}
		case errors.Is(err, pgx.ErrNoRows):
			// Existing key (possibly committed concurrently).
		default:
			return fmt.Errorf("postgres: insert asset: %w", err)
		}
		asset, err = getAssetByKey(ctx, tx, c.SourceType, c.StorageRef)
		if err != nil {
			return err
		}
		if created {
			return nil
		}
		if asset.Content.SHA256 != c.SHA256 || asset.Content.Size != c.Size {
			return fmt.Errorf("%w: asset %q is already registered with different content", jobs.ErrConflict, c.StorageRef)
		}
		if asset.Lifecycle != jobs.AssetActive || asset.RevisionLifecycle != jobs.RevisionActive {
			return fmt.Errorf("%w: asset %q (id %s) is %s with revision %d %s; it cannot be re-registered",
				jobs.ErrInputInvalidated, c.StorageRef, asset.ID, asset.Lifecycle, asset.Revision, asset.RevisionLifecycle)
		}
		return nil
	})
	if err != nil {
		return jobs.Asset{}, false, mapErr(err)
	}
	return asset, created, nil
}

// Get returns an asset with its current revision.
func (s *AssetStore) Get(ctx context.Context, id string) (jobs.Asset, error) {
	return scanAsset(s.pool.QueryRow(ctx, assetSelect+" WHERE a.id = $1", id))
}

// GetRevision returns an asset with the content and lifecycle of the given
// revision (which need not be the current one): a worker reads exactly the
// immutable revision its job is bound to.
func (s *AssetStore) GetRevision(ctx context.Context, id string, revision int) (jobs.Asset, error) {
	return scanAsset(s.pool.QueryRow(ctx, assetRevisionSelect+" WHERE a.id = $1 AND r.revision = $2", id, revision))
}

// InvalidateRevision marks an asset revision invalidated and bumps the
// asset generation, so in-flight attempts bound to it can no longer commit
// results. It is idempotent for an already invalidated revision.
//
// Lock order: the assets row, then the asset_revisions row, the same order
// in which JobStore.Create and StepStore.CompleteEmbedding take their share
// locks.
func (s *AssetStore) InvalidateRevision(ctx context.Context, assetID string, revision int) error {
	return mapErr(WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var one int
		err := tx.QueryRow(ctx, `SELECT 1 FROM assets WHERE id = $1 FOR UPDATE`, assetID).Scan(&one)
		if err != nil {
			return wrapNotFound(err, "asset")
		}
		var lc string
		err = tx.QueryRow(ctx, `
			SELECT lifecycle FROM asset_revisions
			WHERE asset_id = $1 AND revision = $2
			FOR UPDATE`, assetID, revision).Scan(&lc)
		if err != nil {
			return wrapNotFound(err, "asset revision")
		}
		if lc == string(jobs.RevisionInvalidated) {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1 AND revision = $2`, assetID, revision); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE assets SET generation = generation + 1, updated_at = now() WHERE id = $1`, assetID)
		return err
	}))
}

const assetSelect = `
	SELECT a.id, a.source_type, a.lifecycle, a.generation, r.revision, r.lifecycle,
	       r.storage_ref, r.size_bytes, r.sha256, a.created_at
	FROM assets a
	JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = a.current_revision`

const assetRevisionSelect = `
	SELECT a.id, a.source_type, a.lifecycle, a.generation, r.revision, r.lifecycle,
	       r.storage_ref, r.size_bytes, r.sha256, a.created_at
	FROM assets a
	JOIN asset_revisions r ON r.asset_id = a.id`

func getAssetByKey(ctx context.Context, tx pgx.Tx, st jobs.SourceType, key string) (jobs.Asset, error) {
	return scanAsset(tx.QueryRow(ctx, assetSelect+" WHERE a.source_type = $1 AND a.source_key = $2", st, key))
}

func scanAsset(row pgx.Row) (jobs.Asset, error) {
	var a jobs.Asset
	var sum []byte
	err := row.Scan(&a.ID, &a.Content.SourceType, &a.Lifecycle, &a.Generation, &a.Revision, &a.RevisionLifecycle,
		&a.Content.StorageRef, &a.Content.Size, &sum, &a.CreatedAt)
	if err != nil {
		return jobs.Asset{}, wrapNotFound(err, "asset")
	}
	copy(a.Content.SHA256[:], sum)
	return a, nil
}
