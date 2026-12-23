package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

func writebackAdmission(ctx context.Context, tx pgx.Tx, optOut, relevant bool) (*int64, string, error) {
	if optOut {
		return nil, "opted_out", nil
	}
	if !relevant {
		return nil, "not_applicable", nil
	}
	var enabled bool
	var rev int64
	err := tx.QueryRow(ctx, `SELECT enabled,revision FROM writeback_settings WHERE singleton FOR SHARE`).Scan(&enabled, &rev)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "settings_uninitialized", nil
	}
	if err != nil {
		return nil, "", err
	}
	if !enabled {
		return nil, "disabled_at_admission", nil
	}
	return &rev, "authorized", nil
}

// EnqueueWriteback is shared by the two explicit admission seams. No external
// I/O and no scan/backfill of historical snapshots. The caller owns the tx.
func EnqueueWriteback(ctx context.Context, tx pgx.Tx, key, jobID, stepID, asset, snapshot, actor string, revision int, generation, epoch int64) error {
	if epoch <= 0 {
		return nil
	}
	var actual bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM semantic_snapshots WHERE id=$1::uuid AND asset_id=$2::uuid AND asset_revision=$3)`, snapshot, asset, revision).Scan(&actual); err != nil {
		return err
	}
	if !actual {
		return fmt.Errorf("%w: writeback snapshot does not match its producer", jobs.ErrInvalidArgument)
	}
	// Only a verified created binding (or a separately authorized admin rebuild)
	// may mutate. Duplicate uploads do not grant rights over someone else's post.
	_, err := tx.Exec(ctx, `INSERT INTO writeback_requests(source_key,job_id,step_id,asset_id,asset_revision,asset_generation,snapshot_id,booru_instance_id,external_post_id,settings_revision,actor,state,reason)
        SELECT $1,NULLIF($2,'')::uuid,NULLIF($3,'')::uuid,a.id,$5,$6,$7::uuid,bp.booru_instance_id,bp.external_post_id,$8,$9,
          CASE WHEN ws.enabled AND ws.revision=$8 THEN 'queued' ELSE 'skipped' END,
          CASE WHEN ws.enabled AND ws.revision=$8 THEN '' ELSE 'settings_changed' END
        FROM assets a JOIN asset_revisions ar ON ar.asset_id=a.id AND ar.revision=$5
        JOIN asset_storage ast ON ast.asset_id=a.id AND ast.asset_revision=ar.revision
        JOIN booru_posts bp ON bp.id=ast.booru_post_id
        JOIN writeback_settings ws ON ws.singleton
        WHERE a.id=$4::uuid AND a.current_revision=$5 AND a.generation=$6 AND a.lifecycle='active' AND ar.lifecycle='active'
          AND ast.state='stored' AND (ast.provenance='created' OR $2='')
        ON CONFLICT(source_key) DO NOTHING`, key, jobID, stepID, asset, revision, generation, snapshot, epoch, actor)
	return err
}
func enqueueSnapshotWriteback(ctx context.Context, tx pgx.Tx, j jobs.Job, st jobs.Step, out json.RawMessage) error {
	if st.Name != jobs.P2SnapshotStep || !jobs.IsSemanticPlan(j.PlanVersion) || j.WritebackRevision == nil {
		return nil
	}
	var v struct {
		SnapshotID string `json:"snapshot_id"`
	}
	if err := json.Unmarshal(out, &v); err != nil || v.SnapshotID == "" {
		return fmt.Errorf("%w: missing snapshot result", jobs.ErrInvalidArgument)
	}
	return EnqueueWriteback(ctx, tx, "step:"+st.ID, j.ID, st.ID, j.AssetID, v.SnapshotID, j.Principal, j.AssetRevision, j.AssetGeneration, *j.WritebackRevision)
}

func enqueueExplicitWriteback(ctx context.Context, tx pgx.Tx, c knowledge.SnapshotCommit, snapshot string) error {
	if c.Writeback == nil || c.Writeback.Revision <= 0 {
		return nil
	}
	return EnqueueWriteback(ctx, tx, "rebuild:"+c.Writeback.Key, "", "", c.Ref.AssetID, snapshot, c.Writeback.Actor, c.Ref.Revision, c.Ref.Generation, c.Writeback.Revision)
}
