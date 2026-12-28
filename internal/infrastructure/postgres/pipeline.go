package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// ErrNotStored reports that a revision has no verified stored record
// (asset_storage.state is not stored): a data-integrity condition for a
// step that runs after successful ingestion.
var ErrNotStored = errors.New("revision is not verified as stored")

// StoredRevision is the verified stored identity of an asset revision
// (p2 verify_stored output).
type StoredRevision struct {
	Ref         corecontent.RevisionRef
	StoredSize  int64
	MediaType   string
	Transformed bool
	BooruPostID string
	NativePostID int64
}

// Output is the JSON object recorded as the verify_stored step result.
func (r StoredRevision) Output() (json.RawMessage, error) {
	out:=map[string]any{
		"asset_id": r.Ref.AssetID, "asset_revision": r.Ref.Revision, "asset_generation": r.Ref.Generation,
		"stored_sha256": hex.EncodeToString(r.Ref.StoredSHA256[:]), "stored_size": r.StoredSize,
		"media_type": r.MediaType, "transformed": r.Transformed,
	}
	if r.NativePostID>0{out["core_post_id"]=r.NativePostID}else{out["booru_post_id"]=r.BooruPostID}
	return json.Marshal(out)
}

func storedRevision(ctx context.Context, tx pgx.Tx, job jobs.Job, lock bool) (StoredRevision, error) {
	src,gen,err:=nativeSourceForAsset(ctx,tx,job.AssetID,job.AssetRevision)
	if err!=nil{return StoredRevision{},err}
	if src!=nil{
		if gen!=job.AssetGeneration{return StoredRevision{},jobs.ErrInputInvalidated}
		r:=StoredRevision{Ref:corecontent.RevisionRef{AssetID:job.AssetID,Revision:job.AssetRevision,Generation:gen},
			StoredSize:src.FileSize,MediaType:src.ContentType,NativePostID:src.PostID}
		sum,_:=hex.DecodeString(src.SHA256)
		copy(r.Ref.StoredSHA256[:],sum)
		return r,nil
	}
	q := `SELECT s.state, s.stored_sha256, coalesce(s.stored_size, 0), s.media_type, coalesce(s.transformed, false),
		       coalesce(s.booru_post_id::text, ''), a.generation
		FROM asset_storage s JOIN assets a ON a.id = s.asset_id
		WHERE s.asset_id = $1 AND s.asset_revision = $2`
	if lock {
		q += " FOR SHARE OF s"
	}
	var state string
	var sum []byte
	r := StoredRevision{Ref: corecontent.RevisionRef{AssetID: job.AssetID, Revision: job.AssetRevision}}
	err = tx.QueryRow(ctx, q, job.AssetID, job.AssetRevision).Scan(&state, &sum, &r.StoredSize, &r.MediaType,
		&r.Transformed, &r.BooruPostID, &r.Ref.Generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return StoredRevision{}, fmt.Errorf("%w: no storage record", ErrNotStored)
	}
	if err != nil {
		return StoredRevision{}, err
	}
	if state != "stored" || len(sum) != 32 {
		return StoredRevision{}, fmt.Errorf("%w: storage state is %s", ErrNotStored, state)
	}
	if r.Ref.Generation != job.AssetGeneration {
		return StoredRevision{}, fmt.Errorf("%w: asset generation moved", jobs.ErrInputInvalidated)
	}
	copy(r.Ref.StoredSHA256[:], sum)
	return r, nil
}

// StoredRevisionOf reads the verified stored identity of the job's bound
// revision without locking (a pre-check; the commit re-checks).
func (s *StepStore) StoredRevisionOf(ctx context.Context, job jobs.Job) (StoredRevision, error) {
	var out StoredRevision
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		out, err = storedRevision(ctx, tx, job, false)
		return err
	})
	return out, err
}

// CompleteVerifyStored commits the verify_stored step (CompleteStepWith):
// under the fenced commit it re-reads the storage record with a share lock
// and records its verified stored identity as the step result. A record
// that is no longer stored returns ErrNotStored and nothing changes.
func (s *StepStore) CompleteVerifyStored(ctx context.Context, l jobs.Lease) (StoredRevision, error) {
	var out StoredRevision
	_, err := s.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if st.Name != jobs.P2VerifyStoredStep {
			return StepResult{}, fmt.Errorf("%w: step %s is not %s", jobs.ErrInvalidArgument, st.Name, jobs.P2VerifyStoredStep)
		}
		r, err := storedRevision(ctx, tx, job, true)
		if err != nil {
			return StepResult{}, err
		}
		b, err := r.Output()
		if err != nil {
			return StepResult{}, err
		}
		out = r
		return StepResult{Output: b}, nil
	})
	if err != nil {
		return StoredRevision{}, err
	}
	return out, nil
}
