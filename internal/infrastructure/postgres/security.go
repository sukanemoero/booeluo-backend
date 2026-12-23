package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
)

// SecurityStore persists upload security verdicts (uploadsec.Store,
// uploadsec.Reader; migration 0016).
//
// RecordVerdict is a fenced checkpoint of the ingestion attempt: in one
// transaction it locks the job, verifies the lease (owner, fencing token,
// dispatch generation, unexpired; like StorageStore), requires the job's
// asset revision to be active at the verdict's generation and to be the
// verdict's subject, inserts the immutable verdict (and the preview of a
// passed verdict) and appends a security.* job event.
type SecurityStore struct {
	pool *pgxpool.Pool
}

// NewSecurityStore returns a SecurityStore.
func NewSecurityStore(pool *pgxpool.Pool) *SecurityStore { return &SecurityStore{pool: pool} }

var (
	_ uploadsec.Store  = (*SecurityStore)(nil)
	_ uploadsec.Reader = (*SecurityStore)(nil)
)

func nullOrZero[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}

// RecordVerdict implements uploadsec.Store.
func (s *SecurityStore) RecordVerdict(ctx context.Context, l jobs.Lease, v uploadsec.Verdict) (uploadsec.Verdict, error) {
	if !v.State.Valid() || v.Size < 1 || v.SHA256 == ([32]byte{}) {
		return uploadsec.Verdict{}, fmt.Errorf("%w: verdict state, size and digest are required", jobs.ErrInvalidArgument)
	}
	if (v.Preview != nil) && v.State != uploadsec.StatePassed {
		return uploadsec.Verdict{}, fmt.Errorf("%w: only a passed verdict has a preview", jobs.ErrInvalidArgument)
	}
	out := v
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		if job.AssetID != v.AssetID || job.AssetRevision != v.Revision || job.AssetGeneration != v.Generation {
			return fmt.Errorf("%w: verdict subject is not the job's bound input", jobs.ErrInvalidArgument)
		}
		var sigTime any
		if !v.Engine.SignatureTime.IsZero() {
			sigTime = v.Engine.SignatureTime
		}
		var frames any
		if v.Frames > 0 {
			frames = v.Frames
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO upload_security_verdicts (asset_id, asset_revision, asset_generation, upload_sha256, size_bytes,
				state, code, signature, detected_format, width, height, frames, engine, signature_version, signature_time,
				validator_version, isolation, policy_version, policy_fingerprint, job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
			RETURNING id::text, decided_at`,
			v.AssetID, v.Revision, v.Generation, v.SHA256[:], v.Size, string(v.State), v.Code, nullOrZero(v.Signature),
			nullOrZero(v.Format), nullOrZero(v.Width), nullOrZero(v.Height), frames, nullOrZero(v.Engine.Name),
			nullOrZero(v.Engine.SignatureVersion), sigTime, v.ValidatorVersion, v.Isolation, v.PolicyVersion,
			v.PolicyFingerprint[:], job.ID, st.ID, st.Attempt, st.FencingToken).Scan(&out.ID, &out.DecidedAt)
		if err != nil {
			return mapErr(err)
		}
		if p := v.Preview; p != nil {
			if _, err := tx.Exec(ctx, `
				INSERT INTO upload_security_previews (verdict_id, media_type, width, height, sha256, bytes)
				VALUES ($1, $2, $3, $4, $5, $6)`, out.ID, p.MediaType, p.Width, p.Height, p.SHA256[:], p.Bytes); err != nil {
				return mapErr(err)
			}
		}
		_, err = appendEvent(ctx, tx, job.ID, uploadsec.EventType(v.State), map[string]any{
			"step_id": st.ID, "attempt": st.Attempt, "verdict_id": out.ID, "state": v.State, "code": v.Code,
		})
		return err
	})
	if err != nil {
		return uploadsec.Verdict{}, mapErr(err)
	}
	return out, nil
}

const verdictColumns = `id::text, asset_id::text, asset_revision, asset_generation, upload_sha256, size_bytes, state, code,
	coalesce(signature, ''), coalesce(detected_format, ''), coalesce(width, 0), coalesce(height, 0), coalesce(frames, 0),
	coalesce(engine, ''), coalesce(signature_version, 0), signature_time, validator_version, isolation, policy_version,
	policy_fingerprint, decided_at`

func scanVerdict(row pgx.Row) (uploadsec.Verdict, error) {
	var v uploadsec.Verdict
	var sum, fp []byte
	var state string
	var sigTime *time.Time
	err := row.Scan(&v.ID, &v.AssetID, &v.Revision, &v.Generation, &sum, &v.Size, &state, &v.Code, &v.Signature, &v.Format,
		&v.Width, &v.Height, &v.Frames, &v.Engine.Name, &v.Engine.SignatureVersion, &sigTime, &v.ValidatorVersion,
		&v.Isolation, &v.PolicyVersion, &fp, &v.DecidedAt)
	if err != nil {
		return uploadsec.Verdict{}, mapErr(wrapNotFound(err, "security verdict"))
	}
	if len(sum) != 32 || len(fp) != 32 {
		return uploadsec.Verdict{}, errors.New("postgres: corrupt security verdict digest")
	}
	copy(v.SHA256[:], sum)
	copy(v.PolicyFingerprint[:], fp)
	v.State = uploadsec.State(state)
	if sigTime != nil {
		v.Engine.SignatureTime = sigTime.UTC()
	}
	return v, nil
}

// ReusablePass implements uploadsec.Store.
func (s *SecurityStore) ReusablePass(ctx context.Context, sub uploadsec.Subject, policy [32]byte, validator string, since time.Time) (uploadsec.Verdict, error) {
	return scanVerdict(s.pool.QueryRow(ctx, `SELECT `+verdictColumns+` FROM upload_security_verdicts
		WHERE asset_id = $1 AND asset_revision = $2 AND asset_generation = $3 AND state = 'passed'
		  AND upload_sha256 = $4 AND size_bytes = $5 AND policy_fingerprint = $6 AND validator_version = $7
		  AND decided_at >= $8
		ORDER BY decided_at DESC LIMIT 1`,
		sub.AssetID, sub.Revision, sub.Generation, sub.SHA256[:], sub.Size, policy[:], validator, since))
}

// Latest implements uploadsec.Reader.
func (s *SecurityStore) Latest(ctx context.Context, assetID string, revision int) (uploadsec.Verdict, error) {
	return scanVerdict(s.pool.QueryRow(ctx, `SELECT `+verdictColumns+` FROM upload_security_verdicts
		WHERE asset_id = $1 AND asset_revision = $2 ORDER BY decided_at DESC, id DESC LIMIT 1`, assetID, revision))
}

// Preview implements uploadsec.Reader. The preview of a quarantined
// asset (lifecycle integrity status changed) is not served.
func (s *SecurityStore) Preview(ctx context.Context, verdictID string) (uploadsec.Preview, error) {
	var p uploadsec.Preview
	var sum []byte
	err := s.pool.QueryRow(ctx, `SELECT p.media_type, p.width, p.height, p.sha256, p.bytes FROM upload_security_previews p
		JOIN upload_security_verdicts v ON v.id = p.verdict_id
		WHERE p.verdict_id = $1 AND p.lifecycle = 'active'
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = v.asset_id AND qi.quarantined)`, verdictID).
		Scan(&p.MediaType, &p.Width, &p.Height, &sum, &p.Bytes)
	if err != nil {
		return uploadsec.Preview{}, mapErr(wrapNotFound(err, "security preview"))
	}
	copy(p.SHA256[:], sum)
	return p, nil
}
