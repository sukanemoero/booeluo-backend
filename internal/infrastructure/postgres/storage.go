package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// EventStorageUploaded is appended when an observation establishes the
// post of a send (Observe with storage.OpUploaded); the post is bound and
// verified later by CompleteStored (storage.EventStored).
const EventStorageUploaded = "storage.uploaded"

// EventStorageSendWithdrawn is appended when Observe(storage.OpPending)
// withdraws the last recorded send because it never left (pre-send
// outage: nothing can have been created).
const EventStorageSendWithdrawn = "storage.send_withdrawn"

// MaxUnresolvedReason bounds the safe reason of an unresolved record
// (asset_storage.unresolved_reason).
const MaxUnresolvedReason = 512

// UnresolvedReasonJobEnded is the reason reported by the Reader for a
// record whose storage job ended (failed, canceled or superseded) after a
// send was recorded but before the outcome was established.
const UnresolvedReasonJobEnded = "the storage job ended before the upload outcome was established"

var (
	instanceIDRe   = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	storageCodeRe  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	booruMD5Re     = regexp.MustCompile(`^[0-9a-f]{32}$`)
	actorPrincipal = regexp.MustCompile(`^[!-~]{1,128}$`)
)

// StorageStore persists the permanent storage of staged_upload inputs in a
// Booru (migration 0007): the durable upload operation, the storage record
// of each asset revision and its post binding. It implements storage.Store
// (fenced checkpoints and the ingestion commit) and storage.Reader.
//
// Every Store method runs one transaction that first locks the job and
// verifies the attempt's lease exactly like StepStore.CompleteEmbedding
// (owner and fencing token, dispatch generation, expiry); a stale attempt
// gets jobs.ErrFenced, jobs.ErrStaleDispatch or jobs.ErrLeaseLost and
// changes nothing. Lock order: job, step, asset and revision (share),
// upload operation, storage record.
type StorageStore struct {
	pool *pgxpool.Pool
}

var (
	_ storage.Store  = (*StorageStore)(nil)
	_ storage.Reader = (*StorageStore)(nil)
)

// NewStorageStore returns a StorageStore using pool.
func NewStorageStore(pool *pgxpool.Pool) *StorageStore { return &StorageStore{pool: pool} }

// --- validation -----------------------------------------------------------------

func validInput(in storage.Input) error {
	switch {
	case in.AssetID == "" || in.AssetRevision < 1:
		return fmt.Errorf("%w: storage input needs an asset revision", jobs.ErrInvalidArgument)
	case !instanceIDRe.MatchString(string(in.Instance)):
		return fmt.Errorf("%w: booru instance id %q", jobs.ErrInvalidArgument, in.Instance)
	case in.UploadSHA256 == ([32]byte{}) || in.UploadSize < 1:
		return fmt.Errorf("%w: storage input needs the upload digest and size", jobs.ErrInvalidArgument)
	case in.MediaType != "image/png" && in.MediaType != "image/jpeg":
		return fmt.Errorf("%w: media type %q is not stored", jobs.ErrInvalidArgument, in.MediaType)
	}
	return nil
}

func validProvenance(p storage.Provenance) bool {
	return p == storage.ProvenanceCreated || p == storage.ProvenanceDuplicate || p == storage.ProvenanceReconciled
}

// checkEvidence validates bounded, secret-free evidence: empty, or valid
// JSON of at most storage.MaxEvidenceBytes. It returns nil for empty.
func checkEvidence(e json.RawMessage) (any, error) {
	if len(e) == 0 {
		return nil, nil
	}
	if len(e) > storage.MaxEvidenceBytes {
		return nil, fmt.Errorf("%w: evidence exceeds %d bytes", jobs.ErrInvalidArgument, storage.MaxEvidenceBytes)
	}
	if !json.Valid(e) {
		return nil, fmt.Errorf("%w: evidence must be valid JSON", jobs.ErrInvalidArgument)
	}
	return string(e), nil
}

func checkReason(reason string) error {
	if reason == "" || len(reason) > MaxUnresolvedReason || !utf8.ValidString(reason) {
		return fmt.Errorf("%w: unresolved reason must be 1..%d bytes of UTF-8", jobs.ErrInvalidArgument, MaxUnresolvedReason)
	}
	if strings.IndexFunc(reason, unicode.IsControl) >= 0 {
		return fmt.Errorf("%w: unresolved reason must not contain control characters", jobs.ErrInvalidArgument)
	}
	return nil
}

func validObservation(o storage.Observation) error {
	switch o.State {
	case storage.OpUploaded:
		if o.PostID < 1 || !validProvenance(o.Provenance) {
			return fmt.Errorf("%w: an upload observation needs a post id and a provenance", jobs.ErrInvalidArgument)
		}
		if o.Code != "" && !storageCodeRe.MatchString(o.Code) {
			return fmt.Errorf("%w: observation code %q", jobs.ErrInvalidArgument, o.Code)
		}
	case storage.OpUncertain, storage.OpFailed, storage.OpPending:
		if o.PostID != 0 || o.Provenance != "" {
			return fmt.Errorf("%w: only an upload observation carries a post", jobs.ErrInvalidArgument)
		}
		if !storageCodeRe.MatchString(o.Code) {
			return fmt.Errorf("%w: observation code %q", jobs.ErrInvalidArgument, o.Code)
		}
	default:
		return fmt.Errorf("%w: observation state %q", jobs.ErrInvalidArgument, o.State)
	}
	_, err := checkEvidence(o.Evidence)
	return err
}

func validStored(c storage.StoredContent) error {
	switch {
	case c.PostID < 1 || !validProvenance(c.Provenance):
		return fmt.Errorf("%w: stored content needs a post id and a provenance", jobs.ErrInvalidArgument)
	case c.StoredSHA256 == ([32]byte{}) || c.StoredSize < 1:
		return fmt.Errorf("%w: stored content needs the read-back digest and size", jobs.ErrInvalidArgument)
	case !booruMD5Re.MatchString(c.BooruMD5):
		return fmt.Errorf("%w: booru md5 must be 32 lower-case hex digits", jobs.ErrInvalidArgument)
	case c.PostStatus == booru.PostDeleted:
		return fmt.Errorf("%w: a deleted post cannot store the input", jobs.ErrInvalidArgument)
	}
	return nil
}

// --- locked reads ---------------------------------------------------------------

// beginAttempt locks the job and verifies the lease of l (see StorageStore).
// The job must store its input permanently (jobs.StoresPermanently:
// p1-storage-v1 or p1-storage-v2) and the step must be its ingestion step.
func beginAttempt(ctx context.Context, tx pgx.Tx, l jobs.Lease) (jobs.Job, jobs.Step, error) {
	job, err := getJob(ctx, tx, l.JobID, true)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	st, err := checkLease(ctx, tx, l)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	if !jobs.StoresPermanently(job.PlanVersion) || st.Name != jobs.P1IngestionStep {
		return jobs.Job{}, jobs.Step{}, fmt.Errorf("%w: step %s of plan %s is not a storage ingestion step",
			jobs.ErrInvalidArgument, st.Name, job.PlanVersion)
	}
	return job, st, nil
}

// requireActiveInput takes share locks on the job's asset and revision and
// fails with jobs.ErrInputInvalidated when the input is no longer active
// or its generation moved.
func requireActiveInput(ctx context.Context, tx pgx.Tx, job jobs.Job) error {
	active, err := inputActive(ctx, tx, job)
	if err != nil {
		return err
	}
	if !active {
		return fmt.Errorf("%w: asset revision or generation changed", jobs.ErrInputInvalidated)
	}
	return nil
}

const opColumns = `id::text, asset_id::text, asset_revision, booru_instance_id, state, send_count, sends_since_reconcile,
	last_send_at, coalesce(external_post_id, 0), coalesce(provenance, ''), coalesce(error_code, ''), created_at, updated_at`

type opRow struct {
	op         storage.Operation
	budget     int
	provenance storage.Provenance
}

func scanOp(row pgx.Row) (opRow, error) {
	var r opRow
	err := row.Scan(&r.op.ID, &r.op.AssetID, &r.op.AssetRevision, &r.op.Instance, &r.op.State, &r.op.SendCount, &r.budget,
		&r.op.LastSendAt, &r.op.PostID, &r.provenance, &r.op.ErrorCode, &r.op.CreatedAt, &r.op.UpdatedAt)
	if err != nil {
		return opRow{}, wrapNotFound(err, "upload operation")
	}
	return r, nil
}

// lockOp locks the upload operation opID of the job's asset revision.
func lockOp(ctx context.Context, tx pgx.Tx, job jobs.Job, opID string) (opRow, error) {
	r, err := scanOp(tx.QueryRow(ctx, `SELECT `+opColumns+` FROM booru_upload_operations
		WHERE id = $1 AND asset_id = $2 AND asset_revision = $3 FOR UPDATE`, opID, job.AssetID, job.AssetRevision))
	return r, mapErr(err)
}

type storageRow struct {
	state       storage.State
	instance    booru.InstanceID
	mediaType   string
	uploadSHA   [32]byte
	postID      int64 // bound post (external id), 0 when unbound
	storedSHA   *[32]byte
	provenance  storage.Provenance
	transformed *bool
	released    bool
}

// lockStorage locks the storage record of the job's asset revision.
func lockStorage(ctx context.Context, tx pgx.Tx, assetID string, revision int) (storageRow, error) {
	var r storageRow
	var up, stored []byte
	err := tx.QueryRow(ctx, `
		SELECT s.state, s.booru_instance_id, s.media_type, s.upload_sha256, coalesce(p.external_post_id, 0),
		       s.stored_sha256, coalesce(s.provenance, ''), s.transformed, s.staging_released
		FROM asset_storage s LEFT JOIN booru_posts p ON p.id = s.booru_post_id
		WHERE s.asset_id = $1 AND s.asset_revision = $2
		FOR UPDATE OF s`, assetID, revision).Scan(&r.state, &r.instance, &r.mediaType, &up, &r.postID,
		&stored, &r.provenance, &r.transformed, &r.released)
	if err != nil {
		return storageRow{}, mapErr(wrapNotFound(err, "storage record"))
	}
	copy(r.uploadSHA[:], up)
	if stored != nil {
		var s [32]byte
		copy(s[:], stored)
		r.storedSHA = &s
	}
	return r, nil
}

// setAttempt records the attempt that last changed a not yet stored
// storage record (the committing attempt once stored).
func setAttempt(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, state storage.State) error {
	_, err := tx.Exec(ctx, `
		UPDATE asset_storage SET state = $3, job_id = $4, step_id = $5, attempt = $6, fencing_token = $7, updated_at = now()
		WHERE asset_id = $1 AND asset_revision = $2`,
		job.AssetID, job.AssetRevision, state, job.ID, st.ID, st.Attempt, st.FencingToken)
	return mapErr(err)
}

// --- Store ----------------------------------------------------------------------

// Open loads, or creates in state pending, the upload operation and the
// storage record of the attempt's input (storage.Store). The job must be a
// storage job (p1-storage-v1 or p1-storage-v2) bound to in's asset revision, which must be an active
// staged_upload revision with in's digest and size. The Booru instance is
// registered (kind moebooru) on first use. A revision already recorded for
// another instance or media type is jobs.ErrConflict. If cancellation was
// requested, the step becomes canceled, nothing is created and
// jobs.ErrCanceled is returned.
func (s *StorageStore) Open(ctx context.Context, l jobs.Lease, in storage.Input) (storage.Operation, storage.Record, error) {
	if err := validInput(in); err != nil {
		return storage.Operation{}, storage.Record{}, err
	}
	var op storage.Operation
	var rec storage.Record
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: storage not opened", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		if in.AssetID != job.AssetID || in.AssetRevision != job.AssetRevision {
			return fmt.Errorf("%w: input is not the job's bound asset revision", jobs.ErrInvalidArgument)
		}
		var srcType string
		var gen int64
		var assetLC, revLC string
		var sum []byte
		var size int64
		err = tx.QueryRow(ctx, `
			SELECT a.source_type, a.generation, a.lifecycle, r.lifecycle, r.sha256, r.size_bytes
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			WHERE a.id = $1 AND r.revision = $2
			FOR SHARE OF a, r`, job.AssetID, job.AssetRevision).Scan(&srcType, &gen, &assetLC, &revLC, &sum, &size)
		if err != nil {
			return mapErr(wrapNotFound(err, "asset revision"))
		}
		if srcType != string(jobs.SourceStagedUpload) {
			return fmt.Errorf("%w: asset source type %s is not stored permanently", jobs.ErrInvalidArgument, srcType)
		}
		if gen != job.AssetGeneration || assetLC != string(jobs.AssetActive) || revLC != string(jobs.RevisionActive) {
			return fmt.Errorf("%w: asset revision or generation changed", jobs.ErrInputInvalidated)
		}
		if !bytes.Equal(sum, in.UploadSHA256[:]) || size != in.UploadSize {
			return fmt.Errorf("%w: input digest or size differs from the asset revision", jobs.ErrInvalidArgument)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO booru_instances (id, kind) VALUES ($1, 'moebooru') ON CONFLICT (id) DO NOTHING`,
			string(in.Instance)); err != nil {
			return mapErr(err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO booru_upload_operations (asset_id, asset_revision, booru_instance_id) VALUES ($1, $2, $3)
			ON CONFLICT (asset_id, asset_revision, booru_instance_id) DO NOTHING`,
			job.AssetID, job.AssetRevision, string(in.Instance)); err != nil {
			return mapErr(err)
		}
		r, err := scanOp(tx.QueryRow(ctx, `SELECT `+opColumns+` FROM booru_upload_operations
			WHERE asset_id = $1 AND asset_revision = $2 AND booru_instance_id = $3 FOR UPDATE`,
			job.AssetID, job.AssetRevision, string(in.Instance)))
		if err != nil {
			return mapErr(err)
		}
		op = r.op
		if _, err := tx.Exec(ctx, `
			INSERT INTO asset_storage (asset_id, asset_revision, booru_instance_id, upload_sha256, upload_size, media_type,
			                           job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			ON CONFLICT (asset_id, asset_revision) DO NOTHING`,
			job.AssetID, job.AssetRevision, string(in.Instance), in.UploadSHA256[:], in.UploadSize, in.MediaType,
			job.ID, st.ID, st.Attempt, st.FencingToken); err != nil {
			return mapErr(err)
		}
		sr, err := lockStorage(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if sr.instance != in.Instance {
			return fmt.Errorf("%w: asset revision is recorded for booru instance %s", jobs.ErrConflict, sr.instance)
		}
		if sr.mediaType != in.MediaType {
			return fmt.Errorf("%w: asset revision is recorded with media type %s", jobs.ErrConflict, sr.mediaType)
		}
		if sr.state != storage.StateStored {
			if err := setAttempt(ctx, tx, job, st, sr.state); err != nil {
				return err
			}
		}
		rec, err = readRecord(ctx, tx, job.AssetID, job.AssetRevision)
		return err
	})
	if err != nil {
		return storage.Operation{}, storage.Record{}, mapErr(err)
	}
	if outcome != nil {
		return storage.Operation{}, storage.Record{}, outcome
	}
	return op, rec, nil
}

// MarkSending records that a send is about to start (storage.Store):
// send_count and the per-budget count sends_since_reconcile +1,
// last_send_at = clock_timestamp(), the attempt's fencing token, operation
// sending, storage uploading and a storage.uploading event. It refuses
// (nothing changes) with storage.ErrSendLimit when the per-budget count
// reached maxSends, storage.ErrReconcileRequired for an unresolved
// operation, jobs.ErrInvalidTransition when the post is already known or
// stored, and jobs.ErrInputInvalidated for an invalidated input. If
// cancellation was requested, cancel wins before the send: the step becomes
// canceled and jobs.ErrCanceled is returned.
func (s *StorageStore) MarkSending(ctx context.Context, l jobs.Lease, opID string, maxSends int) (storage.Operation, error) {
	if maxSends < 1 {
		return storage.Operation{}, fmt.Errorf("%w: max sends must be positive", jobs.ErrInvalidArgument)
	}
	var op storage.Operation
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: send not started", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		r, err := lockOp(ctx, tx, job, opID)
		if err != nil {
			return err
		}
		switch r.op.State {
		case storage.OpUnresolved:
			return fmt.Errorf("%w: upload operation is unresolved", storage.ErrReconcileRequired)
		case storage.OpUploaded, storage.OpVerified:
			return fmt.Errorf("%w: upload operation is %s; its post is known", jobs.ErrInvalidTransition, r.op.State)
		}
		sr, err := lockStorage(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if sr.state == storage.StateStored {
			return fmt.Errorf("%w: asset revision is already stored", jobs.ErrInvalidTransition)
		}
		if r.budget >= maxSends {
			return fmt.Errorf("%w: %d of %d sends used", storage.ErrSendLimit, r.budget, maxSends)
		}
		if err:=claimUploadIdentity(ctx,tx,job,r.op,sr);err!=nil{return err}
		r, err = scanOp(tx.QueryRow(ctx, `
			UPDATE booru_upload_operations
			SET state = 'sending', send_count = send_count + 1, sends_since_reconcile = sends_since_reconcile + 1,
			    last_send_at = clock_timestamp(), last_fencing_token = $2, error_code = NULL, updated_at = now()
			WHERE id = $1
			RETURNING `+opColumns, r.op.ID, st.FencingToken))
		if err != nil {
			return mapErr(err)
		}
		op = r.op
		if err := setAttempt(ctx, tx, job, st, storage.StateUploading); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, job.ID, storage.EventUploading, map[string]any{
			"step_id": st.ID, "attempt": st.Attempt, "operation_id": op.ID, "booru_instance": op.Instance,
			"send": op.SendCount, "budget_send": r.budget, "max_sends": maxSends,
		})
		return err
	})
	if err != nil {
		return storage.Operation{}, mapErr(err)
	}
	if outcome != nil {
		return storage.Operation{}, outcome
	}
	return op, nil
}

// Observe records the evidence of a send or reconcile lookup
// (storage.Store): uncertain (storage uncertain, storage.uncertain event),
// uploaded with the post (storage verification_pending, storage.uploaded
// event; the post is bound only by CompleteStored; the first recorded
// provenance wins over later observations of the same post), failed
// (storage failed, storage.failed event), or pending: the last recorded
// send never left (pre-send outage, nothing created). Pending is accepted
// only for an operation in state sending; it withdraws that send
// (send_count and the per-budget count -1, so it does not use the
// max_sends budget), returns the operation and storage record to uncertain
// when an earlier send remains recorded and to pending otherwise, keeps
// the evidence and appends storage.send_withdrawn as the audit trail. Evidence is at most
// storage.MaxEvidenceBytes of JSON; larger evidence is rejected
// (jobs.ErrInvalidArgument). Evidence is recorded even when cancellation
// was requested (a send may have created a post). Refusals: an operation
// already uploaded with a different post (jobs.ErrConflict), a verified
// operation or stored record (jobs.ErrInvalidTransition), an unresolved
// operation (storage.ErrReconcileRequired).
func (s *StorageStore) Observe(ctx context.Context, l jobs.Lease, opID string, o storage.Observation) (storage.Operation, error) {
	if err := validObservation(o); err != nil {
		return storage.Operation{}, err
	}
	evidence, _ := checkEvidence(o.Evidence)
	var op storage.Operation
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		r, err := lockOp(ctx, tx, job, opID)
		if err != nil {
			return err
		}
		switch r.op.State {
		case storage.OpUnresolved:
			return fmt.Errorf("%w: upload operation is unresolved", storage.ErrReconcileRequired)
		case storage.OpVerified:
			return fmt.Errorf("%w: upload operation is already verified", jobs.ErrInvalidTransition)
		case storage.OpUploaded:
			if o.State != storage.OpUploaded || o.PostID != r.op.PostID {
				return fmt.Errorf("%w: upload operation already observed post %d", jobs.ErrConflict, r.op.PostID)
			}
		}
		if o.State == storage.OpPending && (r.op.State != storage.OpSending || r.op.SendCount < 1 || r.budget < 1) {
			return fmt.Errorf("%w: only a recorded send in progress (state sending) can be withdrawn; operation is %s",
				jobs.ErrInvalidTransition, r.op.State)
		}
		sr, err := lockStorage(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if sr.state == storage.StateStored {
			return fmt.Errorf("%w: asset revision is already stored", jobs.ErrInvalidTransition)
		}
		var stState storage.State
		var event string
		payload := map[string]any{"step_id": st.ID, "attempt": st.Attempt, "operation_id": r.op.ID,
			"booru_instance": r.op.Instance, "send_count": r.op.SendCount}
		var postID *int64
		var prov *string
		switch o.State {
		case storage.OpUploaded:
			stState, event = storage.StateVerificationPending, EventStorageUploaded
			p, pv := o.PostID, string(o.Provenance)
			postID, prov = &p, &pv
			payload["post_id"], payload["provenance"] = o.PostID, o.Provenance
		case storage.OpUncertain:
			stState, event = storage.StateUncertain, storage.EventUncertain
			payload["code"] = o.Code
		case storage.OpFailed:
			stState, event = storage.StateFailed, storage.EventFailed
			payload["code"] = o.Code
		case storage.OpPending:
			r, err = scanOp(tx.QueryRow(ctx, `
				UPDATE booru_upload_operations
				SET send_count = send_count - 1, sends_since_reconcile = sends_since_reconcile - 1,
				    state = CASE WHEN send_count - 1 > 0 THEN 'uncertain' ELSE 'pending' END,
				    error_code = $2, evidence = $3::jsonb, updated_at = now()
				WHERE id = $1
				RETURNING `+opColumns, r.op.ID, o.Code, evidence))
			if err != nil {
				return mapErr(err)
			}
			op = r.op
			stState = storage.StatePending
			if op.State == storage.OpUncertain {
				stState = storage.StateUncertain
			}
			if err := setAttempt(ctx, tx, job, st, stState); err != nil {
				return err
			}
			payload["code"], payload["send_count"], payload["state"] = o.Code, op.SendCount, op.State
			_, err = appendEvent(ctx, tx, job.ID, EventStorageSendWithdrawn, payload)
			return err
		}
		r, err = scanOp(tx.QueryRow(ctx, `
			UPDATE booru_upload_operations
			SET state = $2, external_post_id = CASE WHEN $2 = 'uploaded' THEN $3 ELSE external_post_id END,
			    provenance = CASE WHEN $2 <> 'uploaded' THEN provenance
			                      WHEN state = 'uploaded' AND provenance IS NOT NULL THEN provenance ELSE $4 END,
			    error_code = NULLIF($5, ''), evidence = $6::jsonb, updated_at = now()
			WHERE id = $1
			RETURNING `+opColumns, r.op.ID, string(o.State), postID, prov, o.Code, evidence))
		if err != nil {
			return mapErr(err)
		}
		op = r.op
		if err := setAttempt(ctx, tx, job, st, stState); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, job.ID, event, payload)
		return err
	})
	if err != nil {
		return storage.Operation{}, mapErr(err)
	}
	return op, nil
}

// Unresolved marks the operation and the storage record unresolved with a
// safe reason (at most MaxUnresolvedReason bytes, no control characters)
// and bounded evidence, and appends storage.unresolved (storage.Store). It
// is recorded even when cancellation was requested. A stored record is
// jobs.ErrInvalidTransition.
func (s *StorageStore) Unresolved(ctx context.Context, l jobs.Lease, opID, code, reason string, evidence json.RawMessage) error {
	if !storageCodeRe.MatchString(code) {
		return fmt.Errorf("%w: unresolved code %q", jobs.ErrInvalidArgument, code)
	}
	if err := checkReason(reason); err != nil {
		return err
	}
	ev, err := checkEvidence(evidence)
	if err != nil {
		return err
	}
	return mapErr(WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		r, err := lockOp(ctx, tx, job, opID)
		if err != nil {
			return err
		}
		if r.op.State == storage.OpVerified {
			return fmt.Errorf("%w: upload operation is already verified", jobs.ErrInvalidTransition)
		}
		sr, err := lockStorage(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if sr.state == storage.StateStored {
			return fmt.Errorf("%w: asset revision is already stored", jobs.ErrInvalidTransition)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE booru_upload_operations SET state = 'unresolved', error_code = $2, evidence = $3::jsonb, updated_at = now()
			WHERE id = $1`, r.op.ID, code, ev); err != nil {
			return mapErr(err)
		}
		if err := setAttempt(ctx, tx, job, st, storage.StateUnresolved); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE asset_storage SET unresolved_reason = $3 WHERE asset_id = $1 AND asset_revision = $2`,
			job.AssetID, job.AssetRevision, reason); err != nil {
			return mapErr(err)
		}
		_, err = appendEvent(ctx, tx, job.ID, storage.EventUnresolved, map[string]any{
			"step_id": st.ID, "attempt": st.Attempt, "operation_id": r.op.ID, "booru_instance": r.op.Instance,
			"code": code, "reason": reason, "send_count": r.op.SendCount,
		})
		return err
	}))
}

// CompleteStored is the ingestion commit (storage.Store). In one fenced
// transaction it upserts the post, binds it to the asset revision, records
// the verified content (transformed = stored digest differs from the upload
// digest) and the committing attempt, marks the operation verified,
// appends storage.stored (and storage.transformed) and succeeds the step
// (step.succeeded, job state refreshed like CompleteEmbedding).
//
// The provenance already observed on the operation (Observe uploaded) is
// kept; c.Provenance applies only when none was observed.
// StoredContent.PostStatus may be empty (only deleted is refused).
//
// A PNG record (media_type image/png) is bound only with stored content
// equal to the upload (Moebooru stores PNG byte-identical); otherwise
// jobs.ErrConflict and nothing changes.
//
// The operation must have observed the post (state uploaded, Observe) —
// or be verified for the idempotent replay of a stored record; any other
// state (pending, sending, uncertain, failed) is jobs.ErrInvalidTransition
// and an unresolved one storage.ErrReconcileRequired.
//
// One revision has at most one binding: a record already stored with the
// same post is a replay (the step succeeds, nothing is rebound); a record
// stored with a different post, or an operation that observed a different
// post, is jobs.ErrConflict and nothing changes. Concurrent completions of
// the same revision serialize on the storage row lock.
//
// If cancellation was requested, the binding and content are still recorded
// (a confirmed post is a storage fact), the step becomes canceled and
// jobs.ErrCanceled is returned. An invalidated input is
// jobs.ErrInputInvalidated (nothing changes; the observed post stays on the
// operation).
func (s *StorageStore) CompleteStored(ctx context.Context, l jobs.Lease, opID string, c storage.StoredContent) (storage.Record, error) {
	return s.completeStored(ctx,l,opID,c,nil)
}

func (s *StorageStore) CompleteExactReuse(ctx context.Context,l jobs.Lease,opID string,c storage.StoredContent, candidate storage.ExactCandidate)(storage.Record,error){
	return s.completeStored(ctx,l,opID,c,&candidate)
}

func (s *StorageStore) completeStored(ctx context.Context, l jobs.Lease, opID string, c storage.StoredContent, exact *storage.ExactCandidate) (storage.Record, error) {
	if err := validStored(c); err != nil {
		return storage.Record{}, err
	}
	var rec storage.Record
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		r, err := lockOp(ctx, tx, job, opID)
		if err != nil {
			return err
		}
		sr, err := lockStorage(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if sr.instance != r.op.Instance {
			return fmt.Errorf("%w: storage record belongs to booru instance %s", jobs.ErrConflict, sr.instance)
		}
		if exact != nil {
			if st.State == jobs.StateCancelRequested {outcome=jobs.ErrCanceled;return finishCanceled(ctx,tx,job,st)}
			if sr.state==storage.StateStored || (r.op.State!=storage.OpPending&&r.op.State!=storage.OpFailed) || r.op.SendCount!=0 {
				return jobs.ErrInvalidTransition
			}
			if err:=checkExactReuse(ctx,tx,job,r.op,sr,*exact,c);err!=nil{return err}
			// The identified post has just been read back. Persist the
			// observed binding atomically below, without a Booru send.
			r.op.State,r.op.PostID,r.provenance=storage.OpUploaded,c.PostID,storage.ProvenanceDuplicate
		}
		replay := false
		if sr.state != storage.StateStored {
			switch r.op.State {
			case storage.OpUnresolved:
				return fmt.Errorf("%w: upload operation is unresolved", storage.ErrReconcileRequired)
			case storage.OpFailed:
				return fmt.Errorf("%w: upload operation recorded that nothing was created", jobs.ErrInvalidTransition)
			case storage.OpUploaded, storage.OpVerified:
				if r.op.PostID != c.PostID {
					return fmt.Errorf("%w: upload operation observed post %d, not %d", jobs.ErrConflict, r.op.PostID, c.PostID)
				}
			default:
				// pending, sending, uncertain: no post was observed (Observe
				// uploaded) for this operation, so nothing may be bound.
				return fmt.Errorf("%w: upload operation is %s; a post must be observed before it is bound",
					jobs.ErrInvalidTransition, r.op.State)
			}
		} else {
			if r.op.State != storage.OpVerified && r.op.State != storage.OpUploaded {
				return fmt.Errorf("%w: upload operation is %s; the stored binding cannot be replayed through it",
					jobs.ErrInvalidTransition, r.op.State)
			}
			if sr.postID != c.PostID {
				return fmt.Errorf("%w: asset revision is already bound to post %d of %s; refusing to rebind it to post %d",
					jobs.ErrConflict, sr.postID, sr.instance, c.PostID)
			}
			if sr.storedSHA == nil || *sr.storedSHA != c.StoredSHA256 {
				return fmt.Errorf("%w: asset revision is already stored with different content", jobs.ErrConflict)
			}
			replay = true
		}
		// The first recorded provenance wins (e.g. created, observed before
		// a crash; the retrying handler passes reconciled).
		if r.op.State == storage.OpUploaded && r.provenance != "" {
			c.Provenance = r.provenance
		}
		transformed := c.StoredSHA256 != sr.uploadSHA
		if transformed && sr.mediaType == "image/png" {
			// Moebooru stores PNG byte-identical: different content is
			// another image, never a transformation (the handler reports it
			// unresolved before committing).
			return fmt.Errorf("%w: stored PNG content differs from the submitted bytes", jobs.ErrConflict)
		}
		if !replay {
			var postRow string
			if err := tx.QueryRow(ctx, `
				INSERT INTO booru_posts (booru_instance_id, external_post_id) VALUES ($1, $2)
				ON CONFLICT (booru_instance_id, external_post_id) DO UPDATE SET external_post_id = EXCLUDED.external_post_id
				RETURNING id::text`, string(r.op.Instance), c.PostID).Scan(&postRow); err != nil {
				return mapErr(err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE asset_storage
				SET state = 'stored', booru_post_id = $3, stored_sha256 = $4, stored_size = $5, booru_md5 = $6,
				    transformed = $7, provenance = $8, unresolved_reason = NULL, verified_at = clock_timestamp(),
				    job_id = $9, step_id = $10, attempt = $11, fencing_token = $12, updated_at = now()
				WHERE asset_id = $1 AND asset_revision = $2`,
				job.AssetID, job.AssetRevision, postRow, c.StoredSHA256[:], c.StoredSize, c.BooruMD5,
				transformed, string(c.Provenance), job.ID, st.ID, st.Attempt, st.FencingToken); err != nil {
				return mapErr(err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE booru_upload_operations
				SET state = 'verified', external_post_id = $2, provenance = $3, error_code = NULL, updated_at = now()
				WHERE id = $1`, r.op.ID, c.PostID, string(c.Provenance)); err != nil {
				return mapErr(err)
			}
			payload := map[string]any{"step_id": st.ID, "attempt": st.Attempt, "operation_id": r.op.ID,
				"booru_instance": r.op.Instance, "post_id": c.PostID, "provenance": c.Provenance,
				"upload_sha256": hex.EncodeToString(sr.uploadSHA[:]), "stored_sha256": hex.EncodeToString(c.StoredSHA256[:]),
				"booru_md5": c.BooruMD5, "transformed": transformed, "send_count": r.op.SendCount}
			if _, err := appendEvent(ctx, tx, job.ID, storage.EventStored, payload); err != nil {
				return err
			}
			if transformed {
				if _, err := appendEvent(ctx, tx, job.ID, storage.EventTransformed, map[string]any{
					"post_id": c.PostID, "upload_sha256": hex.EncodeToString(sr.uploadSHA[:]),
					"stored_sha256": hex.EncodeToString(c.StoredSHA256[:]), "stored_size": c.StoredSize,
				}); err != nil {
					return err
				}
			}
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: storage binding recorded, step canceled", jobs.ErrCanceled)
			if err := finishCanceled(ctx, tx, job, st); err != nil {
				return err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE job_steps SET state = 'succeeded', lease_owner = NULL, lease_expires_at = NULL,
				       error_category = NULL, error_code = NULL, error_message = NULL,
				       finished_at = now(), updated_at = now()
				WHERE id = $1`, st.ID); err != nil {
				return err
			}
			if _, err := appendEvent(ctx, tx, job.ID, EventStepSucceeded, map[string]any{
				"step_id": st.ID, "step": st.Name, "attempt": st.Attempt,
				"post_id": c.PostID, "result_reused": replay,
			}); err != nil {
				return err
			}
			if exact != nil {
				if err:=finishExactReuse(ctx,tx,job,*exact);err!=nil{return err}
			}
			if _, err := refreshJobState(ctx, tx, job.ID, job.State); err != nil {
				return err
			}
		}
		rec, err = readRecord(ctx, tx, job.AssetID, job.AssetRevision)
		return err
	})
	if err != nil {
		return storage.Record{}, mapErr(err)
	}
	if outcome != nil {
		return rec, outcome
	}
	return rec, nil
}

// --- Reader ---------------------------------------------------------------------

// recordSelect reads a storage record with its operation, bound post and
// whether the ingestion step of a storage job (p1-storage-v1 or
// p1-storage-v2) bound to the revision is still in progress. The step, not
// the job, is what matters: a p1-storage-v2 job whose ingestion ended
// (failed) may briefly keep a pending metadata step.
// storagePlanSQLList is jobs.StoragePlanVersions as a SQL literal list
// (constants only, never user input).
var storagePlanSQLList = "'" + strings.Join(jobs.StoragePlanVersions(), "', '") + "'"

var recordSelect = `
	SELECT s.asset_id::text, s.asset_revision, s.state, s.booru_instance_id,
	       coalesce(p.external_post_id, CASE WHEN o.state = 'uploaded' THEN o.external_post_id END, 0),
	       s.upload_sha256, s.upload_size, s.media_type, s.stored_sha256, s.stored_size, coalesce(s.booru_md5, ''),
	       s.transformed, coalesce(s.provenance, CASE WHEN o.state = 'uploaded' THEN o.provenance END, ''),
	       coalesce(s.unresolved_reason, ''), s.staging_released,
	       (SELECT ` + uploadDiscarded + ` FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
	        WHERE a.id = s.asset_id AND r.revision = s.asset_revision AND a.source_type = 'staged_upload'),
	       s.verified_at, s.created_at, s.updated_at,
	       coalesce(o.send_count, 0),
	       er.job_id IS NOT NULL,coalesce(visible.canonical_asset_id::text,''),coalesce(visible.canonical_revision,0),
	       EXISTS (SELECT 1 FROM jobs j JOIN job_steps st ON st.job_id = j.id
	               WHERE j.asset_id = s.asset_id AND j.asset_revision = s.asset_revision
	               AND j.plan_version IN (` + storagePlanSQLList + `)
	               AND st.name = '` + jobs.P1IngestionStep + `'
	               AND st.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded'))
	FROM asset_storage s
	LEFT JOIN booru_upload_operations o
	       ON o.asset_id = s.asset_id AND o.asset_revision = s.asset_revision AND o.booru_instance_id = s.booru_instance_id
	LEFT JOIN booru_posts p ON p.id = s.booru_post_id
	LEFT JOIN exact_upload_reuses er ON er.job_id=s.job_id
	LEFT JOIN exact_upload_reuses visible ON visible.job_id=s.job_id AND EXISTS(
		SELECT 1 FROM assets ca JOIN asset_revisions cr ON cr.asset_id=ca.id AND cr.revision=ca.current_revision
		JOIN asset_storage cst ON cst.asset_id=ca.id AND cst.asset_revision=cr.revision
		JOIN assets own ON own.id=s.asset_id
		WHERE ca.id=visible.canonical_asset_id AND ca.current_revision=visible.canonical_revision AND ca.generation=visible.canonical_generation
		AND ca.owner_principal=own.owner_principal AND ca.lifecycle='active' AND cr.lifecycle='active' AND cst.state='stored'
		AND cst.stored_sha256=s.stored_sha256 AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=ca.id AND (ai.quarantined OR ai.status<>'active'))
		AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=ca.id AND di.state='requested'))
	WHERE s.asset_id = $1 AND s.asset_revision = $2`

type recordRow struct {
	rec       storage.Record
	sendCount int
	jobActive bool
}

func scanRecord(row pgx.Row) (recordRow, error) {
	var r recordRow
	var up, stored []byte
	var discarded *bool
	err := row.Scan(&r.rec.AssetID, &r.rec.AssetRevision, &r.rec.State, &r.rec.Instance, &r.rec.PostID,
		&up, &r.rec.UploadSize, &r.rec.MediaType, &stored, &r.rec.StoredSize, &r.rec.BooruMD5,
		&r.rec.Transformed, &r.rec.Provenance, &r.rec.UnresolvedReason, &r.rec.StagingReleased, &discarded, &r.rec.VerifiedAt,
		&r.rec.CreatedAt, &r.rec.UpdatedAt, &r.sendCount, &r.rec.ExactReused,&r.rec.ResolvedAssetID,&r.rec.ResolvedRevision, &r.jobActive)
	if err != nil {
		return recordRow{}, wrapNotFound(err, "storage record")
	}
	r.rec.StagingDiscarded = discarded != nil && *discarded
	copy(r.rec.UploadSHA256[:], up)
	if stored != nil {
		var s [32]byte
		copy(s[:], stored)
		r.rec.StoredSHA256 = &s
	}
	return r, nil
}

// readRecord reads the raw record (no effective-state derivation).
func readRecord(ctx context.Context, tx pgx.Tx, assetID string, revision int) (storage.Record, error) {
	r, err := scanRecord(tx.QueryRow(ctx, recordSelect, assetID, revision))
	return r.rec, mapErr(err)
}

// EffectiveState derives the reported state of a record: a record that is
// not stored, failed or unresolved while no storage job's ingestion step on
// its revision is in progress (the job failed, was canceled or superseded) is
// unresolved when a send was recorded and failed otherwise. Rows are
// never rewritten by a read.
func EffectiveState(raw storage.State, sendCount int, jobActive bool) storage.State {
	switch raw {
	case storage.StateStored, storage.StateFailed, storage.StateUnresolved:
		return raw
	}
	if jobActive {
		return raw
	}
	if sendCount > 0 {
		return storage.StateUnresolved
	}
	return storage.StateFailed
}

func (r recordRow) effective() storage.Record {
	rec := r.rec
	eff := EffectiveState(rec.State, r.sendCount, r.jobActive)
	if eff != rec.State && eff == storage.StateUnresolved && rec.UnresolvedReason == "" {
		rec.UnresolvedReason = UnresolvedReasonJobEnded
	}
	rec.State = eff
	return rec
}

// ForRevision returns the storage record of an asset revision with its
// effective state (EffectiveState), or jobs.ErrNotFound when the revision
// has none (P0 inputs, or a storage job that never opened it).
func (s *StorageStore) ForRevision(ctx context.Context, assetID string, revision int) (storage.Record, error) {
	r, err := scanRecord(s.pool.QueryRow(ctx, recordSelect, assetID, revision))
	if err != nil {
		return storage.Record{}, mapErr(err)
	}
	return r.effective(), nil
}

// StagingDiscarded reports whether the staged input of a staged_upload
// revision was discarded without ever being sent (StagingStore.
// ReleaseStaged of a canceled or failed upload; also for a revision without
// a storage record). Unknown revisions are false.
func (s *StorageStore) StagingDiscarded(ctx context.Context, assetID string, revision int) (bool, error) {
	var discarded bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
		WHERE a.id = $1 AND r.revision = $2 AND a.source_type = 'staged_upload' AND `+uploadDiscarded+`)`,
		assetID, revision).Scan(&discarded)
	return discarded, mapErr(err)
}

// ForJob returns the storage record (ForRevision) of the asset revision a
// storage job (p1-storage-v1 or p1-storage-v2, jobs.StoresPermanently) is
// bound to; jobs.ErrNotFound for an unknown job, a job of another plan
// (including p1-metadata-refresh-v1, which stores nothing) or a revision
// without a record.
func (s *StorageStore) ForJob(ctx context.Context, jobID string) (storage.Record, error) {
	var assetID, plan string
	var revision int
	err := s.pool.QueryRow(ctx, `SELECT asset_id::text, asset_revision, plan_version FROM jobs WHERE id = $1`, jobID).
		Scan(&assetID, &revision, &plan)
	if err != nil {
		return storage.Record{}, mapErr(wrapNotFound(err, "job"))
	}
	if !jobs.StoresPermanently(plan) {
		return storage.Record{}, fmt.Errorf("%w: job %s has no storage step", jobs.ErrNotFound, jobID)
	}
	return s.ForRevision(ctx, assetID, revision)
}

// OperationFor returns the upload operation of an asset revision on an
// instance, or jobs.ErrNotFound (read-only; diagnostics and tests).
func (s *StorageStore) OperationFor(ctx context.Context, assetID string, revision int, instance booru.InstanceID) (storage.Operation, error) {
	r, err := scanOp(s.pool.QueryRow(ctx, `SELECT `+opColumns+` FROM booru_upload_operations
		WHERE asset_id = $1 AND asset_revision = $2 AND booru_instance_id = $3`, assetID, revision, string(instance)))
	if err != nil {
		return storage.Operation{}, mapErr(err)
	}
	return r.op, nil
}

// --- operator reconcile and retry gate ------------------------------------------

// storageNeedsReconcile reports whether a storage record (state, recorded
// sends) may hide a created post: unresolved, or not stored/failed after a
// send. An explicit retry of such a job needs ReconcileStorage.
func storageNeedsReconcile(state storage.State, sendCount int) bool {
	if state == storage.StateUnresolved {
		return true
	}
	return state != storage.StateStored && state != storage.StateFailed && sendCount > 0
}

// reconcileApplicable reports whether an operator reconcile applies to a
// storage record (raw state, recorded sends, whether an operation already
// observed its post) of a storage job whose ingestion step has ended: the
// effective state is uncertain or unresolved, or the record is neither
// stored nor failed after a send (a send may have created a post), or the
// post is known but not yet verified. A failed or pending storage without
// any recorded send, or no record at all, has nothing to reconcile (plain
// retry).
func reconcileApplicable(raw storage.State, sendCount int, postKnown bool) bool {
	switch EffectiveState(raw, sendCount, false) {
	case storage.StateUncertain, storage.StateUnresolved:
		return true
	}
	if raw == "" || raw == storage.StateStored {
		return false
	}
	return postKnown || (raw != storage.StateFailed && sendCount > 0)
}

// storageGate refuses (storage.ErrReconcileRequired) an explicit retry of a
// storage job (p1-storage-v1 or p1-storage-v2) whose storage may hide a
// created post. A p1-storage-v2 job whose storage is stored (only its
// metadata step failed) passes.
func storageGate(ctx context.Context, tx pgx.Tx, j jobs.Job) error {
	if !jobs.StoresPermanently(j.PlanVersion) {
		return nil
	}
	var state storage.State
	var sends int
	err := tx.QueryRow(ctx, `
		SELECT s.state, coalesce(o.send_count, 0) FROM asset_storage s
		LEFT JOIN booru_upload_operations o
		       ON o.asset_id = s.asset_id AND o.asset_revision = s.asset_revision AND o.booru_instance_id = s.booru_instance_id
		WHERE s.asset_id = $1 AND s.asset_revision = $2`, j.AssetID, j.AssetRevision).Scan(&state, &sends)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if storageNeedsReconcile(state, sends) {
		return fmt.Errorf("%w: storage is %s after %d recorded sends; use the storage reconcile action",
			storage.ErrReconcileRequired, EffectiveState(state, sends, false), sends)
	}
	return nil
}

// stagingReleased reports whether the staged input of a staged_upload
// revision was released (its bytes live only in the Booru). Evaluated in
// its own statement after the caller's share locks on the asset and
// revision, so it sees a release committed before the locks were granted.
func stagingReleased(ctx context.Context, tx pgx.Tx, assetID string, revision int) (bool, error) {
	var released bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2
		AND staging_released)`, assetID, revision).Scan(&released)
	return released, err
}

// ReconcileStorage is the operator's acknowledged reconcile of a storage
// job (p1-storage-v1 or p1-storage-v2) whose ingestion step ended failed
// before its storage was stored; a canceled job is refused with jobs.ErrCanceled and never
// revived (the caller has the admin role and the explicit
// duplicate-risk acknowledgement; actor is the acknowledging principal and
// is recorded). In one transaction it re-arms the step like Retry (pending,
// fresh attempt and redispatch budget, job.retried and step.reset events,
// retry_count+1 bounded by jobs.MaxJobRetries; the metadata step of a
// p1-storage-v2 job, canceled because its ingestion dependency failed or
// was canceled, is reset with it), grants a fresh send budget
// (sends_since_reconcile = 0, reconcile_count+1; send_count stays
// cumulative), sets the operation and storage record back to uncertain
// when a send was ever recorded (the next attempt reconciles before any
// send) or pending otherwise, and appends storage.reconcile_requested
// {actor}. An operation that already observed its post (uploaded) and
// its verification_pending record are left unchanged, so the next attempt
// only verifies and binds that post.
//
// It applies only when the storage may hide a created post
// (reconcileApplicable): a failed or pending storage without any recorded
// send, or a job whose ingestion never opened its storage, is
// jobs.ErrInvalidTransition (use a plain retry). The cancel request is
// cleared only once every check passed.
//
// Refusals (nothing changes): jobs.ErrNotFound (unknown job),
// jobs.ErrInvalidTransition (not a storage job, ingestion step not
// failed/canceled, storage already stored, reconcile not applicable,
// retry limit),
// jobs.ErrInputInvalidated (superseded step, inactive input), and
// jobs.ErrInvalidArgument only for an invalid actor (a caller bug).
func (s *JobStore) ReconcileStorage(ctx context.Context, jobID, actor string) (jobs.Job, error) {
	if !actorPrincipal.MatchString(actor) {
		return jobs.Job{}, fmt.Errorf("%w: reconcile actor must be a principal", jobs.ErrInvalidArgument)
	}
	var job jobs.Job
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		j, err := getJob(ctx, tx, jobID, true)
		if err != nil {
			return err
		}
		if !jobs.StoresPermanently(j.PlanVersion) {
			return fmt.Errorf("%w: job %s is not a storage job", jobs.ErrInvalidTransition, jobID)
		}
		if j.RetryCount >= jobs.MaxJobRetries {
			return fmt.Errorf("%w: job reached the retry limit of %d", jobs.ErrInvalidTransition, jobs.MaxJobRetries)
		}
		rows, err := tx.Query(ctx, stepSelect+" WHERE job_id = $1 ORDER BY created_at, name FOR UPDATE", jobID)
		if err != nil {
			return err
		}
		steps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Step, error) { return scanStep(r) })
		if err != nil {
			return err
		}
		var reset, dependents []jobs.Step
		for _, st := range steps {
			switch {
			case st.State == jobs.StateSuperseded:
				return fmt.Errorf("%w: step %s was superseded", jobs.ErrInputInvalidated, st.Name)
			case st.Name != jobs.P1IngestionStep:
				// A dependent (the p1-storage-v2 metadata step) settled
				// because the ingestion failed or was canceled runs again
				// after it; other states are left as they are.
				if st.State == jobs.StateCanceled && jobs.CanRetryReset(st) {
					dependents = append(dependents, st)
				}
				continue
			case st.State == jobs.StateFailed || st.State == jobs.StateCanceled:
				reset = append(reset, st)
			default:
				return fmt.Errorf("%w: step %s is %s; only a failed or canceled ingestion is reconciled",
					jobs.ErrInvalidTransition, st.Name, st.State)
			}
		}
		if len(reset) == 0 {
			return fmt.Errorf("%w: job has no ingestion step to reconcile", jobs.ErrInvalidTransition)
		}
		active, err := inputActive(ctx, tx, j)
		if err != nil {
			return err
		}
		if !active {
			return fmt.Errorf("%w: bound input revision is no longer active", jobs.ErrInputInvalidated)
		}
		// Operation(s) first, then the storage record (store lock order).
		rows, err = tx.Query(ctx, `SELECT id::text, send_count, state FROM booru_upload_operations
			WHERE asset_id = $1 AND asset_revision = $2 ORDER BY id FOR UPDATE`, j.AssetID, j.AssetRevision)
		if err != nil {
			return err
		}
		type opSends struct {
			id    string
			sends int
			state storage.OperationState
		}
		ops, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (opSends, error) {
			var o opSends
			err := r.Scan(&o.id, &o.sends, &o.state)
			return o, err
		})
		if err != nil {
			return err
		}
		prev := storage.State("")
		sends := 0
		postKnown := false
		for _, o := range ops {
			sends += o.sends
			if o.state == storage.OpUploaded || o.state == storage.OpVerified {
				postKnown = true
			}
		}
		var st string
		err = tx.QueryRow(ctx, `SELECT state FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2 FOR UPDATE`,
			j.AssetID, j.AssetRevision).Scan(&st)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return err
		default:
			prev = storage.State(st)
		}
		if prev == storage.StateStored {
			return fmt.Errorf("%w: storage is already stored", jobs.ErrInvalidTransition)
		}
		// A user's cancellation is respected: reconcile never revives a
		// canceled job. Its storage facts stay as recorded and its staged
		// input stays retained (operators dispose of it deliberately).
		if j.CancelRequestedAt != nil || j.State == jobs.StateCanceled {
			return fmt.Errorf("%w: the job was canceled; reconcile does not revive it", jobs.ErrCanceled)
		}
		if !reconcileApplicable(prev, sends, postKnown) {
			return fmt.Errorf("%w: storage is %s after %d recorded sends; nothing may hide a created post (use a plain retry)",
				jobs.ErrInvalidTransition, EffectiveState(prev, sends, false), sends)
		}
		// An operation whose post is already known (uploaded) keeps its
		// state and post: the next attempt only verifies and binds it
		// (never looks up or sends again). Every other operation goes back
		// to uncertain when a send was ever recorded (the next attempt
		// reconciles before any send), pending otherwise.
		for _, o := range ops {
			if _, err := tx.Exec(ctx, `
				UPDATE booru_upload_operations
				SET state = CASE WHEN state IN ('uploaded', 'verified') THEN state
				                 WHEN send_count > 0 THEN 'uncertain' ELSE 'pending' END,
				    error_code = CASE WHEN state IN ('uploaded', 'verified') THEN error_code END,
				    sends_since_reconcile = 0, reconcile_count = reconcile_count + 1, updated_at = now()
				WHERE id = $1`, o.id); err != nil {
				return mapErr(err)
			}
		}
		next := storage.StatePending
		switch {
		case postKnown && prev == storage.StateVerificationPending:
			next = prev // left as is: the verify-only path runs next
		case sends > 0:
			next = storage.StateUncertain
		}
		if prev != "" && next != prev {
			if _, err := tx.Exec(ctx, `UPDATE asset_storage SET state = $3, unresolved_reason = NULL, updated_at = now()
				WHERE asset_id = $1 AND asset_revision = $2`, j.AssetID, j.AssetRevision, next); err != nil {
				return mapErr(err)
			}
		}
		payload := map[string]any{"actor": actor, "send_count": sends, "acknowledge_duplicate_risk": true}
		if prev != "" {
			payload["previous_state"], payload["state"] = prev, next
		}
		if _, err := appendEvent(ctx, tx, jobID, storage.EventReconcile, payload); err != nil {
			return err
		}
		if err := resetSteps(ctx, tx, j, append(reset, dependents...)); err != nil {
			return err
		}
		job, err = getJob(ctx, tx, jobID, false)
		return err
	})
	if err != nil {
		return jobs.Job{}, mapErr(err)
	}
	return job, nil
}
