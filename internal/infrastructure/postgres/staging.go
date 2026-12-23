package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// MaxStagedLookup bounds the storage references of one LookupStaged call
// and the rows of one ListReleasable call.
const MaxStagedLookup = 1000

// nonTerminalJob is true for a job bound to the revision r of asset a whose
// aggregate state is not terminal. A failed job is terminal here: it is
// retried only explicitly, and only while its input is still active.
const nonTerminalJob = `EXISTS (SELECT 1 FROM jobs j WHERE j.asset_id = a.id AND j.asset_revision = r.revision
	AND j.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded'))`

// idleSince is the later of the revision's creation and the last change of
// any job bound to it (database time).
const idleSince = `greatest(r.created_at, coalesce((SELECT max(j.updated_at) FROM jobs j
	WHERE j.asset_id = a.id AND j.asset_revision = r.revision), r.created_at))`

var errStagedReplay = errors.New("postgres: staged upload replay")

// CreateStaged registers a staged input as a new asset (revision 1,
// source key = storage reference, owned by the job's principal) and accepts the job built for it by build
// in one transaction, so a job exists exactly when its input is registered.
//
// The source type must be staged_mock (P0 mock upload, plan
// p0-embedding-v1) or staged_upload (retained upload for permanent storage,
// plan p1-storage-v1 or p1-storage-v2); a mismatch is
// jobs.ErrInvalidArgument. The metadata refresh plan is never accepted with
// an upload (JobStore.CreateMetadataRefresh creates it). The
// storage record of a staged_upload input is created by the ingestion
// worker (StorageStore.Open).
//
// Idempotency follows Create: an existing job under the same (principal,
// scope, key) is returned with created=false when its request hash equals
// the new job's, and jobs.ErrConflict otherwise; a concurrent request with
// the same key creates exactly one job. In both cases the transaction is
// rolled back, so the caller's file stays unregistered and can be removed.
func (s *JobStore) CreateStaged(ctx context.Context, c jobs.AssetContent, build func(assetID string, revision int) (jobs.NewJob, error)) (job jobs.Job, created bool, err error) {
	return s.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, build)
}

// CreateStagedWithin is CreateStaged bounded by the uploading principal's
// staging quota q (the zero quota bounds nothing). After the replay check,
// under a transaction-scoped advisory lock of the principal (so concurrent
// uploads of one principal serialize here and each sees the others'
// committed inputs), the principal's retained staged inputs
// (StagedUsage) plus this one must fit q; otherwise the transaction is
// rolled back with jobs.ErrStagingPrincipalQuotaExceeded and the caller
// removes its file. A replay is never refused by the quota.
func (s *JobStore) CreateStagedWithin(ctx context.Context, c jobs.AssetContent, q jobs.StagingQuota, build func(assetID string, revision int) (jobs.NewJob, error)) (job jobs.Job, created bool, err error) {
	if !c.SourceType.Staged() {
		return jobs.Job{}, false, fmt.Errorf("%w: staged content must have source type %s or %s",
			jobs.ErrInvalidArgument, jobs.SourceStagedMock, jobs.SourceStagedUpload)
	}
	if err := c.Validate(); err != nil {
		return jobs.Job{}, false, err
	}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var id string
		if err := tx.QueryRow(ctx, `INSERT INTO assets (source_type, source_key) VALUES ($1, $2) RETURNING id`,
			c.SourceType, c.StorageRef).Scan(&id); err != nil {
			return mapErr(fmt.Errorf("postgres: insert staged asset: %w", err))
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref)
			VALUES ($1, 1, $2, $3, $4)`, id, c.SHA256[:], c.Size, c.StorageRef); err != nil {
			return mapErr(fmt.Errorf("postgres: insert staged asset revision: %w", err))
		}
		nj, err := build(id, 1)
		if err != nil {
			return err
		}
		if err := nj.Validate(); err != nil {
			return err
		}
		if nj.AssetID != id || nj.AssetRevision != 1 {
			return fmt.Errorf("%w: staged job must be bound to the new asset revision", jobs.ErrInvalidArgument)
		}
		if !jobs.PlanAcceptsSource(nj.PlanVersion, c.SourceType) {
			return fmt.Errorf("%w: %w: plan %s cannot be bound to a %s input (staged_upload requires one of %s)",
				jobs.ErrInvalidArgument, jobs.ErrPlanSourceMismatch, nj.PlanVersion, c.SourceType,
				strings.Join(jobs.StoragePlanVersions(), ", "))
		}
		if !jobs.IsUploadPlan(nj.PlanVersion) {
			return fmt.Errorf("%w: plan %s is not accepted with an upload", jobs.ErrInvalidArgument, nj.PlanVersion)
		}
		// The uploading principal owns the input: only it (or an admin)
		// may bind it to further jobs (JobStore.Create).
		if _, err := tx.Exec(ctx, `UPDATE assets SET owner_principal = $2 WHERE id = $1`, id, nj.Principal); err != nil {
			return mapErr(fmt.Errorf("postgres: set staged asset owner: %w", err))
		}
		existing, found, err := findJobByKey(ctx, tx, nj)
		if err != nil {
			return err
		}
		if found {
			job = existing
			return errStagedReplay
		}
		if !q.Unlimited() {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
				stagingQuotaLockPrefix+nj.Principal); err != nil {
				return mapErr(fmt.Errorf("postgres: lock staging quota of principal: %w", err))
			}
			// A new statement after the lock: under READ COMMITTED it
			// sees every input of the principal committed before the
			// lock was granted. The new asset is excluded (not yet
			// counted) and added as size.
			u, err := stagedUsage(ctx, tx, nj.Principal, id)
			if err != nil {
				return err
			}
			if !q.Admits(u, c.Size) {
				return fmt.Errorf("%w: %d bytes in %d files retained", jobs.ErrStagingPrincipalQuotaExceeded, u.Bytes, u.Files)
			}
		}
		var inserted bool
		job, inserted, err = insertJob(ctx, tx, nj, 1)
		if err != nil {
			return err
		}
		if !inserted {
			return errStagedReplay
		}
		created = true
		return nil
	})
	if errors.Is(err, errStagedReplay) {
		return job, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, err
	}
	return job, created, nil
}

// StagingStore reads and releases staged inputs for staging cleanup:
// staged_mock inputs (P0, released after their jobs ended) and staged_upload
// inputs (P1, released only after verified permanent storage).
type StagingStore struct {
	pool *pgxpool.Pool
}

// NewStagingStore returns a StagingStore using pool.
func NewStagingStore(pool *pgxpool.Pool) *StagingStore { return &StagingStore{pool: pool} }

// LookupStaged returns the staged revisions registered under the given
// storage references (at most MaxStagedLookup), keyed by reference.
// References without a staged revision are absent from the map.
//
// For a staged_mock revision Active means the asset and revision are
// active. A staged_upload revision may be the only copy of the user's
// image, so it reports Active (retained) until its staged input was
// released after verified storage or discarded (uploadRetained), whatever
// its lifecycle otherwise: the orphan sweep never removes a retained
// staged_upload file.
func (s *StagingStore) LookupStaged(ctx context.Context, refs []string) (map[string]jobs.StagedRevision, error) {
	if len(refs) > MaxStagedLookup {
		return nil, fmt.Errorf("%w: at most %d references per lookup", jobs.ErrInvalidArgument, MaxStagedLookup)
	}
	out := make(map[string]jobs.StagedRevision, len(refs))
	if len(refs) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT a.id::text, r.revision, r.storage_ref,
		       CASE WHEN a.source_type = 'staged_upload' THEN `+uploadRetained+`
		            ELSE a.lifecycle = 'active' AND r.lifecycle = 'active' END,
		       `+nonTerminalJob+`, r.created_at
		FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
		WHERE a.source_type IN ('staged_mock', 'staged_upload') AND a.source_key = ANY ($1) AND r.storage_ref = a.source_key`, refs)
	if err != nil {
		return nil, mapErr(err)
	}
	list, err := pgx.CollectRows(rows, scanStaged)
	if err != nil {
		return nil, mapErr(err)
	}
	for _, sr := range list {
		// Should two inputs ever share a reference, the retaining one wins.
		if prev, ok := out[sr.StorageRef]; ok && (prev.Active || prev.Referenced) {
			continue
		}
		out[sr.StorageRef] = sr
	}
	return out, nil
}

// uploadReleasable is true for a staged_upload revision r of asset a whose
// storage record s is stored and verified, not yet released, and (unless
// releaseTransformed) not transformed. An unknown transformed flag counts
// as transformed.
const uploadReleasable = `(s.state = 'stored' AND s.verified_at IS NOT NULL AND NOT s.staging_released
	AND (NOT coalesce(s.transformed, true) OR %s::boolean)
	AND (a.lifecycle<>'receipt' OR EXISTS(SELECT 1 FROM exact_upload_reuses er JOIN assets ca ON ca.id=er.canonical_asset_id
	JOIN asset_revisions cr ON cr.asset_id=ca.id AND cr.revision=ca.current_revision
	JOIN asset_storage cst ON cst.asset_id=ca.id AND cst.asset_revision=cr.revision
	WHERE er.job_id=s.job_id AND ca.generation=er.canonical_generation AND ca.current_revision=er.canonical_revision
	AND ca.lifecycle='active' AND cr.lifecycle='active' AND cst.state='stored' AND cst.stored_sha256=s.stored_sha256
	AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=ca.id AND (ai.quarantined OR ai.status<>'active'))
	AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=ca.id AND di.state='requested'))))`

// uploadNeverSent is true when no upload operation of revision r of asset
// a may have reached the Booru: every operation (if any) has send_count 0
// and is pending or failed — never sending, uncertain, uploaded, verified
// or unresolved. A send withdrawn as pre-send (storage.Observation
// pending) is not counted.
const uploadNeverSent = `NOT EXISTS (SELECT 1 FROM booru_upload_operations o
	WHERE o.asset_id = a.id AND o.asset_revision = r.revision AND (o.send_count > 0 OR o.state NOT IN ('pending', 'failed')))`

// uploadDiscardable is true for a staged_upload revision r of asset a
// (storage record s, LEFT JOINed) that is still active, whose jobs all
// ended canceled or failed (at least one job), whose storage record is
// absent or pending/failed (never stored or released) and that never sent
// anything (uploadNeverSent). Such an input can never reach the Booru
// without an explicit retry, so it is released (discarded) once idle for
// discardWindow like a staged_mock input.
const uploadDiscardable = `(a.lifecycle = 'active' AND r.lifecycle = 'active'
	AND (s.asset_id IS NULL OR (s.state IN ('pending', 'failed') AND NOT s.staging_released))
	AND EXISTS (SELECT 1 FROM jobs j WHERE j.asset_id = a.id AND j.asset_revision = r.revision)
	AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.asset_id = a.id AND j.asset_revision = r.revision
	                AND j.state NOT IN ('failed', 'canceled'))
	AND ` + uploadNeverSent + `)`

// failedJobBound is true when a job bound to revision r of asset a ended
// failed.
const failedJobBound = `EXISTS (SELECT 1 FROM jobs j WHERE j.asset_id = a.id AND j.asset_revision = r.revision
	AND j.state = 'failed')`

// discardWindow is the idle time (in microseconds, a SQL expression) a
// never-sent staged_upload input (uploadDiscardable) must reach before it
// is discarded: the failed-unsent retention (bound as %[2]s) when any job
// bound to it failed, so an operator can still fix the Booru (credentials,
// endpoint, a missing ingestion worker) and retry, and the staging
// retention (bound as %[1]s) when every bound job was canceled. The same
// expression is used by ListReleasable and by the locked re-check of
// discardUnsent.
const discardWindow = `(CASE WHEN ` + failedJobBound + ` THEN %[2]s::bigint ELSE %[1]s::bigint END)`

// idleFor is true when the revision r of asset a (storage record s, LEFT
// JOINed) was idle (idleSince and the storage record's last change,
// database time) for at least the window (a SQL expression in
// microseconds).
const idleFor = `greatest(` + idleSince + `, coalesce(s.updated_at, r.created_at)) <= now() - (%s)::bigint * interval '1 microsecond'`

// uploadDiscarded is true for a staged_upload revision r of asset a whose
// staged input was discarded (ReleaseStaged of an uploadDiscardable
// input): the asset is deleted, the revision invalidated and nothing was
// ever sent. Only the discard (or an operator doing the same by hand)
// produces that combination for a staged_upload asset.
const uploadDiscarded = `(a.lifecycle = 'deleted' AND r.lifecycle = 'invalidated' AND ` + uploadNeverSent + `)`

// uploadRetained is true while the file of a staged_upload revision r of
// asset a is retained: neither released after verified storage nor
// discarded.
const uploadRetained = `(NOT coalesce((SELECT st.staging_released FROM asset_storage st
	WHERE st.asset_id = a.id AND st.asset_revision = r.revision), false) AND NOT ` + uploadDiscarded + `)`

// stagingQuotaLockPrefix namespaces the advisory lock key of a principal's
// staging quota (CreateStagedWithin).
const stagingQuotaLockPrefix = "booeluo.staging_quota:"

// stagedUsage sums the principal's staged inputs whose files are retained
// (staged_mock: asset and revision active; staged_upload: uploadRetained),
// excluding the asset except (empty: none).
func stagedUsage(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, principal, except string) (jobs.StagingUsage, error) {
	var u jobs.StagingUsage
	var exceptID *string
	if except != "" {
		exceptID = &except
	}
	err := q.QueryRow(ctx, `
		SELECT coalesce(sum(r.size_bytes), 0), count(*)
		FROM assets a JOIN asset_revisions r ON r.asset_id = a.id AND r.storage_ref = a.source_key
		WHERE a.owner_principal = $1 AND ($2::uuid IS NULL OR a.id <> $2::uuid)
		  AND ((a.source_type = 'staged_mock' AND a.lifecycle = 'active' AND r.lifecycle = 'active')
		       OR (a.source_type = 'staged_upload' AND `+uploadRetained+`))`, principal, exceptID).Scan(&u.Bytes, &u.Files)
	return u, mapErr(err)
}

// StagedUsage returns what the principal holds in staging (its staged
// inputs whose files are retained; see CreateStagedWithin). It is a
// lock-free read for an early check before an upload is streamed; the
// accepting transaction decides.
func (s *JobStore) StagedUsage(ctx context.Context, principal string) (jobs.StagingUsage, error) {
	return stagedUsage(ctx, s.pool, principal, "")
}

// ListReleasable returns up to limit (<= MaxStagedLookup) releasable staged
// revisions, idle for at least retention (database time; never-sent
// uploads with a failed job: failedUnsentRetention), ordered by
// (creation time, asset ID), starting after the cursor when one is given:
//
//   - staged_mock: active, no non-terminal job references it, no job bound
//     to it changed and it was not created within retention.
//   - staged_upload: stored and verified in the Booru, not released, not
//     transformed unless releaseTransformed (api.uploads.cleanup.
//     release_transformed; default false keeps transformed inputs until a
//     retention policy is approved), no non-terminal
//     job references it, and neither a bound job nor the storage record
//     changed within retention. Uploading, uncertain,
//     verification_pending and unresolved inputs are never listed.
//   - staged_upload, never sent (uploadDiscardable): active, every bound
//     job ended canceled or failed, no upload operation ever sent
//     anything (send_count 0, never sending, uncertain, uploaded, verified
//     or unresolved), the storage record absent, pending or failed, and
//     idle for retention when every bound job was canceled, or for
//     failedUnsentRetention (api.uploads.cleanup.failed_unsent_retention,
//     >= retention) when any bound job failed: a failure without a send
//     (Booru credentials or endpoint misconfigured, no ingestion worker
//     until the attempts ran out) may be fixed by the operator and
//     retried, and the input may be the user's only copy. ReleaseStaged
//     discards it.
func (s *StagingStore) ListReleasable(ctx context.Context, retention, failedUnsentRetention time.Duration, releaseTransformed bool, after *jobs.StagedCursor, limit int) ([]jobs.StagedRevision, error) {
	if limit < 1 || limit > MaxStagedLookup {
		return nil, fmt.Errorf("%w: limit must be 1..%d", jobs.ErrInvalidArgument, MaxStagedLookup)
	}
	if err := checkRetention(retention, failedUnsentRetention); err != nil {
		return nil, err
	}
	var afterTime *time.Time
	var afterID *string
	if after != nil {
		afterTime, afterID = &after.CreatedAt, &after.AssetID
	}
	rows, err := s.pool.Query(ctx, `
		SELECT a.id::text, r.revision, r.storage_ref, true, false, r.created_at
		FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
		LEFT JOIN asset_storage s ON s.asset_id = r.asset_id AND s.asset_revision = r.revision
		WHERE ((a.source_type = 'staged_mock' AND a.lifecycle = 'active' AND r.lifecycle = 'active'
		        AND `+fmt.Sprintf(idleFor, "$1")+`)
		       OR (a.source_type = 'staged_upload' AND r.storage_ref = a.source_key
		           AND ((`+fmt.Sprintf(uploadReleasable, "$5")+` AND `+fmt.Sprintf(idleFor, "$1")+`)
		                OR (`+uploadDiscardable+` AND `+fmt.Sprintf(idleFor, fmt.Sprintf(discardWindow, "$1", "$6"))+`))))
		  AND NOT `+nonTerminalJob+`
		  AND ($3::timestamptz IS NULL OR (r.created_at, a.id) > ($3::timestamptz, $4::uuid))
		ORDER BY r.created_at, a.id
		LIMIT $2`, retention.Microseconds(), limit, afterTime, afterID, releaseTransformed, failedUnsentRetention.Microseconds())
	if err != nil {
		return nil, mapErr(err)
	}
	list, err := pgx.CollectRows(rows, scanStaged)
	return list, mapErr(err)
}

// checkRetention validates the staging retentions: retention positive and
// failedUnsentRetention at least retention.
func checkRetention(retention, failedUnsentRetention time.Duration) error {
	if retention <= 0 || failedUnsentRetention < retention {
		return fmt.Errorf("%w: retention must be positive and the failed-unsent retention at least the retention", jobs.ErrInvalidArgument)
	}
	return nil
}

func scanStaged(r pgx.CollectableRow) (jobs.StagedRevision, error) {
	var sr jobs.StagedRevision
	err := r.Scan(&sr.AssetID, &sr.Revision, &sr.StorageRef, &sr.Active, &sr.Referenced, &sr.CreatedAt)
	return sr, err
}

// ReleaseStaged ends the retention of a staged revision so its file may be
// deleted. released is false when any condition does not hold (nothing
// changes). releaseTransformed applies to staged_upload inputs only (see
// ListReleasable); staged_mock inputs ignore it.
//
// staged_mock: under the asset and revision row locks it re-checks that the
// asset is still active, not referenced by a non-terminal job and idle for
// at least retention, then marks the revision invalidated and the asset
// deleted (bumping the generation). From then on no job can be created for
// it and a failed job bound to it can no longer be retried
// (jobs.ErrInputInvalidated).
//
// staged_upload: under the locks of the job that stored it, the asset and
// revision rows and the storage record it re-checks the ListReleasable
// conditions (stored, verified, not released, transformed only with
// releaseTransformed, no non-terminal job, idle for at least
// retention), then sets asset_storage.staging_released and appends
// staging.released to that job. The asset is not deleted and its generation
// is unchanged (it lives on, Booru-backed); new jobs and retries on the
// revision are refused (jobs.ErrInputInvalidated) because its staged bytes
// are gone. Uncertain and unresolved inputs, and inputs whose upload sent
// anything, are never released.
//
// staged_upload never sent (discardUnsent): a canceled or failed upload
// whose operations never sent anything is discarded like a staged_mock
// input once idle for retention (every bound job canceled) or for
// failedUnsentRetention (any bound job failed) (revision invalidated, asset deleted,
// staging.discarded appended to its jobs); a later retry or reconcile is
// refused with jobs.ErrInputInvalidated.
//
// Lock order: (job,) assets row, then asset_revisions row (as
// InvalidateRevision, Create and Retry), then the storage record (as the
// storage store), so it serializes with a concurrent Create, Retry,
// CompleteStored or ReconcileStorage: a job that commits first is seen as
// referencing the revision; one that commits later sees the released or
// inactive revision.
func (s *StagingStore) ReleaseStaged(ctx context.Context, assetID string, revision int, retention, failedUnsentRetention time.Duration, releaseTransformed bool) (released bool, err error) {
	if err := checkRetention(retention, failedUnsentRetention); err != nil {
		return false, err
	}
	var st string
	if err := s.pool.QueryRow(ctx, `SELECT source_type FROM assets WHERE id = $1`, assetID).Scan(&st); err != nil {
		return false, mapErr(wrapNotFound(err, "asset"))
	}
	if st == string(jobs.SourceStagedUpload) {
		return s.releaseUpload(ctx, assetID, revision, retention, failedUnsentRetention, releaseTransformed)
	}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var st string
		if err := tx.QueryRow(ctx, `SELECT source_type FROM assets WHERE id = $1 FOR UPDATE`, assetID).Scan(&st); err != nil {
			return wrapNotFound(err, "asset")
		}
		if st != string(jobs.SourceStagedMock) {
			return fmt.Errorf("%w: asset %s is not a staged input", jobs.ErrInvalidArgument, assetID)
		}
		var one int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM asset_revisions WHERE asset_id = $1 AND revision = $2 FOR UPDATE`,
			assetID, revision).Scan(&one); err != nil {
			return wrapNotFound(err, "asset revision")
		}
		// Evaluated after both locks are held, in a new statement (and so,
		// under READ COMMITTED, a new snapshot that includes every job
		// committed before the locks were granted).
		var ok bool
		err := tx.QueryRow(ctx, `
			SELECT a.lifecycle = 'active' AND r.lifecycle = 'active' AND NOT `+nonTerminalJob+`
			       AND `+idleSince+` <= now() - $3 * interval '1 microsecond'
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			WHERE a.id = $1 AND r.revision = $2`, assetID, revision, retention.Microseconds()).Scan(&ok)
		if err != nil {
			return wrapNotFound(err, "asset revision")
		}
		if !ok {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1 AND revision = $2`,
			assetID, revision); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE assets SET lifecycle = 'deleted', generation = generation + 1, updated_at = now() WHERE id = $1`,
			assetID); err != nil {
			return err
		}
		released = true
		return nil
	})
	if err != nil {
		return false, mapErr(err)
	}
	return released, nil
}

// releaseUpload is ReleaseStaged for a staged_upload revision: a stored
// one is released (releaseStored), any other one may be discarded
// (discardUnsent); both re-check everything under their locks.
func (s *StagingStore) releaseUpload(ctx context.Context, assetID string, revision int, retention, failedUnsentRetention time.Duration, releaseTransformed bool) (bool, error) {
	var state *string
	err := s.pool.QueryRow(ctx, `SELECT state FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2`,
		assetID, revision).Scan(&state)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, mapErr(err)
	}
	if state != nil && *state == string(storage.StateStored) {
		return s.releaseStored(ctx, assetID, revision, retention, releaseTransformed)
	}
	return s.discardUnsent(ctx, assetID, revision, retention, failedUnsentRetention)
}

// discardUnsent releases the staged input of a staged_upload revision
// that never reached the Booru (uploadDiscardable): its jobs ended
// canceled or failed and no upload operation ever sent anything.
//
// Lock order, the same as Retry, ReconcileStorage and the fenced
// ingestion checkpoints (MarkSending): the jobs bound to the revision (in
// ID order), the assets row, the asset_revisions row, the upload
// operations (in ID order), then the storage record. After every lock is
// held a new statement re-checks uploadDiscardable and the idle time against
// discardWindow (retention, or failedUnsentRetention when a bound job
// failed; the same expression as ListReleasable); then
// the revision is invalidated, the asset deleted (generation bumped) and
// staging.discarded appended to each bound job. So:
//   - a Retry or ReconcileStorage that commits first makes its job
//     non-terminal (or its operation sent): the input is kept;
//   - one that commits later sees the inactive input and fails with
//     jobs.ErrInputInvalidated (422 input_invalidated); no attempt can
//     start (Open and MarkSending require an active input and a live
//     lease, and a terminal job has none);
//   - a stale ingestion attempt's MarkSending is fenced by its terminal
//     step (and the inactive input) whichever commits first.
//
// Nothing that may have reached the Booru (any send, uncertain, uploaded,
// verified or unresolved operation, or a stored record) is discarded.
func (s *StagingStore) discardUnsent(ctx context.Context, assetID string, revision int, retention, failedUnsentRetention time.Duration) (released bool, err error) {
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id::text FROM jobs WHERE asset_id = $1 AND asset_revision = $2 ORDER BY id FOR UPDATE`,
			assetID, revision)
		if err != nil {
			return err
		}
		jobIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(jobIDs) == 0 {
			return nil
		}
		var one int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM assets WHERE id = $1 FOR UPDATE`, assetID).Scan(&one); err != nil {
			return wrapNotFound(err, "asset")
		}
		if err := tx.QueryRow(ctx, `SELECT 1 FROM asset_revisions WHERE asset_id = $1 AND revision = $2 FOR UPDATE`,
			assetID, revision).Scan(&one); err != nil {
			return wrapNotFound(err, "asset revision")
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM booru_upload_operations WHERE asset_id = $1 AND asset_revision = $2
			ORDER BY id FOR UPDATE`, assetID, revision); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2 FOR UPDATE`,
			assetID, revision); err != nil {
			return err
		}
		// A new statement after every lock is held (see the staged_mock path).
		var ok bool
		err = tx.QueryRow(ctx, `
			SELECT a.source_type = 'staged_upload' AND r.storage_ref = a.source_key AND `+uploadDiscardable+`
			       AND `+fmt.Sprintf(idleFor, fmt.Sprintf(discardWindow, "$3", "$4"))+`
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			LEFT JOIN asset_storage s ON s.asset_id = r.asset_id AND s.asset_revision = r.revision
			WHERE a.id = $1 AND r.revision = $2`, assetID, revision, retention.Microseconds(), failedUnsentRetention.Microseconds()).Scan(&ok)
		if err != nil {
			return wrapNotFound(err, "asset revision")
		}
		if !ok {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1 AND revision = $2`,
			assetID, revision); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE assets SET lifecycle = 'deleted', generation = generation + 1, updated_at = now() WHERE id = $1`,
			assetID); err != nil {
			return err
		}
		for _, id := range jobIDs {
			if _, err := appendEvent(ctx, tx, id, storage.EventDiscarded, map[string]any{
				"asset_id": assetID, "asset_revision": revision, "reason": "never_sent",
			}); err != nil {
				return err
			}
		}
		released = true
		return nil
	})
	if err != nil {
		return false, mapErr(err)
	}
	return released, nil
}

// releaseStored releases a stored and verified staged_upload revision.
func (s *StagingStore) releaseStored(ctx context.Context, assetID string, revision int, retention time.Duration, releaseTransformed bool) (released bool, err error) {
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		// The job that stored the revision is locked first (it receives the
		// event), keeping the job -> asset -> storage lock order.
		var jobID *string
		err := tx.QueryRow(ctx, `SELECT job_id::text FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2`,
			assetID, revision).Scan(&jobID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // never opened: nothing is stored
		}
		if err != nil {
			return err
		}
		if jobID == nil {
			return nil
		}
		if _, err := getJob(ctx, tx, *jobID, true); err != nil {
			return err
		}
		var one int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM assets WHERE id = $1 FOR UPDATE`, assetID).Scan(&one); err != nil {
			return wrapNotFound(err, "asset")
		}
		if err := tx.QueryRow(ctx, `SELECT 1 FROM asset_revisions WHERE asset_id = $1 AND revision = $2 FOR UPDATE`,
			assetID, revision).Scan(&one); err != nil {
			return wrapNotFound(err, "asset revision")
		}
		var lockedJob *string
		if err := tx.QueryRow(ctx, `SELECT job_id::text FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2 FOR UPDATE`,
			assetID, revision).Scan(&lockedJob); err != nil {
			return wrapNotFound(err, "storage record")
		}
		if lockedJob == nil || *lockedJob != *jobID {
			return nil // changed concurrently: retried on a later tick
		}
		// A new statement after every lock is held (see the staged_mock path).
		var ok, transformed bool
		err = tx.QueryRow(ctx, `
			SELECT r.storage_ref = a.source_key AND `+fmt.Sprintf(uploadReleasable, "$4")+` AND NOT `+nonTerminalJob+`
			       AND greatest(`+idleSince+`, s.updated_at) <= now() - $3 * interval '1 microsecond',
			       coalesce(s.transformed, true)
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			JOIN asset_storage s ON s.asset_id = r.asset_id AND s.asset_revision = r.revision
			WHERE a.id = $1 AND r.revision = $2`, assetID, revision, retention.Microseconds(), releaseTransformed).
			Scan(&ok, &transformed)
		if err != nil {
			return wrapNotFound(err, "storage record")
		}
		if !ok {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE asset_storage SET staging_released = true, updated_at = now()
			WHERE asset_id = $1 AND asset_revision = $2`, assetID, revision); err != nil {
			return err
		}
		if _, err := appendEvent(ctx, tx, *jobID, storage.EventReleased, map[string]any{
			"asset_id": assetID, "asset_revision": revision, "transformed": transformed,
		}); err != nil {
			return err
		}
		released = true
		return nil
	})
	if err != nil {
		return false, mapErr(err)
	}
	return released, nil
}
