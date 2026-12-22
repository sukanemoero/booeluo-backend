package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
)

// CodeMetadataContentConflict is the asset_metadata.error_code recorded by
// MetadataStore.Conflict (and the step failure code the handler uses).
const CodeMetadataContentConflict = "metadata_content_conflict"

// MetadataRefreshScope is the idempotency scope of metadata refresh jobs
// created by JobStore.CreateMetadataRefresh.
const MetadataRefreshScope = "POST/v1/assets/metadata/refresh"

// MaxTagTypesBytes bounds the compact JSON encoding of a snapshot's tag
// types (metadata.MaxTagTypesBytes; the booru_post_metadata.tag_types CHECK
// is more generous, so this is the effective bound).
const MaxTagTypesBytes = metadata.MaxTagTypesBytes

// MetadataStore persists the source metadata of Booru posts (migration
// 0008): versioned snapshots at the post identity (booru_post_metadata,
// booru_posts.current_metadata_version) and the metadata availability of
// each asset revision (asset_metadata). It implements metadata.Store (the
// fenced persistence of the metadata step) and metadata.Reader.
//
// Every Store method runs one transaction that first locks the job and
// verifies the attempt's lease exactly like StepStore.CompleteEmbedding
// (owner and fencing token, dispatch generation, expiry); a stale attempt
// gets jobs.ErrFenced, jobs.ErrStaleDispatch or jobs.ErrLeaseLost and
// changes nothing. The job must have the metadata step
// (jobs.AcquiresMetadata) and the lease must be that step's. Lock order:
// job, step, asset and revision (share), storage record (share), post
// (booru_posts row, update: serializes every snapshot of one post across
// jobs and revisions), snapshot rows, asset_metadata row.
//
// Metadata work never changes asset_storage, booru_upload_operations or the
// staged input.
type MetadataStore struct {
	pool *pgxpool.Pool
}

var (
	_ metadata.Store  = (*MetadataStore)(nil)
	_ metadata.Reader = (*MetadataStore)(nil)
)

// NewMetadataStore returns a MetadataStore using pool.
func NewMetadataStore(pool *pgxpool.Pool) *MetadataStore { return &MetadataStore{pool: pool} }

// --- locked reads ---------------------------------------------------------------

// beginMetadataAttempt locks the job and verifies the lease of l (see
// MetadataStore). The job's plan must have the metadata step and the
// leased step must be it.
func beginMetadataAttempt(ctx context.Context, tx pgx.Tx, l jobs.Lease) (jobs.Job, jobs.Step, error) {
	job, err := getJob(ctx, tx, l.JobID, true)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	st, err := checkLease(ctx, tx, l)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	if !jobs.AcquiresMetadata(job.PlanVersion) || st.Name != jobs.P1MetadataStep {
		return jobs.Job{}, jobs.Step{}, fmt.Errorf("%w: step %s of plan %s is not a metadata step",
			jobs.ErrInvalidArgument, st.Name, job.PlanVersion)
	}
	return job, st, nil
}

// boundTarget reads (share lock) the verified stored binding of a revision
// and the internal id of its post row. A revision that is not stored is
// metadata.ErrNotStored (with jobs.ErrInvalidArgument).
func boundTarget(ctx context.Context, tx pgx.Tx, assetID string, revision int) (metadata.Target, string, error) {
	var t metadata.Target
	var state string
	var postRow *string
	err := tx.QueryRow(ctx, `
		SELECT s.state, s.booru_instance_id, coalesce(p.external_post_id, 0), coalesce(s.booru_md5, ''), s.booru_post_id::text
		FROM asset_storage s LEFT JOIN booru_posts p ON p.id = s.booru_post_id
		WHERE s.asset_id = $1 AND s.asset_revision = $2
		FOR SHARE OF s`, assetID, revision).Scan(&state, &t.Instance, &t.PostID, &t.StoredMD5, &postRow)
	if errors.Is(err, pgx.ErrNoRows) {
		return metadata.Target{}, "", fmt.Errorf("%w: %w: no storage record", metadata.ErrNotStored, jobs.ErrInvalidArgument)
	}
	if err != nil {
		return metadata.Target{}, "", mapErr(err)
	}
	if state != "stored" || postRow == nil || t.PostID < 1 || t.StoredMD5 == "" {
		return metadata.Target{}, "", fmt.Errorf("%w: %w: storage is %s", metadata.ErrNotStored, jobs.ErrInvalidArgument, state)
	}
	return t, *postRow, nil
}

// succeedStep marks the leased step succeeded, appends step.succeeded with
// extra fields and refreshes the job state (as CompleteEmbedding).
func succeedStep(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step, extra map[string]any) error {
	if _, err := tx.Exec(ctx, `
		UPDATE job_steps SET state = 'succeeded', lease_owner = NULL, lease_expires_at = NULL,
		       error_category = NULL, error_code = NULL, error_message = NULL,
		       finished_at = now(), updated_at = now()
		WHERE id = $1`, st.ID); err != nil {
		return err
	}
	payload := map[string]any{"step_id": st.ID, "step": st.Name, "attempt": st.Attempt}
	for k, v := range extra {
		payload[k] = v
	}
	if _, err := appendEvent(ctx, tx, job.ID, EventStepSucceeded, payload); err != nil {
		return err
	}
	_, err := refreshJobState(ctx, tx, job.ID, job.State)
	return err
}

func optTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}

// --- Store ----------------------------------------------------------------------

// Target returns the verified stored binding of the attempt's asset
// revision (metadata.Store), with ReadAt = clock_timestamp() of its
// transaction (database time before the attempt's Booru read). If cancellation was requested, the step
// becomes canceled and jobs.ErrCanceled is returned. An inactive input is
// jobs.ErrInputInvalidated; a revision that is not stored is
// metadata.ErrNotStored (with jobs.ErrInvalidArgument).
func (m *MetadataStore) Target(ctx context.Context, l jobs.Lease) (metadata.Target, error) {
	var t metadata.Target
	var outcome error
	err := WithTx(ctx, m.pool, func(tx pgx.Tx) error {
		job, st, err := beginMetadataAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: metadata not read", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		if t, _, err = boundTarget(ctx, tx, job.AssetID, job.AssetRevision); err != nil {
			return err
		}
		// Database time before the attempt's Booru read (the snapshot's
		// FetchedAt; metadata.Superseded orders reads by it).
		return tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t.ReadAt)
	})
	if err != nil {
		return metadata.Target{}, mapErr(err)
	}
	if outcome != nil {
		return metadata.Target{}, outcome
	}
	return t, nil
}

// Apply is the metadata commit (metadata.Store). In one fenced transaction
// it records snapshot s at the post and succeeds the step:
//
//   - s must be within the metadata bounds (jobs.ErrInvalidArgument
//     otherwise; never truncated), name the revision's bound instance and
//     post (jobs.ErrInvalidArgument) and report the verified stored MD5: a
//     different MD5 is a content change, refused with jobs.ErrConflict (the
//     handler records it with Conflict). Nothing changes on refusal.
//   - Under the post row lock, a digest equal to the post's current
//     snapshot creates no version (last_observed_at advances; event
//     metadata.unchanged). A different digest whose observation is
//     superseded by the current snapshot (metadata.Superseded: the change
//     sequence / upstream update time clearly say it is older, or nothing
//     orders them and the read that created the current version started
//     after s's read: fetch_started_at vs s.FetchedAt, both database time
//     from Target.ReadAt) never replaces it: no version is created and
//     the revision points at the CURRENT version (metadata.unchanged with
//     superseded_observation=true and the current digest). Any other digest
//     creates version max+1 with the attempt's provenance and becomes the
//     post's current version (metadata.acquired); contradictory signals
//     record a new version. Change detection never relies on the change
//     sequence alone.
//   - The revision's asset_metadata becomes available at that version
//     (last_success_at and last_attempt_at now; error and conflict
//     cleared). A superseded observation advances only last_attempt_at:
//     last_success_at is kept (a revision without one gets the current
//     version's last_observed_at, when a newer observation confirmed it),
//     because the stale read is no evidence of freshness. Other revisions
//     of the post keep their own pointer until their own refresh.
//
// Metadata is a read: if cancellation was requested, nothing is recorded,
// the step becomes canceled and jobs.ErrCanceled is returned. An inactive
// input is jobs.ErrInputInvalidated. Duplicate deliveries and concurrent
// attempts serialize on the job and post locks, so an identical snapshot
// yields one version.
func (m *MetadataStore) Apply(ctx context.Context, l jobs.Lease, s metadata.Snapshot) (metadata.Applied, error) {
	if err := s.Validate(); err != nil { // bounds: rejected, never truncated
		return metadata.Applied{}, err
	}
	tagTypes, _ := metadata.EncodeTagTypes(s.TagTypes)
	digest := s.Digest()
	tags := append([]string{}, s.Tags...)
	var out metadata.Applied
	var outcome error
	err := WithTx(ctx, m.pool, func(tx pgx.Tx) error {
		job, st, err := beginMetadataAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: metadata not recorded", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		tg, postRow, err := boundTarget(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if s.Instance != tg.Instance || s.PostID != tg.PostID {
			return fmt.Errorf("%w: snapshot of post %d on %s is not the revision's bound post", jobs.ErrInvalidArgument,
				s.PostID, s.Instance)
		}
		if s.MD5 != tg.StoredMD5 {
			return fmt.Errorf("%w: the post reports another content digest than the verified stored original; record a content conflict",
				jobs.ErrConflict)
		}
		var cur *int
		if err := tx.QueryRow(ctx, `SELECT current_metadata_version FROM booru_posts WHERE id = $1 FOR UPDATE`, postRow).
			Scan(&cur); err != nil {
			return mapErr(wrapNotFound(err, "booru post"))
		}
		version, newVersion, superseded := 0, true, false
		prev := 0
		if cur != nil {
			prev = *cur
		}
		eventDigest, tagCount := digest[:], len(s.Tags)
		// confirmedAt is the current version's last_observed_at (superseded
		// observations only).
		var confirmedAt time.Time
		if cur != nil {
			var curDigest []byte
			var curChange int64
			var curUpdated *time.Time
			var curFetched, curLast time.Time
			var curTags int
			if err := tx.QueryRow(ctx, `SELECT digest, change_seq, upstream_updated_at, fetch_started_at, last_observed_at,
				       cardinality(tags)
				FROM booru_post_metadata
				WHERE booru_post_id = $1 AND metadata_version = $2 FOR UPDATE`, postRow, *cur).
				Scan(&curDigest, &curChange, &curUpdated, &curFetched, &curLast, &curTags); err != nil {
				return mapErr(wrapNotFound(err, "current metadata snapshot"))
			}
			curSnap := metadata.Snapshot{Change: curChange, FetchedAt: curFetched}
			if curUpdated != nil {
				curSnap.UpstreamUpdatedAt = *curUpdated
			}
			switch {
			case bytes.Equal(curDigest, digest[:]):
				version, newVersion = *cur, false
				if _, err := tx.Exec(ctx, `UPDATE booru_post_metadata SET last_observed_at = greatest(last_observed_at, now())
					WHERE booru_post_id = $1 AND metadata_version = $2`, postRow, *cur); err != nil {
					return mapErr(err)
				}
			case metadata.Superseded(s, curSnap):
				version, newVersion, superseded = *cur, false, true
				eventDigest, tagCount, confirmedAt = curDigest, curTags, curLast
			}
		}
		if newVersion {
			if err := tx.QueryRow(ctx, `SELECT coalesce(max(metadata_version), 0) + 1 FROM booru_post_metadata
				WHERE booru_post_id = $1`, postRow).Scan(&version); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO booru_post_metadata (booru_post_id, metadata_version, digest, tags, tag_types, source, rating,
				    post_status, width, height, file_size, file_ext, booru_md5, upstream_created_at, upstream_updated_at,
				    change_seq, job_id, step_id, attempt, fencing_token, fetch_started_at)
				VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
				        coalesce($21::timestamptz, now()))`,
				postRow, version, digest[:], tags, tagTypes, s.Source, string(s.Rating), string(s.Status), s.Width, s.Height,
				s.FileSize, s.FileExt, s.MD5, optTime(s.UpstreamCreatedAt), optTime(s.UpstreamUpdatedAt), s.Change,
				job.ID, st.ID, st.Attempt, st.FencingToken, optTime(s.FetchedAt)); err != nil {
				return mapErr(err)
			}
			if _, err := tx.Exec(ctx, `UPDATE booru_posts SET current_metadata_version = $2 WHERE id = $1`, postRow, version); err != nil {
				return mapErr(err)
			}
		}
		if superseded {
			// The stale read is no evidence of freshness: only the attempt
			// time advances (see Apply).
			if _, err := tx.Exec(ctx, `
				INSERT INTO asset_metadata (asset_id, asset_revision, booru_post_id, state, metadata_version,
				                            last_attempt_at, last_success_at)
				VALUES ($1, $2, $3, 'available', $4, now(), $5)
				ON CONFLICT (asset_id, asset_revision) DO UPDATE SET
				    booru_post_id = EXCLUDED.booru_post_id, state = 'available', metadata_version = EXCLUDED.metadata_version,
				    last_attempt_at = now(), last_success_at = coalesce(asset_metadata.last_success_at, EXCLUDED.last_success_at),
				    error_code = NULL, conflict_md5 = NULL, updated_at = now()`,
				job.AssetID, job.AssetRevision, postRow, version, confirmedAt); err != nil {
				return mapErr(err)
			}
		} else if _, err := tx.Exec(ctx, `
			INSERT INTO asset_metadata (asset_id, asset_revision, booru_post_id, state, metadata_version,
			                            last_attempt_at, last_success_at)
			VALUES ($1, $2, $3, 'available', $4, now(), now())
			ON CONFLICT (asset_id, asset_revision) DO UPDATE SET
			    booru_post_id = EXCLUDED.booru_post_id, state = 'available', metadata_version = EXCLUDED.metadata_version,
			    last_attempt_at = now(), last_success_at = now(), error_code = NULL, conflict_md5 = NULL, updated_at = now()`,
			job.AssetID, job.AssetRevision, postRow, version); err != nil {
			return mapErr(err)
		}
		event := metadata.EventUnchanged
		if newVersion {
			event = metadata.EventAcquired
		}
		payload := map[string]any{"step_id": st.ID, "step": st.Name, "attempt": st.Attempt,
			"asset_id": job.AssetID, "asset_revision": job.AssetRevision, "state": metadata.StateAvailable,
			"booru_instance": tg.Instance, "post_id": tg.PostID, "metadata_version": version, "new_version": newVersion,
			"digest": hex.EncodeToString(eventDigest), "tag_count": tagCount}
		if prev != 0 && prev != version {
			payload["previous_version"] = prev
		}
		if superseded {
			payload["superseded_observation"] = true
		}
		if _, err := appendEvent(ctx, tx, job.ID, event, payload); err != nil {
			return err
		}
		if err := succeedStep(ctx, tx, job, st, map[string]any{"metadata_version": version, "new_version": newVersion}); err != nil {
			return err
		}
		out.NewVersion = newVersion
		out.Record, err = readMetadata(ctx, tx, job.AssetID, job.AssetRevision)
		return err
	})
	if err != nil {
		return metadata.Applied{}, mapErr(err)
	}
	if outcome != nil {
		return metadata.Applied{}, outcome
	}
	return out, nil
}

// Conflict records a content conflict (metadata.Store, fenced checkpoint):
// the post reports reportedMD5, which differs from the revision's verified
// stored MD5 (equal is jobs.ErrInvalidArgument). The revision's
// asset_metadata becomes content_conflict with conflict_md5, error code
// CodeMetadataContentConflict and last_attempt_at now; its earlier snapshot
// pointer and last success are kept, storage and post snapshots are
// untouched, and metadata.content_conflict is appended. It is recorded even
// when cancellation was requested (an integrity fact); the step is left to
// the handler's failure report. A later successful Apply (the post reports
// the stored MD5 again) clears it.
func (m *MetadataStore) Conflict(ctx context.Context, l jobs.Lease, reportedMD5 string) (metadata.Record, error) {
	if !booruMD5Re.MatchString(reportedMD5) {
		return metadata.Record{}, fmt.Errorf("%w: reported md5 must be 32 lower-case hex digits", jobs.ErrInvalidArgument)
	}
	var rec metadata.Record
	err := WithTx(ctx, m.pool, func(tx pgx.Tx) error {
		job, st, err := beginMetadataAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		tg, postRow, err := boundTarget(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		if reportedMD5 == tg.StoredMD5 {
			return fmt.Errorf("%w: the reported md5 equals the verified stored md5; not a content conflict", jobs.ErrInvalidArgument)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO asset_metadata (asset_id, asset_revision, booru_post_id, state, last_attempt_at, error_code, conflict_md5)
			VALUES ($1, $2, $3, 'content_conflict', now(), $4, $5)
			ON CONFLICT (asset_id, asset_revision) DO UPDATE SET
			    state = 'content_conflict', last_attempt_at = now(), error_code = EXCLUDED.error_code,
			    conflict_md5 = EXCLUDED.conflict_md5, updated_at = now()`,
			job.AssetID, job.AssetRevision, postRow, CodeMetadataContentConflict, reportedMD5); err != nil {
			return mapErr(err)
		}
		if _, err := appendEvent(ctx, tx, job.ID, metadata.EventConflict, map[string]any{
			"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "asset_id": job.AssetID,
			"asset_revision": job.AssetRevision, "state": metadata.StateContentConflict,
			"error_code": CodeMetadataContentConflict, "booru_instance": tg.Instance, "post_id": tg.PostID,
			"stored_md5": tg.StoredMD5, "reported_md5": reportedMD5,
		}); err != nil {
			return err
		}
		rec, err = readMetadata(ctx, tx, job.AssetID, job.AssetRevision)
		return err
	})
	if err != nil {
		return metadata.Record{}, mapErr(err)
	}
	return rec, nil
}

// Failed records a failed metadata attempt with a safe code (metadata.Store,
// fenced checkpoint; code like a step error code). The revision's
// asset_metadata becomes failed with the code and last_attempt_at now, so a
// reader distinguishes a failed refresh from available metadata; the
// earlier snapshot pointer and last success are kept (the last snapshot
// stays readable). A content_conflict state is kept (only its attempt time
// advances): an unavailable Booru does not resolve an integrity conflict.
// metadata.failed is appended. Storage and snapshots are untouched. It is
// recorded even when cancellation was requested; the runtime then fails (or
// cancels) the step.
func (m *MetadataStore) Failed(ctx context.Context, l jobs.Lease, code string) error {
	if !storageCodeRe.MatchString(code) {
		return fmt.Errorf("%w: metadata failure code %q", jobs.ErrInvalidArgument, code)
	}
	return mapErr(WithTx(ctx, m.pool, func(tx pgx.Tx) error {
		job, st, err := beginMetadataAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		tg, postRow, err := boundTarget(ctx, tx, job.AssetID, job.AssetRevision)
		if err != nil {
			return err
		}
		var state string
		if err := tx.QueryRow(ctx, `
			INSERT INTO asset_metadata (asset_id, asset_revision, booru_post_id, state, last_attempt_at, error_code)
			VALUES ($1, $2, $3, 'failed', now(), $4)
			ON CONFLICT (asset_id, asset_revision) DO UPDATE SET
			    state = CASE WHEN asset_metadata.state = 'content_conflict' THEN 'content_conflict' ELSE 'failed' END,
			    error_code = CASE WHEN asset_metadata.state = 'content_conflict' THEN asset_metadata.error_code
			                      ELSE EXCLUDED.error_code END,
			    last_attempt_at = now(), updated_at = now()
			RETURNING state`,
			job.AssetID, job.AssetRevision, postRow, code).Scan(&state); err != nil {
			return mapErr(err)
		}
		_, err = appendEvent(ctx, tx, job.ID, metadata.EventFailed, map[string]any{
			"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "asset_id": job.AssetID,
			"asset_revision": job.AssetRevision, "state": state, "code": code,
			"booru_instance": tg.Instance, "post_id": tg.PostID,
		})
		return err
	}))
}

// --- Reader ---------------------------------------------------------------------

const metadataSelect = `
	SELECT s.state, s.booru_instance_id, coalesce(p.external_post_id, 0),
	       coalesce(m.state, 'not_acquired'), coalesce(m.metadata_version, 0), m.last_attempt_at, m.last_success_at,
	       coalesce(m.error_code, ''), coalesce(m.conflict_md5, ''),
	       v.digest, v.tags, v.tag_types, v.source, v.rating, v.post_status, v.width, v.height, v.file_size, v.file_ext,
	       v.booru_md5, v.upstream_created_at, v.upstream_updated_at, v.change_seq, v.last_observed_at
	FROM asset_storage s
	LEFT JOIN booru_posts p ON p.id = s.booru_post_id
	LEFT JOIN asset_metadata m ON m.asset_id = s.asset_id AND m.asset_revision = s.asset_revision
	LEFT JOIN booru_post_metadata v ON v.booru_post_id = m.booru_post_id AND v.metadata_version = m.metadata_version
	WHERE s.asset_id = $1 AND s.asset_revision = $2`

func scanMetadata(row pgx.Row, assetID string, revision int) (metadata.Record, error) {
	rec := metadata.Record{AssetID: assetID, AssetRevision: revision}
	var storageState string
	var digest []byte
	var tags []string
	var tagTypes []byte
	var source, rating, status, ext, md5 *string
	var width, height *int
	var size, change *int64
	var created, updated *time.Time
	err := row.Scan(&storageState, &rec.Instance, &rec.PostID,
		&rec.State, &rec.Version, &rec.LastAttemptAt, &rec.LastSuccessAt, &rec.ErrorCode, &rec.ConflictMD5,
		&digest, &tags, &tagTypes, &source, &rating, &status, &width, &height, &size, &ext,
		&md5, &created, &updated, &change, &rec.ObservedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return metadata.Record{}, fmt.Errorf("%w: %w: asset revision has no storage record", jobs.ErrNotFound, metadata.ErrNotStored)
	}
	if err != nil {
		return metadata.Record{}, err
	}
	if storageState != "stored" || rec.PostID < 1 {
		return metadata.Record{}, fmt.Errorf("%w: %w: storage is %s", jobs.ErrNotFound, metadata.ErrNotStored, storageState)
	}
	if digest == nil { // no snapshot applied to this revision
		rec.Version = 0
		return rec, nil
	}
	var d [32]byte
	copy(d[:], digest)
	rec.Digest = &d
	snap := &metadata.Snapshot{Instance: rec.Instance, PostID: rec.PostID, Tags: tags, TagTypes: booru.TagTypes{},
		Source: *source, Rating: booru.Rating(*rating), Status: booru.PostStatus(*status), Width: *width, Height: *height,
		FileSize: *size, FileExt: *ext, MD5: *md5, Change: *change}
	if snap.Tags == nil {
		snap.Tags = []string{}
	}
	if err := json.Unmarshal(tagTypes, &snap.TagTypes); err != nil {
		return metadata.Record{}, fmt.Errorf("postgres: decode tag types: %w", err)
	}
	if created != nil {
		snap.UpstreamCreatedAt = created.UTC()
	}
	if updated != nil {
		snap.UpstreamUpdatedAt = updated.UTC()
	}
	rec.Snapshot = snap
	return rec, nil
}

func readMetadata(ctx context.Context, tx pgx.Tx, assetID string, revision int) (metadata.Record, error) {
	return scanMetadata(tx.QueryRow(ctx, metadataSelect, assetID, revision), assetID, revision)
}

// ForRevision returns the metadata record of an asset revision
// (metadata.Reader): its stored post binding, availability state (stored
// value; stale is derived by the caller from LastSuccessAt), the snapshot
// the revision points at (Version 0 and nil Snapshot when none was ever
// applied, e.g. not_acquired, or failed / content_conflict before any
// success) and attempt bookkeeping. A revision without a stored binding is
// jobs.ErrNotFound (with metadata.ErrNotStored). Authorization is the
// caller's.
func (m *MetadataStore) ForRevision(ctx context.Context, assetID string, revision int) (metadata.Record, error) {
	rec, err := scanMetadata(m.pool.QueryRow(ctx, metadataSelect, assetID, revision), assetID, revision)
	return rec, mapErr(err)
}

// ForJob returns the metadata record (ForRevision) of the asset revision a
// job with a metadata step (p1-storage-v2, p1-metadata-refresh-v1) is bound
// to; jobs.ErrNotFound for an unknown job, a job of another plan or a
// revision that is not stored (yet).
func (m *MetadataStore) ForJob(ctx context.Context, jobID string) (metadata.Record, error) {
	var assetID, plan string
	var revision int
	err := m.pool.QueryRow(ctx, `SELECT asset_id::text, asset_revision, plan_version FROM jobs WHERE id = $1`, jobID).
		Scan(&assetID, &revision, &plan)
	if err != nil {
		return metadata.Record{}, mapErr(wrapNotFound(err, "job"))
	}
	if !jobs.AcquiresMetadata(plan) {
		return metadata.Record{}, fmt.Errorf("%w: job %s has no metadata step", jobs.ErrNotFound, jobID)
	}
	return m.ForRevision(ctx, assetID, revision)
}

// --- refresh jobs ---------------------------------------------------------------

// activeMetadataJob returns the oldest job other than exceptJobID bound to
// the revision whose metadata step is not terminal ("" when none).
func activeMetadataJob(ctx context.Context, tx pgx.Tx, assetID string, revision int, exceptJobID string) (string, error) {
	var id string
	err := tx.QueryRow(ctx, `
		SELECT j.id::text FROM jobs j JOIN job_steps s ON s.job_id = j.id
		WHERE j.asset_id = $1 AND j.asset_revision = $2 AND j.id::text <> $3
		  AND j.plan_version = ANY ($4::text[]) AND s.name = $5
		  AND s.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded')
		ORDER BY j.created_at, j.id LIMIT 1`,
		assetID, revision, exceptJobID,
		jobs.MetadataPlanVersions(), jobs.P1MetadataStep).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// lockStorageRow locks the storage record of a revision (update) and
// returns its state, or "" when it has none. Used to serialize metadata job
// creation and retry per revision (lock order: after the asset and
// revision).
func lockStorageRow(ctx context.Context, tx pgx.Tx, assetID string, revision int) (string, error) {
	var state string
	err := tx.QueryRow(ctx, `SELECT state FROM asset_storage WHERE asset_id = $1 AND asset_revision = $2 FOR UPDATE`,
		assetID, revision).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return state, err
}

// CreateMetadataRefresh accepts an explicit metadata refresh job (plan
// p1-metadata-refresh-v1, scope MetadataRefreshScope) of a stored
// staged_upload asset revision, and appends metadata.refresh_requested
// {actor, admin} to it. key is the client's idempotency key and traceID is
// optional (see jobs.NewJob.TraceID).
//
// Idempotency follows Create: (principal, MetadataRefreshScope, key) is
// unique; a replay for the same asset revision returns the existing job
// with created=false (whatever happened since), a different revision
// jobs.ErrConflict.
//
// Access: only the asset's owner (assets.owner_principal) or an admin
// (admin=true); any other asset is jobs.ErrNotFound, checked first, so the
// result reveals nothing about another principal's asset. Then:
//   - a non-staged_upload asset is jobs.ErrInvalidArgument with
//     jobs.ErrPlanSourceMismatch;
//   - an inactive asset or revision is jobs.ErrInputInvalidated (a released
//     staged input is fine: metadata never reads the staged bytes);
//   - a revision whose storage is not stored is jobs.ErrInvalidTransition
//     with metadata.ErrNotStored (a content_conflict revision may be
//     refreshed, so an operator can re-check it);
//   - bound: at most one job with a non-terminal metadata step (refresh or
//     p1-storage-v2) per asset revision. While one exists, that job is
//     returned with created=false and nothing is created (the caller tells
//     it from a key replay by job.Principal and job.IdempotencyKey; it may
//     belong to another principal with access, e.g. an admin's refresh or
//     the owner's p1-storage-v2 job). Concurrent creations serialize on the
//     storage record lock, so exactly one job is created.
//
// Errors: jobs.ErrConflict (key used for another request), jobs.ErrNotFound,
// jobs.ErrInvalidArgument with jobs.ErrPlanSourceMismatch,
// jobs.ErrInputInvalidated, jobs.ErrInvalidTransition with
// metadata.ErrNotStored.
func (s *JobStore) CreateMetadataRefresh(ctx context.Context, principal string, admin bool, assetID string, revision int, key, traceID string) (jobs.Job, bool, error) {
	return s.CreateMetadataRefreshAfter(ctx, principal, admin, assetID, revision, key, traceID, 0)
}

// CreateMetadataRefreshAfter is CreateMetadataRefresh with a cooldown:
// when minInterval is positive, a new refresh job is created only if the
// revision's last metadata attempt (asset_metadata.last_attempt_at) and the
// creation of its last refresh job are both at least minInterval old
// (database time); otherwise it fails with a *metadata.RefreshTooSoonError
// (metadata.ErrRefreshTooSoon) carrying the remaining wait. The check runs
// after the key replay and the in-progress check, under the storage record
// lock, so a replay or an in-progress refresh is still returned. The API
// passes 0 for admins.
func (s *JobStore) CreateMetadataRefreshAfter(ctx context.Context, principal string, admin bool, assetID string, revision int, key, traceID string, minInterval time.Duration) (jobs.Job, bool, error) {
	if minInterval < 0 {
		return jobs.Job{}, false, fmt.Errorf("%w: refresh interval must not be negative", jobs.ErrInvalidArgument)
	}
	nj, err := jobs.P1MetadataRefreshPlan().NewJob(jobs.Submission{Principal: principal, Scope: MetadataRefreshScope,
		IdempotencyKey: key, AssetID: assetID, AssetRevision: revision, TraceID: traceID})
	if err != nil {
		return jobs.Job{}, false, err
	}
	nj.AnyStagedOwner = admin
	var job jobs.Job
	var created bool
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		existing, found, err := findJobByKey(ctx, tx, nj)
		if err != nil || found {
			job = existing
			return err
		}
		var gen int64
		var assetLC, revLC string
		var source jobs.SourceType
		err = tx.QueryRow(ctx, `
			SELECT a.generation, a.lifecycle, r.lifecycle, a.source_type
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id
			WHERE a.id = $1 AND r.revision = $2 AND ($3::boolean OR a.owner_principal = $4)
			FOR SHARE OF a, r`, assetID, revision, admin, principal).Scan(&gen, &assetLC, &revLC, &source)
		if err != nil {
			return mapErr(wrapNotFound(err, "asset revision"))
		}
		if source != jobs.SourceStagedUpload {
			return fmt.Errorf("%w: %w: only a stored staged_upload revision has source metadata", jobs.ErrInvalidArgument,
				jobs.ErrPlanSourceMismatch)
		}
		if assetLC != string(jobs.AssetActive) || revLC != string(jobs.RevisionActive) {
			return fmt.Errorf("%w: asset revision is not active", jobs.ErrInputInvalidated)
		}
		state, err := lockStorageRow(ctx, tx, assetID, revision)
		if err != nil {
			return err
		}
		if state != "stored" {
			return fmt.Errorf("%w: %w", jobs.ErrInvalidTransition, metadata.ErrNotStored)
		}
		active, err := activeMetadataJob(ctx, tx, assetID, revision, "")
		if err != nil {
			return err
		}
		if active != "" {
			job, err = getJob(ctx, tx, active, false)
			return err
		}
		if minInterval > 0 {
			var wait *float64
			err := tx.QueryRow(ctx, `
				SELECT extract(epoch FROM greatest(
				         (SELECT m.last_attempt_at FROM asset_metadata m WHERE m.asset_id = $1 AND m.asset_revision = $2),
				         (SELECT max(j.created_at) FROM jobs j WHERE j.asset_id = $1 AND j.asset_revision = $2
				          AND j.plan_version = $4))
				       + $3 * interval '1 microsecond' - now())::float8`,
				assetID, revision, minInterval.Microseconds(), jobs.P1MetadataRefreshPlanVersion).Scan(&wait)
			if err != nil {
				return mapErr(err)
			}
			if wait != nil && *wait > 0 {
				return &metadata.RefreshTooSoonError{RetryAfter: time.Duration(*wait * float64(time.Second))}
			}
		}
		job, created, err = insertJob(ctx, tx, nj, gen)
		if err != nil || !created {
			return err
		}
		if _, err := appendEvent(ctx, tx, job.ID, metadata.EventRefresh, map[string]any{
			"actor": principal, "admin": admin, "asset_id": assetID, "asset_revision": revision, "refresh_job_id": job.ID,
		}); err != nil {
			return err
		}
		job, err = getJob(ctx, tx, job.ID, false)
		return err
	})
	if err != nil {
		return jobs.Job{}, false, mapErr(err)
	}
	return job, created, nil
}
