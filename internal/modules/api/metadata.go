package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// MetadataStore reads the source metadata of asset revisions (P1 B4) and
// creates explicit metadata refresh jobs. It is optional: without it plan
// p1-storage-v2 cannot be selected, job snapshots carry no metadata object
// and the refresh endpoint answers 409 metadata_unavailable.
type MetadataStore interface {
	// ForRevision returns the metadata record of an asset revision (state
	// not_acquired and version 0 when no attempt succeeded yet), or
	// jobs.ErrNotFound / metadata.ErrNotStored when the revision has no
	// stored binding.
	metadata.Reader
	// CreateMetadataRefresh accepts a p1-metadata-refresh-v1 job for the
	// stored asset revision (assetID, revision) on behalf of principal
	// (admin: any owner's asset; otherwise only an asset the principal
	// uploaded, anything else is jobs.ErrNotFound), bound to the
	// idempotency key key and the trace ID traceID, and appends a
	// metadata.refresh_requested event. In one transaction:
	//   - (job, false, nil): the key was already used by principal for a
	//     refresh of the same revision (idempotent replay), or a
	//     non-terminal refresh job of the revision already exists (at most
	//     one per revision; that job is returned and nothing is created);
	//   - (job, true, nil): a new refresh job was created;
	//   - jobs.ErrConflict: the key was used by principal for a different
	//     request;
	//   - metadata.ErrNotStored or jobs.ErrInvalidTransition: the revision
	//     is not stored (verified);
	//   - jobs.ErrInputInvalidated: the revision is no longer active;
	//   - jobs.ErrNotFound: no such (visible) asset revision;
	//   - metadata.ErrRefreshTooSoon (a *metadata.RefreshTooSoonError):
	//     minInterval > 0 and the revision's last metadata attempt or
	//     refresh request is younger (checked after the replay and the
	//     in-progress check; the API passes 0 for admins).
	CreateMetadataRefresh(ctx context.Context, principal string, admin bool, assetID string, revision int,
		key, traceID string, minInterval time.Duration) (jobs.Job, bool, error)
}

// Reasons a metadata snapshot is withheld (snapshot null with a record
// that has a version).
const (
	// withheldDuplicate: the revision is bound to a post that this upload
	// did not create (duplicate_existing or reconciled); for a non-admin
	// its content would reveal another principal's post (the same rule as
	// the storage object's post_id, see hideDuplicate).
	withheldDuplicate = "post_not_created_by_this_upload"
)

// metadataView is the metadata object of a job snapshot. Metadata strings
// (tags, tag types, source) are untrusted upstream data, returned only as
// JSON string values; they are never interpreted or fetched.
type metadataView struct {
	// State: not_acquired, available, stale (available, last success older
	// than api.metadata_stale_after), failed or content_conflict.
	State string `json:"state"`
	// Version is the applied snapshot version of the post (null: none).
	Version       *int    `json:"version"`
	ObservedAt    *string `json:"observed_at"`
	LastSuccessAt *string `json:"last_success_at"`
	LastAttemptAt *string `json:"last_attempt_at"`
	ErrorCode     *string `json:"error_code"`
	// Digest (hex SHA-256 of the canonical source fields) and
	// ConflictBooruMD5 accompany the snapshot content: null whenever the
	// snapshot is withheld.
	Digest           *string               `json:"digest"`
	ConflictBooruMD5 *string               `json:"conflict_booru_md5"`
	Snapshot         *metadataSnapshotView `json:"snapshot"`
	// SnapshotWithheld names why a versioned snapshot is not shown
	// (post_not_created_by_this_upload), null otherwise.
	SnapshotWithheld *string `json:"snapshot_withheld"`
}

type metadataSnapshotView struct {
	Tags              []string          `json:"tags"`
	TagTypes          map[string]string `json:"tag_types"`
	Source            string            `json:"source"`
	Rating            string            `json:"rating"`
	Status            string            `json:"status"`
	Width             int               `json:"width"`
	Height            int               `json:"height"`
	FileSize          int64             `json:"file_size"`
	FileExt           string            `json:"file_ext"`
	BooruMD5          string            `json:"booru_md5"`
	UpstreamCreatedAt *string           `json:"upstream_created_at"`
	UpstreamUpdatedAt *string           `json:"upstream_updated_at"`
	Change            int64             `json:"change"`
}

func optTime(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	return optTimestamp(&t)
}

// metadataState derives the reported state: available turns stale when the
// last success is older than staleAfter (0: never).
func metadataState(rec metadata.Record, staleAfter time.Duration, now time.Time) string {
	if rec.State == metadata.StateAvailable && staleAfter > 0 && rec.LastSuccessAt != nil &&
		now.Sub(*rec.LastSuccessAt) > staleAfter {
		return string(metadata.StateStale)
	}
	return string(rec.State)
}

// viewMetadata renders rec. showContent is false for a non-admin whose
// revision is bound to a post its upload did not create (hideDuplicate):
// only the state, the attempt and success times and the error code are
// shown. The snapshot and everything that identifies or orders the post's
// snapshots (version, observed_at, digest, conflicting MD5) are null:
// another principal's post would otherwise reveal when and how often its
// metadata changed.
func (s *Server) viewMetadata(rec metadata.Record, showContent bool) *metadataView {
	v := &metadataView{State: metadataState(rec, s.opts.MetadataStaleAfter, s.opts.Now()),
		LastSuccessAt: optTimestamp(rec.LastSuccessAt), LastAttemptAt: optTimestamp(rec.LastAttemptAt),
		ErrorCode: optString(rec.ErrorCode)}
	if !showContent {
		if rec.Version > 0 || rec.Snapshot != nil || rec.ConflictMD5 != "" {
			w := withheldDuplicate
			v.SnapshotWithheld = &w
		}
		return v
	}
	v.ObservedAt = optTimestamp(rec.ObservedAt)
	if rec.Version > 0 {
		n := rec.Version
		v.Version = &n
	}
	v.ConflictBooruMD5 = optString(rec.ConflictMD5)
	if rec.Digest != nil {
		v.Digest = optString(hex.EncodeToString(rec.Digest[:]))
	}
	if sn := rec.Snapshot; sn != nil {
		sv := &metadataSnapshotView{Tags: append([]string{}, sn.Tags...), TagTypes: map[string]string{},
			Source: sn.Source, Rating: string(sn.Rating), Status: string(sn.Status), Width: sn.Width, Height: sn.Height,
			FileSize: sn.FileSize, FileExt: sn.FileExt, BooruMD5: sn.MD5,
			UpstreamCreatedAt: optTime(sn.UpstreamCreatedAt), UpstreamUpdatedAt: optTime(sn.UpstreamUpdatedAt), Change: sn.Change}
		for t, ty := range sn.TagTypes {
			sv.TagTypes[t] = ty
		}
		v.Snapshot = sv
	}
	return v
}

// jobMetadata returns the metadata object of a visible job for p: for a
// job whose plan acquires metadata (p1-storage-v2, p1-metadata-refresh-v1)
// always (not_acquired while its revision has no record), for a
// p1-storage-v1 job only when its revision has metadata (from a refresh),
// nil otherwise. stRec is the revision's storage record (nil: none); a
// non-admin sees snapshot content only when its upload created the post.
func (s *Server) jobMetadata(ctx context.Context, j jobs.Job, p *principal, stRec *storage.Record) (*metadataView, error) {
	if s.st.Metadata == nil {
		return nil, nil
	}
	acquires := jobs.AcquiresMetadata(j.PlanVersion)
	if !acquires && !jobs.StoresPermanently(j.PlanVersion) {
		return nil, nil
	}
	rec, err := s.st.Metadata.ForRevision(ctx, j.AssetID, j.AssetRevision)
	switch {
	case errors.Is(err, jobs.ErrNotFound), errors.Is(err, metadata.ErrNotStored):
		if !acquires {
			return nil, nil
		}
		return &metadataView{State: string(metadata.StateNotAcquired)}, nil
	case err != nil:
		return nil, err
	}
	if !acquires && rec.State == metadata.StateNotAcquired && rec.Version == 0 {
		return nil, nil
	}
	show := p.admin
	if !show && stRec != nil {
		show = !hideDuplicate(p, stRec.Provenance)
	}
	return s.viewMetadata(rec, show), nil
}

// --- POST /v1/jobs/{id}/metadata/refresh -----------------------------------

var (
	errMetadataUnavailable = newError(http.StatusConflict, "metadata_unavailable",
		"source metadata is not enabled on this server")
	errStorageNotStored = newError(http.StatusConflict, "storage_not_stored",
		"the input of this job is not stored and verified yet; metadata can be refreshed only for a stored input")
	errRefreshInProgress = newError(http.StatusConflict, "metadata_refresh_in_progress",
		"a metadata refresh of this asset revision is already in progress; retry after it finished")
)

// refreshMetadata creates an explicit p1-metadata-refresh-v1 job for the
// asset revision of a visible job that stores its input permanently and
// whose storage is stored. It never uploads, deletes or resets storage. At
// most one refresh per revision is active: an existing visible one is
// returned (200), another principal's is 409 metadata_refresh_in_progress.
// A non-admin's new refresh within api.metadata_refresh_min_interval of the
// revision's last metadata attempt or refresh request is 429
// metadata_refresh_too_soon with Retry-After (a key replay still returns
// its job); admins are exempt.
func (s *Server) refreshMetadata(w http.ResponseWriter, r *http.Request, p *principal) {
	key, e := idempotencyKey(r)
	if e == nil {
		e = s.requireEmptyBody(w, r)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	if s.st.Metadata == nil || s.st.Storage == nil {
		s.writeError(w, r, errMetadataUnavailable)
		return
	}
	if !jobs.StoresPermanently(j.PlanVersion) {
		s.writeError(w, r, errNotStorageJob)
		return
	}
	rec, err := s.st.Storage.ForRevision(r.Context(), j.AssetID, j.AssetRevision)
	switch {
	case errors.Is(err, jobs.ErrNotFound) || err == nil && rec.State != storage.StateStored:
		s.writeError(w, r, errStorageNotStored)
		return
	case err != nil:
		s.storeError(w, r, "get storage", err)
		return
	}
	traceID := requestID(r.Context())
	minInterval := s.opts.MetadataRefreshMinInterval
	if p.admin {
		minInterval = 0
	}
	job, created, err := s.st.Metadata.CreateMetadataRefresh(r.Context(), p.name, p.admin, j.AssetID, j.AssetRevision, key, traceID, minInterval)
	var tooSoon *metadata.RefreshTooSoonError
	switch {
	case errors.Is(err, jobs.ErrConflict):
		s.conflict(w, r)
	case errors.As(err, &tooSoon):
		secs := int((tooSoon.RetryAfter + time.Second - 1) / time.Second)
		s.writeError(w, r, &apiError{status: http.StatusTooManyRequests, code: "metadata_refresh_too_soon",
			message:    "the metadata of this asset revision was read or a refresh was requested recently; retry later",
			retryAfter: max(secs, 1)})
	case errors.Is(err, metadata.ErrNotStored), errors.Is(err, jobs.ErrInvalidTransition):
		s.writeError(w, r, errStorageNotStored)
	case errors.Is(err, jobs.ErrInputInvalidated):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "input_invalidated",
			"the job's bound asset revision is no longer active"))
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errJobNotFound)
	case err != nil:
		s.storeError(w, r, "create metadata refresh", err)
	case created:
		w.Header().Set("Location", jobPath(job.ID))
		s.metrics.jobsAccepted.Add(1)
		s.metrics.metadataRefreshes.Add(1)
		s.log.Info("metadata refresh accepted", "request_id", traceID, "job_id", job.ID, "source_job_id", j.ID,
			"asset_id", job.AssetID, "principal", p.name)
		s.writeJSON(w, r, http.StatusAccepted, summarize(job))
	case job.Principal == p.name && job.IdempotencyKey == key:
		s.replay(w, r, job)
	case p.canSee(job.Principal):
		// The revision already has an active refresh the caller may see.
		w.Header().Set("Location", jobPath(job.ID))
		s.writeJSON(w, r, http.StatusOK, summarize(job))
	default:
		s.writeError(w, r, errRefreshInProgress)
	}
}

// --- metadata event payloads ------------------------------------------------

// Metadata event payload fields streamed to every principal: versions,
// digests, states and codes only — never tags, tag types or source.
var metadataEventFields = map[string]bool{
	"asset_id": true, "asset_revision": true, "metadata_version": true, "version": true, "previous_version": true,
	"digest": true, "new_version": true, "state": true, "code": true, "error_code": true,
	"refresh_job_id": true, "job_id": true, "step": true, "attempt": true, "reason": true,
	"superseded_observation": true,
}

// metadataAdminFields are additionally streamed to administrators: the
// post identity and the conflicting digest (a non-admin's post binding may
// be a duplicate; see hideDuplicate), and the requesting principal (actor;
// never streamed to a non-admin, see redactActor).
var metadataAdminFields = map[string]bool{
	"actor": true, "booru_instance": true, "instance": true, "post_id": true, "reported_md5": true, "conflict_md5": true,
	"booru_md5": true, "stored_md5": true,
}

// metadataStepFields are the snapshot version keys the metadata step adds
// to its step.succeeded payload. For a non-admin stream of a revision bound
// to a post its upload did not create, redact removes exactly these from
// non-metadata events (never generic keys such as digest of other events).
var metadataStepFields = []string{"metadata_version", "new_version", "previous_version"}

// metadataSnapshotFields identify or order the post's snapshots. They are
// not streamed to a non-admin whose revision is bound to a post its upload
// did not create (hideDuplicate), like the snapshot object of the job.
var metadataSnapshotFields = map[string]bool{
	"metadata_version": true, "version": true, "previous_version": true, "new_version": true, "digest": true,
	"observed_at": true, "conflict_md5": true, "conflict_booru_md5": true, "superseded_observation": true,
}

// maxMetadataEventValue bounds one streamed string value.
const maxMetadataEventValue = 128

// isMetadataEvent reports whether an event type is a metadata.* event.
func isMetadataEvent(t string) bool { return strings.HasPrefix(t, "metadata.") }

// metadataEventPayload reduces a metadata.* payload to the allowlisted
// scalar fields (strings at most maxMetadataEventValue bytes); nested
// values, unknown fields and oversized strings are dropped, so a payload
// can never carry metadata content even if a writer added it. hideSnapshot
// (a non-admin stream of a revision bound to a post its upload did not
// create) also drops metadataSnapshotFields.
func metadataEventPayload(data json.RawMessage, admin, hideSnapshot bool) json.RawMessage {
	var m map[string]json.RawMessage
	if json.Unmarshal(data, &m) != nil {
		return omittedPayload
	}
	out := map[string]json.RawMessage{}
	for k, v := range m {
		if !metadataEventFields[k] && !(admin && metadataAdminFields[k]) || hideSnapshot && metadataSnapshotFields[k] {
			continue
		}
		v = bytes.TrimSpace(v)
		if len(v) == 0 || v[0] == '{' || v[0] == '[' || v[0] == '"' && len(v) > maxMetadataEventValue+2 {
			continue
		}
		out[k] = v
	}
	b, err := json.Marshal(out)
	if err != nil {
		return omittedPayload
	}
	return b
}
