package api

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// StorageStore reads the permanent storage of asset revisions (plans
// p1-storage-v1 and p1-storage-v2) and runs the operator reconcile. It is optional: without
// it the storage plan cannot be selected, job snapshots carry no storage
// object and the reconcile endpoint answers 409 storage_unavailable.
type StorageStore interface {
	// ForRevision returns the storage record of an asset revision, or
	// jobs.ErrNotFound when it has none (P0 inputs, or a storage job whose
	// ingestion step has not opened its record yet).
	storage.Reader
	// ReconcileStorage re-queues the ingestion step of a storage job whose
	// upload may have created a post (effective state uncertain or
	// unresolved, or a send recorded without a confirmed outcome), with
	// the duplicate-risk acknowledgement, and records a
	// storage.reconcile_requested job event naming actor. It never revives
	// a canceled job (jobs.ErrCanceled). It returns the updated job, or
	// jobs.ErrNotFound (no such job),
	// jobs.ErrInvalidTransition or jobs.ErrConflict (not applicable:
	// already stored, not a storage job, the step is still active, or a
	// failed/pending storage without any send, which a plain retry
	// handles) or jobs.ErrInputInvalidated (the input is no longer
	// active).
	ReconcileStorage(ctx context.Context, jobID, actor string) (jobs.Job, error)
	// StagingDiscarded reports whether the staged input of the revision
	// was discarded without ever being sent (a canceled or failed upload,
	// released after the staging retention); used for revisions without a
	// storage record.
	StagingDiscarded(ctx context.Context, assetID string, revision int) (bool, error)
}

// Staging states of a storage view.
const (
	stagingRetained = "retained"
	stagingReleased = "released"
	// stagingDiscarded: released without ever being sent (canceled or
	// failed upload, after the staging retention); nothing was stored.
	stagingDiscarded = "discarded"
)

// storageView is the storage object of a job snapshot. It never carries a
// file path, a Booru URL or a credential; the post is identified by the
// logical Booru instance and its post ID only.
type storageView struct {
	// State is the storage state of the job's asset revision (shared by
	// every job bound to the same revision).
	State         string  `json:"state"`
	BooruInstance *string `json:"booru_instance"`
	PostID        *int64  `json:"post_id"`
	UploadSHA256  *string `json:"upload_sha256"`
	StoredSHA256  *string `json:"stored_sha256"`
	BooruMD5      *string `json:"booru_md5"`
	Transformed   *bool   `json:"transformed"`
	Provenance    *string `json:"provenance"`
	VerifiedAt    *string `json:"verified_at"`
	// Staging tells whether the staged original is still held
	// (retained), was released after verified storage (released) or was
	// discarded without ever being sent (discarded).
	Staging          string  `json:"staging"`
	UnresolvedReason *string `json:"unresolved_reason"`
	ExactReused bool `json:"exact_reused,omitempty"`
	ResolvedAssetID string `json:"resolved_asset_id,omitempty"`
	ResolvedRevision int `json:"resolved_asset_revision,omitempty"`
}

func optString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// hideDuplicate reports whether p must not see which post a record is bound
// to. A non-admin sees the post only when its own upload created it
// (provenance created): a duplicate_existing or reconciled binding may name
// a post that an earlier upload — possibly another principal's — created,
// so its post ID (and that provenance) would tell a non-admin that someone
// already stored the same image. Administrators see everything.
func hideDuplicate(p *principal, prov storage.Provenance) bool {
	return !p.admin && prov != storage.ProvenanceCreated
}

// viewStorage renders rec for p (see hideDuplicate: post_id and provenance
// are null for a non-admin's duplicate_existing binding; the state is
// still shown).
func viewStorage(rec storage.Record, p *principal) *storageView {
	if hideDuplicate(p, rec.Provenance) {
		rec.PostID, rec.Provenance = 0, ""
	}
	v := &storageView{State: string(rec.State), BooruInstance: optString(string(rec.Instance)),
		BooruMD5: optString(rec.BooruMD5), Provenance: optString(string(rec.Provenance)),
		VerifiedAt: optTimestamp(rec.VerifiedAt), Staging: stagingRetained,ExactReused:rec.ExactReused,ResolvedAssetID:rec.ResolvedAssetID,ResolvedRevision:rec.ResolvedRevision}
	if rec.PostID > 0 {
		id := rec.PostID
		v.PostID = &id
	}
	if rec.UploadSHA256 != ([32]byte{}) {
		v.UploadSHA256 = optString(hex.EncodeToString(rec.UploadSHA256[:]))
	}
	if rec.StoredSHA256 != nil {
		v.StoredSHA256 = optString(hex.EncodeToString(rec.StoredSHA256[:]))
	}
	if rec.Transformed != nil {
		t := *rec.Transformed
		v.Transformed = &t
	}
	switch {
	case rec.StagingReleased:
		v.Staging = stagingReleased
	case rec.StagingDiscarded:
		v.Staging = stagingDiscarded
	}
	if rec.State == storage.StateUnresolved || rec.State == storage.StateFailed {
		v.UnresolvedReason = optString(rec.UnresolvedReason)
	}
	return v
}

// jobStorage returns the storage object of a visible job for p: the record
// of its asset revision when there is one; for a storage-plan job whose
// record does not exist (its ingestion never opened it) a placeholder —
// pending while the job runs, failed once the job is terminal (nothing
// was sent; staging discarded once its input was discarded) — and nil
// otherwise. It also returns the record itself (nil
// when there is none), which decides metadata visibility.
func (s *Server) jobStorage(ctx context.Context, j jobs.Job, p *principal) (*storageView, *storage.Record, error) {
	if s.st.Storage == nil {
		return nil, nil, nil
	}
	rec, err := s.st.Storage.ForRevision(ctx, j.AssetID, j.AssetRevision)
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		if !jobs.StoresPermanently(j.PlanVersion) {
			return nil, nil, nil
		}
		v := &storageView{State: string(storage.StatePending), Staging: stagingRetained}
		if j.State.Terminal() {
			v.State = string(storage.StateFailed)
			discarded, err := s.st.Storage.StagingDiscarded(ctx, j.AssetID, j.AssetRevision)
			if err != nil {
				return nil, nil, err
			}
			if discarded {
				v.Staging = stagingDiscarded
			}
		}
		return v, nil, nil
	case err != nil:
		return nil, nil, err
	}
	return viewStorage(rec, p), &rec, nil
}

// --- POST /v1/jobs/{id}/storage/reconcile ----------------------------------

type reconcileRequest struct {
	AcknowledgeDuplicateRisk *bool `json:"acknowledge_duplicate_risk"`
}

var (
	errReconcileAck = badRequest("acknowledgement_required",
		`reconciling may upload the image again and create a duplicate post if the earlier upload is not found; send {"acknowledge_duplicate_risk": true}`)
	errNotStorageJob = newError(http.StatusConflict, "not_a_storage_job",
		"this job does not store its input permanently (plans "+strings.Join(jobs.StoragePlanVersions(), ", ")+" only)")
	errStorageUnavailable = newError(http.StatusConflict, "storage_unavailable",
		"permanent storage is not enabled on this server")
	errAlreadyStored = newError(http.StatusConflict, "storage_already_stored",
		"the input of this job is already stored and verified; nothing to reconcile")
	errReconcileNotApplicable = newError(http.StatusConflict, "reconcile_not_applicable",
		"only a storage job whose upload may have created a post (storage uncertain or unresolved, or a send recorded without a confirmed outcome) and whose ingestion step has ended can be reconciled; a failed or pending storage without any send is retried with POST /v1/jobs/{id}/retry")
	errReconcileRequired = newError(http.StatusConflict, "reconcile_required",
		"the upload outcome of this storage job is uncertain or unresolved; an admin must reconcile it with POST /v1/jobs/{id}/storage/reconcile")
)

// reconcileStorage lets an admin re-run the ingestion step of an uncertain
// or unresolved storage job. The step first looks the upload up in the
// Booru and may then re-send the identical bytes (bounded by
// ingestion.max_sends): the caller must acknowledge the duplicate risk.
func (s *Server) reconcileStorage(w http.ResponseWriter, r *http.Request, p *principal) {
	var req reconcileRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	if req.AcknowledgeDuplicateRisk == nil || !*req.AcknowledgeDuplicateRisk {
		s.writeError(w, r, errReconcileAck)
		return
	}
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	if s.st.Storage == nil {
		s.writeError(w, r, errStorageUnavailable)
		return
	}
	if !jobs.StoresPermanently(j.PlanVersion) {
		s.writeError(w, r, errNotStorageJob)
		return
	}
	rec, err := s.st.Storage.ForRevision(r.Context(), j.AssetID, j.AssetRevision)
	switch {
	case err == nil && rec.State == storage.StateStored:
		s.writeError(w, r, errAlreadyStored)
		return
	case err != nil && !errors.Is(err, jobs.ErrNotFound):
		s.storeError(w, r, "get storage", err)
		return
	}
	job, err := s.st.Storage.ReconcileStorage(r.Context(), j.ID, p.name)
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errJobNotFound)
	case errors.Is(err, jobs.ErrInputInvalidated):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "input_invalidated",
			"the job's bound asset revision is no longer active"))
	case errors.Is(err, jobs.ErrCanceled):
		s.writeError(w, r, newError(http.StatusConflict, "job_canceled",
			"cancellation of this job was requested; reconcile does not revive it (its staged input stays retained)"))
	case errors.Is(err, jobs.ErrInvalidTransition), errors.Is(err, jobs.ErrConflict):
		s.writeError(w, r, errReconcileNotApplicable)
	case err != nil:
		s.storeError(w, r, "reconcile storage", err)
	default:
		s.metrics.storageReconciles.Add(1)
		s.log.Info("storage reconcile requested", "request_id", requestID(r.Context()), "job_id", job.ID,
			"asset_id", job.AssetID, "principal", p.name, "acknowledge_duplicate_risk", true)
		s.writeJSON(w, r, http.StatusAccepted, summarize(job))
	}
}
