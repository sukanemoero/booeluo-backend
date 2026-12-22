package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

// ScopeUpload is the idempotency scope of POST /v1/uploads.
const ScopeUpload = "POST/v1/uploads"

// UploadHeaderBytes is the largest image header accepted: format and
// dimensions must be decodable from the first UploadHeaderBytes of the
// body. It is read (and checked) before any file is created.
const UploadHeaderBytes = 128 << 10

// discardTimeout bounds the database check and file removal after a failed
// upload commit.
const discardTimeout = 5 * time.Second

// UploadStore accepts a staged input and its job in one transaction
// (postgres.JobStore.CreateStaged).
type UploadStore interface {
	// CreateStagedWithin registers the input and accepts its job unless the
	// principal's retained staged inputs plus this one exceed q
	// (jobs.ErrStagingPrincipalQuotaExceeded, nothing committed); the zero
	// quota bounds nothing. A replay is never refused by the quota.
	CreateStagedWithin(ctx context.Context, c jobs.AssetContent, q jobs.StagingQuota, build func(assetID string, revision int) (jobs.NewJob, error)) (jobs.Job, bool, error)
	// StagedUsage returns what the principal holds in staging (an early,
	// lock-free check; CreateStagedWithin decides).
	StagedUsage(ctx context.Context, principal string) (jobs.StagingUsage, error)
}

// Staging is the Processing-owned staging storage (staging.Store). Errors
// wrap jobs.ErrStagingQuotaExceeded or jobs.ErrStagingFull when space is
// the problem.
type Staging interface {
	// Begin reserves reserve bytes of the quota and starts an upload.
	Begin(reserve int64) (staged.Upload, error)
	// Remove deletes a committed file (missing is not an error).
	Remove(key string) (bool, error)
}

// UploadOptions configures POST /v1/uploads.
type UploadOptions struct {
	// Enabled turns the endpoint on (it answers 404 uploads_disabled
	// otherwise); Stores.Uploads and Stores.Staging are then required.
	Enabled bool
	// MaxBytes bounds one upload body.
	MaxBytes int64
	// MaxPixels bounds width x height.
	MaxPixels int64
	// AllowedFormats lists the accepted image formats. The storage plan
	// accepts only the Booru-supported subset (storageFormats).
	AllowedFormats []media.Format
	// DefaultPlan is the plan of an upload without ?plan= (empty:
	// p0-embedding-v1, so existing clients are unchanged).
	DefaultPlan string
	// MaxBytesPerPrincipal and MaxFilesPerPrincipal bound what one
	// non-admin principal holds in staging (retained inputs plus its
	// uploads in progress); 0 is unlimited. Admins are bound by the global
	// quota only.
	MaxBytesPerPrincipal int64
	MaxFilesPerPrincipal int
}

// principalQuota returns the staging quota of p (zero: unlimited, for
// admins).
func (o UploadOptions) principalQuota(p *principal) jobs.StagingQuota {
	if p.admin {
		return jobs.StagingQuota{}
	}
	return jobs.StagingQuota{MaxBytes: o.MaxBytesPerPrincipal, MaxFiles: o.MaxFilesPerPrincipal}
}

// storageFormats are the formats the storage plan accepts: those the
// Booru (Moebooru) stores and whose header is validated here.
var storageFormats = []media.Format{media.PNG, media.JPEG}

func (o UploadOptions) defaultPlan() string {
	if o.DefaultPlan == "" {
		return jobs.P0PlanVersion
	}
	return o.DefaultPlan
}

// planFormats returns the formats accepted under plan v.
func (o UploadOptions) planFormats(v string) []media.Format {
	if !jobs.StoresPermanently(v) {
		return o.AllowedFormats
	}
	var out []media.Format
	for _, f := range o.AllowedFormats {
		if slices.Contains(storageFormats, f) {
			out = append(out, f)
		}
	}
	return out
}

func (o UploadOptions) validate() []error {
	if !o.Enabled {
		return nil
	}
	var errs []error
	if o.MaxBytes < 1 || o.MaxPixels < 1 {
		errs = append(errs, errors.New("api: upload max bytes and max pixels must be positive"))
	}
	if o.MaxBytesPerPrincipal < 0 || o.MaxFilesPerPrincipal < 0 ||
		o.MaxBytesPerPrincipal > 0 && o.MaxBytesPerPrincipal < o.MaxBytes {
		errs = append(errs, errors.New("api: per-principal staging bounds must be 0 (unlimited) or positive, bytes at least the upload max bytes"))
	}
	if len(o.AllowedFormats) == 0 {
		errs = append(errs, errors.New("api: at least one upload format must be allowed"))
	}
	for i, f := range o.AllowedFormats {
		if !f.Valid() || slices.Contains(o.AllowedFormats[:i], f) {
			errs = append(errs, fmt.Errorf("api: upload format %q is unknown or repeated", f))
		}
	}
	if !jobs.IsUploadPlan(o.defaultPlan()) {
		errs = append(errs, fmt.Errorf("api: upload default plan %q is not a selectable upload plan", o.DefaultPlan))
	} else if len(o.planFormats(o.defaultPlan())) == 0 {
		errs = append(errs, fmt.Errorf("api: upload default plan %q accepts none of the allowed formats", o.DefaultPlan))
	}
	return errs
}

func mediaTypes(fs []media.Format) string {
	ts := make([]string, len(fs))
	for i, f := range fs {
		ts[i] = f.MediaType()
	}
	return strings.Join(ts, ", ")
}

// uploadPlan is the plan an upload selected (?plan=) or the default, with
// the formats it accepts and how its input is staged.
type uploadPlan struct {
	plan    jobs.Plan
	formats []media.Format
	source  jobs.SourceType
	// storage is the input's "storage" value at acceptance.
	storage string
}

var (
	errUnknownPlan = badRequest("unknown_plan",
		"plan must be one of: "+strings.Join(jobs.UploadPlanVersions(), ", "))
	errPlanUnavailable = badRequest("plan_unavailable", "this plan is not enabled on this server")
)

// planUnavailable is errPlanUnavailable with the reason appended to the
// message (same status and code).
func planUnavailable(reason string) *apiError {
	if reason == "" {
		return errPlanUnavailable
	}
	return badRequest(errPlanUnavailable.code, errPlanUnavailable.message+": "+reason)
}

// admissionPlan returns the plan a NEW job of the given known version is
// admitted under: the plan bound to the configured provider profiles
// (Options.SemanticBindings). It refuses with plan_unavailable a plan that
// Options.PlanAvailable reports unavailable, and one that binds a
// capability no profile is configured for. Replays never use it: a job is
// compared with its own persisted plan (jobs.BoundPlan).
func (s *Server) admissionPlan(version string)(jobs.Plan,*apiError){
    ctx,cancel:=context.WithTimeout(context.Background(),s.opts.RequestTimeout);defer cancel()
    return s.admissionPlanContext(ctx,version,"","")
}
func (s *Server) admissionPlanContext(ctx context.Context,version,principal,batch string)(jobs.Plan,*apiError){
    if s.opts.ManagedPlan!=nil{
        plan,err:=s.opts.ManagedPlan(ctx,version,principal,batch)
        switch{
        case err==nil:return plan,nil
        case errors.Is(err,jobs.ErrNotFound):return jobs.Plan{},errUnknownPlan
        case errors.Is(err,airegistry.ErrConflict):return jobs.Plan{},newError(http.StatusConflict,"configuration_conflict","batch is pinned to another plan or configuration")
        default:return jobs.Plan{},planUnavailable("required managed profiles or execution roles are unavailable")
        }
    }
	if available := s.opts.PlanAvailable; available != nil {
		if ok, reason := available(version); !ok {
			return jobs.Plan{}, planUnavailable(reason)
		}
	}
	b := s.opts.SemanticBindings.OrDefault()
	plan, err := jobs.PlanWithBindings(version, b)
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		return jobs.Plan{}, errUnknownPlan
	case err != nil:
		if missing := b.Missing(version); len(missing) > 0 {
			return jobs.Plan{}, planUnavailable("no provider profile is configured for " + strings.Join(missing, ", "))
		}
		return jobs.Plan{}, planUnavailable("its provider profiles are not configured correctly")
	}
	return plan, nil
}

// selectPlan resolves the ?plan= parameter (upload plans only:
// jobs.IsUploadPlan; the metadata refresh plan is created only by the
// refresh endpoint and is an unknown_plan here) or the default plan.
func (s *Server) selectPlan(q map[string][]string)(uploadPlan,*apiError){
    ctx,cancel:=context.WithTimeout(context.Background(),s.opts.RequestTimeout);defer cancel()
    return s.selectPlanContext(ctx,q,"","",nil)
}
func (s *Server) selectPlanContext(ctx context.Context,q map[string][]string,principal,batch string,existing *jobs.Job)(uploadPlan,*apiError){
	v := s.opts.Uploads.defaultPlan()
	if vs, ok := q["plan"]; ok {
		v = vs[0]
	}else if existing!=nil{
		v=existing.PlanVersion
	}
	if !jobs.IsUploadPlan(v) {
		return uploadPlan{}, errUnknownPlan
	}
	var plan jobs.Plan
    if existing!=nil{
        if existing.PlanVersion!=v{return uploadPlan{},newError(http.StatusConflict,"idempotency_conflict","plan differs from the accepted upload")}
        var err error
        plan,err=jobs.BoundPlan(*existing);if err!=nil{return uploadPlan{},errPlanUnavailable}
    }else{
        var e *apiError
        plan,e=s.admissionPlanContext(ctx,v,principal,batch)
        if e!=nil{return uploadPlan{},e}
    }
	up := uploadPlan{plan: plan, formats: s.opts.Uploads.planFormats(plan.Version),
		source: jobs.SourceStagedMock, storage: "mock_staging"}
	if jobs.StoresPermanently(plan.Version) {
		up.source, up.storage = jobs.SourceStagedUpload, "booru_pending"
		if s.st.Storage == nil {
			return uploadPlan{}, errPlanUnavailable
		}
	}
	if jobs.AcquiresMetadata(plan.Version) && s.st.Metadata == nil {
		return uploadPlan{}, errPlanUnavailable
	}
	if len(up.formats) == 0 {
		return uploadPlan{}, errPlanUnavailable
	}
	return up, nil
}

// sameUpload reports whether an upload of content (digest, size, format)
// selecting plan version planVersion repeats the upload that created job.
// The request identity is the content plus the plan version and the
// profile bindings the job was accepted with (its persisted plan document,
// jobs.BoundPlan) — never the currently configured bindings, which only
// apply to new jobs. Another plan version, or other content, is a
// different request.
func sameUpload(job jobs.Job, planVersion string, sum [32]byte, size int64, format string, writebackOptOut bool) bool {
	if job.PlanVersion != planVersion || job.WritebackOptOut != writebackOptOut {
		return false
	}
	own, err := jobs.BoundPlan(job)
	if err != nil {
		return false
	}
	h, err := own.UploadHashWithWriteback(sum, size, format, writebackOptOut)
	return err == nil && h == job.RequestHash
}

// --- representations -----------------------------------------------------

// uploadInput describes the staged input at acceptance. A staged_mock
// input (P0) is a mock input in a bounded scratch area, never permanent or
// backed-up image storage. A staged_upload input (plan p1-storage-v1 or
// p1-storage-v2) is
// retained in staging until the ingestion worker has stored and verified
// it in the Booru (storage "booru_pending"; permanent is false until then:
// GET /v1/jobs/{id} reports the storage state).
type uploadInput struct {
	SourceType string `json:"source_type"`
	SHA256     string `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	Format     string `json:"format"`
	Width      int    `json:"width"`
	Height     int    `json:"height"`
	Storage    string `json:"storage"`
	Permanent  bool   `json:"permanent"`
}

type uploadResponse struct {
	jobSummary
	Input uploadInput `json:"input"`
	// ExternalTransfer reports the upload-time external transfer approval
	// (?external_transfer=approve): approved or failed (omitted when not
	// requested).
	ExternalTransfer string `json:"external_transfer,omitempty"`
}

// --- POST /v1/uploads -------------------------------------------------------

var (
	errUploadsDisabled = newError(http.StatusNotFound, "uploads_disabled", "staged uploads are not enabled on this server")
	errUploadTooLarge  = newError(http.StatusRequestEntityTooLarge, "upload_too_large", "the upload exceeds the size limit")
	errEmptyUpload     = badRequest("empty_body", "the upload body is empty")
	errBodyIncomplete  = badRequest("body_incomplete", "the upload body is shorter than Content-Length")
	errLengthRequired  = newError(http.StatusLengthRequired, "length_required", "uploads require a Content-Length header")
	errBodyRead        = badRequest("body_read_failed", "the upload body could not be read completely")
	errUnknownFormat   = newError(http.StatusUnsupportedMediaType, "unsupported_image_format", "the content is not an accepted image format")
	errTypeMismatch    = newError(http.StatusUnsupportedMediaType, "content_type_mismatch", "Content-Type does not match the image content")
	errInvalidImage    = newError(http.StatusUnprocessableEntity, "invalid_image", "the image header is malformed or truncated")
	errTooManyPixels   = newError(http.StatusUnprocessableEntity, "too_many_pixels", "the image exceeds the pixel limit")
	errStagingQuota    = &apiError{status: http.StatusInsufficientStorage, code: "staging_quota_exceeded",
		message: "the staging quota is exhausted; retry later", retryAfter: 60}
	errStagingPrincipalQuota = &apiError{status: http.StatusInsufficientStorage, code: "staging_principal_quota_exceeded",
		message: "your share of the staging quota is exhausted; retry after your earlier uploads were stored or released", retryAfter: 60}
	errStagingFull = &apiError{status: http.StatusInsufficientStorage, code: "insufficient_storage",
		message: "the staging storage is full; retry later", retryAfter: 60}
	errStagingUnavailable = &apiError{status: http.StatusServiceUnavailable, code: "staging_unavailable",
		message: "the staging storage is temporarily unavailable; retry later", retryAfter: 5}
)

func (s *Server) uploadError(w http.ResponseWriter, r *http.Request, e *apiError) {
	s.metrics.uploadRejected(e.code)
	s.writeError(w, r, e)
}

// stagingError maps a staging storage error and logs it.
func (s *Server) stagingError(w http.ResponseWriter, r *http.Request, op string, err error) {
	e := errStagingUnavailable
	switch {
	case errors.Is(err, jobs.ErrStagingQuotaExceeded):
		e = errStagingQuota
	case errors.Is(err, jobs.ErrStagingFull):
		e = errStagingFull
	}
	s.log.Warn("staging operation failed", "request_id", requestID(r.Context()), "op", op, "error", err)
	s.uploadError(w, r, e)
}

// upload stages an input and accepts a job for it under the selected plan
// (?plan=, known plans only; default api.uploads.default_plan): P0 stages
// a mock input (staged_mock), p1-storage-v1 and p1-storage-v2 a retained
// input for permanent Booru storage (staged_upload, png and jpeg only;
// p1-storage-v2 then acquires the post's source metadata). The body is the raw
// image (Content-Type image/png, image/jpeg or image/x-portable-pixmap, as
// allowed). Order of checks: idempotency key, plan, Content-Type, declared
// length, then the image header (format sniffed from magic bytes, must
// match Content-Type; dimensions within the pixel limit) before any file
// is created. Then the key is looked up: an existing job is answered by
// hashing the body without storing it (200 replay or 409). Otherwise the
// body is streamed to a temporary file under the quota while hashing and
// counting, the file is made durable, and the asset and job are committed
// in one transaction. HTTP 202 is sent only after that commit.
func (s *Server) upload(w http.ResponseWriter, r *http.Request, p *principal) {
	o := s.opts.Uploads
	if !o.Enabled {
		s.uploadError(w, r, errUploadsDisabled)
		return
	}
	key, e := idempotencyKey(r)
	var sel uploadPlan
	var batch, filename string
	var writebackOptOut bool
	approveTransfer := false
	var prior *jobs.Job
	if e == nil {
		var q map[string][]string
		if q, e = parseQuery(r); e == nil {
			e = onlyParams(q, "plan", "external_transfer", "batch", "writeback", "filename")
		}
		if e == nil {
			writebackOptOut, e = parseWriteback(q)
		}
		if e == nil {
			batch, e = uploadBatchParam(q)
		}
		if e==nil && len(q["filename"])>0 {
			filename=q["filename"][0]
			if !jobs.ValidOriginalFilename(filename){e=badRequest("invalid_parameter","filename must be a UTF-8 basename of at most 255 bytes")}
		}
		if e == nil {
			if s.opts.ManagedPlan!=nil{
                j,err:=s.st.Jobs.FindByKey(r.Context(),p.name,ScopeUpload,key)
                if err==nil{prior=&j}else if !errors.Is(err,jobs.ErrNotFound){s.storeError(w,r,"find upload replay",err);return}
                sel,e=s.selectPlanContext(r.Context(),q,p.name,batch,prior)
            }else{sel,e=s.selectPlan(q)}
		}
		if e == nil {
			approveTransfer, e = s.uploadTransferParam(q)
		}
	}
	if e != nil {
		s.uploadError(w, r, e)
		return
	}
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	declared, ok := media.FromMediaType(mt)
	if err != nil || !ok || !slices.Contains(sel.formats, declared) {
		s.uploadError(w, r, newError(http.StatusUnsupportedMediaType, "unsupported_media_type",
			"Content-Type must be one of: "+mediaTypes(sel.formats)))
		return
	}
	// Content-Length is required: every upload reserves exactly its
	// declared size of the quota (a chunked body could only reserve
	// max_bytes, and a few slow ones could pin the whole quota).
	if r.ContentLength < 0 {
		s.uploadError(w, r, errLengthRequired)
		return
	}
	if r.ContentLength > o.MaxBytes {
		s.uploadError(w, r, errUploadTooLarge)
		return
	}
	if r.ContentLength == 0 || r.Body == nil || r.Body == http.NoBody {
		s.uploadError(w, r, errEmptyUpload)
		return
	}
	declaredSize := r.ContentLength
	body := http.MaxBytesReader(w, r.Body, o.MaxBytes)

	// Header first: a rejected header never creates a file. A body that
	// ends early (fewer bytes than Content-Length: the client aborted) is
	// rejected below by the size check, never accepted as complete.
	head := make([]byte, min(int64(UploadHeaderBytes), declaredSize))
	n, err := io.ReadFull(body, head)
	ended := false
	switch {
	case err == nil:
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		ended = true
	default:
		s.uploadError(w, r, readError(err))
		return
	}
	head = head[:n]
	if ended && int64(n) != declaredSize {
		s.uploadError(w, r, errBodyIncomplete)
		return
	}
	info, err := media.DecodeHeader(head)
	switch {
	case errors.Is(err, media.ErrUnknownFormat):
		s.uploadError(w, r, errUnknownFormat)
		return
	case err != nil:
		s.uploadError(w, r, errInvalidImage)
		return
	case info.Format != declared:
		s.uploadError(w, r, errTypeMismatch)
		return
	case info.Pixels() > o.MaxPixels:
		s.uploadError(w, r, errTooManyPixels)
		return
	}

	// Idempotency before anything is written: under an existing key the
	// body is only hashed and compared (no file, no quota), so a replay or
	// conflict never stores anything. A same-key request that commits
	// while this one streams is resolved by the accepting transaction.
	lookupCtx, cancelLookup := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	existing, err := s.st.Jobs.FindByKey(lookupCtx, p.name, ScopeUpload, key)
	cancelLookup()
	found := err == nil
	if err != nil && !errors.Is(err, jobs.ErrNotFound) {
		s.storeError(w, r, "find job by key", err)
		return
	}

	var up staged.Upload
	h := sha256.New()
	dst := io.Writer(h)
	quota := o.principalQuota(p)
	if !found {
		if !quota.Unlimited() {
			usageCtx, cancelUsage := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
			usage, err := s.st.Uploads.StagedUsage(usageCtx, p.name)
			cancelUsage()
			if err != nil {
				s.storeError(w, r, "staged usage", err)
				return
			}
			release, ok := s.reserveForPrincipal(p.name, usage, declaredSize, quota)
			if !ok {
				s.uploadError(w, r, errStagingPrincipalQuota)
				return
			}
			defer release()
		}
		if up, err = s.st.Staging.Begin(declaredSize); err != nil {
			s.stagingError(w, r, "begin upload", err)
			return
		}
		defer up.Abort() // no-op after a successful Commit
		dst = io.MultiWriter(h, up)
	}
	if _, err := dst.Write(head); err != nil {
		s.stagingError(w, r, "write", err)
		return
	}
	size := int64(n)
	if !ended {
		copied, rerr, werr := copyBody(dst, body)
		size += copied
		switch {
		case werr != nil:
			s.stagingError(w, r, "write", werr)
			return
		case rerr != nil:
			s.uploadError(w, r, readError(rerr))
			return
		}
	}
	if size != declaredSize {
		s.uploadError(w, r, errBodyIncomplete)
		return
	}
	// The body is complete. The database phase gets a fresh
	// api.request_timeout (the body itself was bounded by the server read
	// timeout); the context still ends when the client goes away or the
	// server closes. The write deadline is extended likewise so the
	// response can still be written after a long upload.
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(s.opts.WriteTimeout))
	var sum [32]byte
	h.Sum(sum[:0])
	// The plan version (and its profile bindings) is part of the request
	// hash: the same key with the same bytes under another plan is a
	// conflict, never a replay. An existing job is compared under its own
	// persisted plan (sameUpload), so a replay stays a replay after the
	// configured profile bindings changed.
	plan := sel.plan
	reqHash, err := plan.UploadHashWithWriteback(sum, size, string(info.Format), writebackOptOut)
	if err != nil {
		s.uploadError(w, r, errInvalidArgument)
		return
	}
	in := uploadInput{SourceType: string(sel.source), SHA256: hex.EncodeToString(sum[:]), SizeBytes: size,
		Format: string(info.Format), Width: info.Width, Height: info.Height, Storage: sel.storage, Permanent: false}
	if found {
		if !sameUpload(existing, plan.Version, sum, size, string(info.Format), writebackOptOut) {
			s.metrics.uploadRejected("idempotency_conflict")
			s.conflict(w, r)
			return
		}
		s.replayUpload(w, r, existing, in)
		return
	}

	storageKey, err := up.Commit(info.Format.Extension())
	if err != nil {
		s.stagingError(w, r, "commit file", err)
		return
	}
	content := jobs.AssetContent{SourceType: sel.source, StorageRef: storageKey, Size: size, SHA256: sum}
	traceID := requestID(r.Context())
	job, created, err := s.st.Uploads.CreateStagedWithin(r.Context(), content, quota, func(assetID string, revision int) (jobs.NewJob, error) {
		nj, err := plan.NewStagedJob(jobs.Submission{Principal: p.name, Scope: ScopeUpload, IdempotencyKey: key,
			AssetID: assetID, AssetRevision: revision, TraceID: traceID}, reqHash)
		nj.UploadBatch = batch
		nj.OriginalFilename = filename
		nj.WritebackOptOut = writebackOptOut
		return nj, err
	})
	if errors.Is(err, jobs.ErrConflict) {
		// The store compares the stored hash with the hash under the
		// currently configured bindings. A same-key job that committed
		// while this request streamed may have been admitted under other
		// bindings (configuration change, or another API instance): it is
		// a replay when it is the same upload under its own plan.
		if j, ferr := s.st.Jobs.FindByKey(r.Context(), p.name, ScopeUpload, key); ferr == nil &&
			sameUpload(j, plan.Version, sum, size, string(info.Format), writebackOptOut) {
			job, created, err = j, false, nil
		}
	}
	switch {
	case errors.Is(err, jobs.ErrConflict):
		// A concurrent request with the same key and different content
		// committed first; this transaction was rolled back.
		s.discardFile(r, storageKey, "idempotency conflict")
		s.metrics.uploadRejected("idempotency_conflict")
		s.conflict(w, r)
	case errors.Is(err, jobs.ErrStagingPrincipalQuotaExceeded):
		// Another upload of the principal committed while this one
		// streamed; this transaction was rolled back.
		s.discardFile(r, storageKey, "principal staging quota")
		s.uploadError(w, r, errStagingPrincipalQuota)
	case err != nil:
		s.afterFailedCommit(r, sel.source, storageKey, err)
		s.storeError(w, r, "accept staged upload", err)
	case !created:
		// A concurrent request with the same key and content committed
		// first; this transaction was rolled back.
		s.discardFile(r, storageKey, "concurrent replay")
		if approveTransfer {
			s.uploadApproval(r, p, job)
		}
		s.replayUpload(w, r, job, in)
	default:
		w.Header().Set("Location", jobPath(job.ID))
		s.metrics.jobsAccepted.Add(1)
		s.metrics.uploadsAccepted.Add(1)
		s.metrics.uploadBytes.Add(uint64(size))
		if sel.source == jobs.SourceStagedUpload {
			s.metrics.storageUploads.Add(1)
		}
		s.log.Info("staged upload accepted", "request_id", traceID, "job_id", job.ID, "asset_id", job.AssetID,
			"trace_id", job.TraceID, "principal", p.name, "plan_version", plan.Version, "format", info.Format, "size_bytes", size)
		resp := uploadResponse{jobSummary: summarize(job), Input: in}
		if approveTransfer {
			// Written before the response and long before any provider
			// step can run (ingestion, verify_stored and attributes come
			// first); every provider step re-checks it before sending.
			resp.ExternalTransfer = s.uploadApproval(r, p, job)
		}
		s.writeJSON(w, r, http.StatusAccepted, resp)
	}
}

// uploadTransferParam validates ?external_transfer= (only "approve").
func (s *Server) uploadTransferParam(q map[string][]string) (bool, *apiError) {
	vs, ok := q["external_transfer"]
	if !ok {
		return false, nil
	}
	if len(vs) != 1 || vs[0] != "approve" {
		return false, badRequest("invalid_parameter", "external_transfer must be approve")
	}
	if s.st.Transfers == nil {
		return false, errTransfersNotEnabled
	}
	return true, nil
}

// uploadApproval grants the uploader's external transfer approval for the
// new asset (the uploader owns it). A failure is logged and reported; the
// job proceeds and its provider steps then fail with
// transfer_not_approved without sending anything.
func (s *Server) uploadApproval(r *http.Request, p *principal, job jobs.Job) string {
	if _, _, err := s.st.Transfers.Approve(r.Context(), viewer(p), job.AssetID, "approved at upload"); err != nil {
		s.log.Warn("upload-time external transfer approval failed", "job_id", job.ID, "asset_id", job.AssetID, "error", err)
		return "failed"
	}
	s.log.Info("external transfer approved", "asset_id", job.AssetID, "principal", p.name, "at_upload", true)
	return "approved"
}

// reserveForPrincipal admits an upload of size bytes for principal name
// when its retained staged inputs (usage, read from the database) plus its
// uploads in progress in this process plus this one fit q, and then
// counts it as in progress until release is called. Uploads in progress
// are counted so that concurrent uploads of one principal cannot together
// pin more than its share of the global quota while they stream; the
// accepting transaction re-checks the committed inputs
// (CreateStagedWithin). An input counted both as committed and as still in
// progress (between its commit and release) only makes the check stricter.
func (s *Server) reserveForPrincipal(name string, usage jobs.StagingUsage, size int64, q jobs.StagingQuota) (release func(), ok bool) {
	s.upMu.Lock()
	defer s.upMu.Unlock()
	cur := s.upInFlight[name]
	if !q.Admits(jobs.StagingUsage{Bytes: usage.Bytes + cur.Bytes, Files: usage.Files + cur.Files}, size) {
		return nil, false
	}
	if s.upInFlight == nil {
		s.upInFlight = map[string]jobs.StagingUsage{}
	}
	s.upInFlight[name] = jobs.StagingUsage{Bytes: cur.Bytes + size, Files: cur.Files + 1}
	var once sync.Once
	return func() {
		once.Do(func() {
			s.upMu.Lock()
			defer s.upMu.Unlock()
			c := s.upInFlight[name]
			c.Bytes -= size
			c.Files--
			if c.Files <= 0 {
				delete(s.upInFlight, name)
				return
			}
			s.upInFlight[name] = c
		})
	}, true
}

func (s *Server) replayUpload(w http.ResponseWriter, r *http.Request, job jobs.Job, in uploadInput) {
	s.metrics.jobsReplayed.Add(1)
	w.Header().Set("Location", jobPath(job.ID))
	w.Header().Set("Idempotent-Replayed", "true")
	s.writeJSON(w, r, http.StatusOK, uploadResponse{jobSummary: summarize(job), Input: in})
}

// afterFailedCommit handles the file of an upload whose transaction
// failed. The file is removed only when the failure happened before COMMIT
// and the database confirms no revision references it; when the commit
// outcome is unknown (or the check fails) it is kept: either the job was
// accepted after all (a replay returns it) or the cleanup loop removes the
// orphan after the grace period.
func (s *Server) afterFailedCommit(r *http.Request, st jobs.SourceType, key string, cause error) {
	rid := requestID(r.Context())
	if errors.Is(cause, jobs.ErrCommitOutcomeUnknown) {
		s.metrics.uploadFilesKept.Add(1)
		s.log.Warn("staged upload commit outcome unknown; file kept for replay or reconciliation", "request_id", rid)
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), discardTimeout)
	defer cancel()
	_, err := s.st.Assets.GetBySourceKey(ctx, st, key)
	if errors.Is(err, jobs.ErrNotFound) {
		s.discardFile(r, key, "transaction failed")
		return
	}
	s.metrics.uploadFilesKept.Add(1)
	s.log.Warn("staged upload failed but its registration could not be ruled out; file kept for reconciliation",
		"request_id", rid, "check_error", err)
}

// discardFile removes the committed file of an upload that was not
// accepted. A failure leaves an orphan for the cleanup loop.
func (s *Server) discardFile(r *http.Request, key, why string) {
	if _, err := s.st.Staging.Remove(key); err != nil {
		s.metrics.uploadFilesKept.Add(1)
		s.log.Warn("could not remove staged file of a rejected upload; left for reconciliation", "request_id", requestID(r.Context()),
			"reason", why, "error", err)
		return
	}
	s.metrics.uploadFilesDiscarded.Add(1)
}

func readError(err error) *apiError {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		return errUploadTooLarge
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return errBodyIncomplete // the connection ended before Content-Length bytes
	}
	return errBodyRead
}

// copyBody copies src to dst and reports read and write errors separately.
func copyBody(dst io.Writer, src io.Reader) (n int64, rerr, werr error) {
	buf := make([]byte, 32<<10)
	for {
		nr, err := src.Read(buf)
		if nr > 0 {
			nw, err := dst.Write(buf[:nr])
			n += int64(nw)
			if err == nil && nw != nr {
				err = io.ErrShortWrite
			}
			if err != nil {
				return n, nil, err
			}
		}
		if errors.Is(err, io.EOF) {
			return n, nil, nil
		}
		if err != nil {
			return n, err, nil
		}
	}
}

// uploadBatchRe bounds a client batch label (migration 0024).
var uploadBatchRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// uploadBatchParam reads the optional ?batch= label (S7a upload receipts).
func uploadBatchParam(q map[string][]string) (string, *apiError) {
	vs, ok := q["batch"]
	if !ok {
		return "", nil
	}
	if !uploadBatchRe.MatchString(vs[0]) {
		return "", badRequest("invalid_parameter", "batch must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
	}
	return vs[0], nil
}
