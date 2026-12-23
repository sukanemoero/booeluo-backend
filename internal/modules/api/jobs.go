package api

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// idempotencyKeyRe: 1..128 printable ASCII characters without spaces (the
// job request identity rule).
var idempotencyKeyRe = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)

// idempotencyKey returns the single, valid Idempotency-Key header.
func idempotencyKey(r *http.Request) (string, *apiError) {
	key := r.Header.Get("Idempotency-Key")
	if len(r.Header.Values("Idempotency-Key")) != 1 || key == "" {
		return "", badRequest("idempotency_key_required", "exactly one Idempotency-Key header is required")
	}
	if !idempotencyKeyRe.MatchString(key) {
		return "", badRequest("invalid_idempotency_key", "Idempotency-Key must be 1..128 printable ASCII characters without spaces")
	}
	return key, nil
}

// jobPath returns the canonical location of a job.
func jobPath(id string) string { return "/v1/jobs/" + id }

// jobID validates and normalizes the {id} path value. A malformed ID is
// reported as not found, like an unknown or invisible job.
func jobID(r *http.Request) (string, bool) {
	id := strings.ToLower(r.PathValue("id"))
	return id, uuidRe.MatchString(id)
}

// --- representations -----------------------------------------------------

type assetRef struct {
	ID       string `json:"id"`
	Revision int    `json:"revision"`
}

type jobLinks struct {
	Self   string `json:"self"`
	Events string `json:"events"`
}

// jobSummary is the job representation of listings and mutations.
type jobSummary struct {
	WritebackOptOut   bool     `json:"writeback_opt_out"`
	WritebackReason   string   `json:"writeback_reason"`
	ID                string   `json:"id"`
	State             string   `json:"state"`
	PlanVersion       string   `json:"plan_version"`
	Asset             assetRef `json:"asset"`
	TraceID           string   `json:"trace_id"`
	RetryCount        int      `json:"retry_count"`
	LastEventSeq      int64    `json:"last_event_seq"`
	CreatedAt         string   `json:"created_at"`
	UpdatedAt         string   `json:"updated_at"`
	CancelRequestedAt *string  `json:"cancel_requested_at"`
	FinishedAt        *string  `json:"finished_at"`
	Links             jobLinks `json:"links"`
}

func summarize(j jobs.Job) jobSummary {
	return jobSummary{
		ID: j.ID, State: string(j.State), PlanVersion: j.PlanVersion, WritebackOptOut: j.WritebackOptOut, WritebackReason: j.WritebackReason,
		Asset: assetRef{ID: j.AssetID, Revision: j.AssetRevision}, TraceID: j.TraceID, RetryCount: j.RetryCount,
		LastEventSeq: j.LastEventSeq, CreatedAt: timestamp(j.CreatedAt), UpdatedAt: timestamp(j.UpdatedAt),
		CancelRequestedAt: optTimestamp(j.CancelRequestedAt), FinishedAt: optTimestamp(j.FinishedAt),
		Links: jobLinks{Self: jobPath(j.ID), Events: jobPath(j.ID) + "/events"},
	}
}

type stepError struct {
	Category string `json:"category"`
	Code     string `json:"code"`
	// Class is the typed failure class (runtime S2), when recorded.
	Class string `json:"class,omitempty"`
	// Message uses the same public-message filter as the failure history.
	Message        string `json:"message,omitempty"`
	RetryScheduled bool   `json:"retry_scheduled"`
}

type stepView struct {
	Name        string     `json:"name"`
	State       string     `json:"state"`
	DependsOn   []string   `json:"depends_on"`
	ProfileID   *string    `json:"profile_id"`
	Attempt     int        `json:"attempt"`
	MaxAttempts int        `json:"max_attempts"`
	CreatedAt   string     `json:"created_at"`
	UpdatedAt   string     `json:"updated_at"`
	StartedAt   *string    `json:"started_at"`
	FinishedAt  *string    `json:"finished_at"`
	DueAt       *string    `json:"due_at"`
	Error       *stepError `json:"error"`

	Execution *executionView `json:"execution,omitempty"`

	// Runtime S2 fields (runtime_views.go).
	stepRuntimeView
}

type embeddingView struct {
	Step      string `json:"step"`
	ID        string `json:"id"`
	ProfileID string `json:"profile_id"`
	Dimension int    `json:"dimension"`
	CreatedAt string `json:"created_at"`
	// ProducedByThisJob is false when the effective result for the same
	// asset revision and profile was committed by an earlier job and
	// reused.
	ProducedByThisJob bool `json:"produced_by_this_job"`
}

type resultView struct {
	// Available is true when every step that produces a result succeeded
	// and its effective result is stored. A job without result-producing
	// steps (plans p1-storage-v1, p1-storage-v2, p1-metadata-refresh-v1:
	// they store the input or read source metadata, they produce no
	// embedding) is never available; its outcome is the storage and
	// metadata objects.
	Available  bool            `json:"available"`
	Embeddings []embeddingView `json:"embeddings"`
}

type jobSnapshot struct {
	jobSummary
	Steps  []stepView `json:"steps"`
	Result resultView `json:"result"`
	// Storage is present only for a job whose asset revision has a
	// permanent storage record, or whose plan stores its input.
	Storage *storageView `json:"storage,omitempty"`
	// Metadata is present only for a job whose plan acquires source
	// metadata, or a storage job whose revision has metadata.
	Metadata *metadataView `json:"metadata,omitempty"`
	// Runtime S2 fields (runtime_views.go).
	jobRuntimeView
	// Dimensions reports acceptance, security, ingestion, attributes and
	// AI separately (upload plans; S2 security-image).
	Dimensions *dimensionsView `json:"dimensions,omitempty"`
}

func viewStep(st jobs.Step) stepView {
	v := stepView{
		Name: st.Name, State: string(st.State), DependsOn: append([]string{}, st.DependsOn...),
		Attempt: st.Attempt, MaxAttempts: st.MaxAttempts,
		CreatedAt: timestamp(st.CreatedAt), UpdatedAt: timestamp(st.UpdatedAt),
		StartedAt: optTimestamp(st.StartedAt), FinishedAt: optTimestamp(st.FinishedAt),
	}
	if st.ProfileID != "" {
		pid := st.ProfileID
		v.ProfileID = &pid
	}
	if st.State == jobs.StateRetryWait {
		v.DueAt = optTimestamp(st.DueAt)
	}
	// Codes are the stable contract; never expose an unfiltered message.
	if st.ErrorCode != "" {
		v.Error = &stepError{Category: string(st.ErrorCategory), Code: st.ErrorCode, Class: string(st.FailureClass),
			Message: jobs.SafeMessage(st.ErrorMessage), RetryScheduled: st.State == jobs.StateRetryWait}
	}
	v.stepRuntimeView = runtimeStep(st)
	return v
}

// --- POST /v1/jobs --------------------------------------------------------

// createJobRequest names a registered asset: either asset_id with
// asset_revision (a fixture asset, or a staged upload of the caller; admins
// may name any staged upload), or a fixture's source_key (its registered
// storage reference, resolved to the current revision).
type createJobRequest struct {
	AssetID       *string `json:"asset_id"`
	AssetRevision *int    `json:"asset_revision"`
	SourceKey     *string `json:"source_key"`
}

const maxRevision = 1<<31 - 1

func (s *Server) createJob(w http.ResponseWriter, r *http.Request, p *principal) {
	key, e := idempotencyKey(r)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	var req createJobRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	byID := req.AssetID != nil || req.AssetRevision != nil
	if byID == (req.SourceKey != nil) {
		s.writeError(w, r, badRequest("invalid_asset_reference", "give either asset_id with asset_revision, or source_key"))
		return
	}

	var assetID string
	var revision int
	if byID {
		if req.AssetID == nil || req.AssetRevision == nil {
			s.writeError(w, r, badRequest("invalid_asset_reference", "asset_id and asset_revision must be given together"))
			return
		}
		assetID = strings.ToLower(*req.AssetID)
		if !uuidRe.MatchString(assetID) {
			s.writeError(w, r, badRequest("invalid_asset_reference", "asset_id must be a UUID"))
			return
		}
		revision = *req.AssetRevision
		if revision < 1 || revision > maxRevision {
			s.writeError(w, r, badRequest("invalid_asset_reference", "asset_revision must be a positive 32-bit integer"))
			return
		}
	} else if jobs.ValidateStorageRef(*req.SourceKey) != nil {
		s.writeError(w, r, badRequest("invalid_asset_reference", "source_key must be a clean relative fixture reference"))
		return
	}

	// Idempotency first: an existing job under this principal, endpoint
	// and key decides the outcome before the asset is resolved again, so
	// a replay still returns the job after the fixture got a new revision
	// or was deactivated, and a different request is always 409.
	existing, err := s.st.Jobs.FindByKey(r.Context(), p.name, ScopeCreateJob, key)
	switch {
	case err == nil:
		same, err := s.sameRequest(r, existing, req, assetID, revision)
		if err != nil {
			s.storeError(w, r, "compare request", err)
			return
		}
		if !same {
			s.conflict(w, r)
			return
		}
		s.replay(w, r, existing)
		return
	case !errors.Is(err, jobs.ErrNotFound):
		s.storeError(w, r, "find job by key", err)
		return
	}

	if !byID {
		a, err := s.st.Assets.GetBySourceKey(r.Context(), jobs.SourceFixture, *req.SourceKey)
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, newError(http.StatusUnprocessableEntity, "asset_not_found", "no fixture asset is registered under this source_key"))
			return
		}
		if err != nil {
			s.storeError(w, r, "get asset", err)
			return
		}
		assetID, revision = a.ID, a.Revision
	}

	traceID := requestID(r.Context())
	nj, err := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: p.name, Scope: ScopeCreateJob,
		IdempotencyKey: key, AssetID: assetID, AssetRevision: revision, TraceID: traceID})
	if err != nil {
		s.writeError(w, r, errInvalidArgument)
		return
	}
	// A staged upload is bound only by its uploader or an admin; another
	// principal's upload is reported like an unknown asset.
	nj.AnyStagedOwner = p.admin
	// Create returns only after the job, its steps and the job.accepted
	// event are committed (or the existing job for a replay).
	job, created, err := s.st.Jobs.Create(r.Context(), nj)
	switch {
	case errors.Is(err, jobs.ErrPlanSourceMismatch):
		// POST /v1/jobs creates p0-embedding-v1 jobs only; an input
		// uploaded for permanent storage belongs to its storage job.
		s.writeError(w, r, errPlanSourceMismatch)
		return
	case errors.Is(err, jobs.ErrConflict):
		// A concurrent request with the same key and different content
		// committed first.
		s.conflict(w, r)
		return
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "asset_not_found", "the asset revision is not registered"))
		return
	case errors.Is(err, jobs.ErrInputInvalidated):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "asset_inactive", "the asset revision is no longer active"))
		return
	case err != nil:
		s.storeError(w, r, "create job", err)
		return
	}
	if !created {
		// A concurrent request with the same key and content committed
		// first.
		s.replay(w, r, job)
		return
	}
	w.Header().Set("Location", jobPath(job.ID))
	s.metrics.jobsAccepted.Add(1)
	s.log.Info("job accepted", "request_id", traceID, "job_id", job.ID, "trace_id", job.TraceID, "principal", p.name)
	s.writeJSON(w, r, http.StatusAccepted, summarize(job))
}

var errPlanSourceMismatch = newError(http.StatusUnprocessableEntity, "plan_source_mismatch",
	"POST /v1/jobs creates "+jobs.P0PlanVersion+" jobs, which accept only fixture and staged_mock inputs; "+
		"a staged_upload input is stored by the job created with its upload (POST /v1/uploads?plan="+jobs.P1StoragePlanVersion+")")

func (s *Server) conflict(w http.ResponseWriter, r *http.Request) {
	s.metrics.idempotencyConflicts.Add(1)
	s.writeError(w, r, newError(http.StatusConflict, "idempotency_conflict",
		"this Idempotency-Key was already used for a different request"))
}

func (s *Server) replay(w http.ResponseWriter, r *http.Request, job jobs.Job) {
	s.metrics.jobsReplayed.Add(1)
	w.Header().Set("Location", jobPath(job.ID))
	w.Header().Set("Idempotent-Replayed", "true")
	s.writeJSON(w, r, http.StatusOK, summarize(job))
}

// sameRequest reports whether a request repeats the one that created job.
// The request identity is the resolved asset revision plus the plan and
// its profile bindings (the stored request hash):
//   - asset_id + asset_revision: the hash of the named revision must equal
//     the stored hash.
//   - source_key: the key must still name the job's asset (assets are
//     never re-keyed), and the stored hash must equal the hash of the job's
//     bound revision under the current plan. The revision the key resolved
//     to at creation is the job's bound revision, so a fixture that got a
//     new revision or was deactivated since still replays.
func (s *Server) sameRequest(r *http.Request, job jobs.Job, req createJobRequest, assetID string, revision int) (bool, error) {
	if req.SourceKey != nil {
		a, err := s.st.Assets.GetBySourceKey(r.Context(), jobs.SourceFixture, *req.SourceKey)
		if errors.Is(err, jobs.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if a.ID != job.AssetID {
			return false, nil
		}
		assetID, revision = job.AssetID, job.AssetRevision
	}
	h, err := jobRequestHash(job, assetID, revision)
	if err != nil {
		return false, nil
	}
	return h == job.RequestHash, nil
}

// jobRequestHash is the idempotency hash of job for an asset revision
// under the job's own bound plan: its persisted plan document with the
// profile bindings it was accepted with (jobs.BoundPlan). A replay is
// compared with the plan the job was accepted under, never with whatever
// plan or profile configuration is current. An unknown plan version
// yields an error, which the caller treats as a different request.
func jobRequestHash(job jobs.Job, assetID string, revision int) ([32]byte, error) {
	plan, err := jobs.BoundPlan(job)
	if err != nil {
		return [32]byte{}, err
	}
	return planRequestHash(plan, assetID, revision)
}

// requestHash is the idempotency hash of an asset revision under the plan
// of the given version with the default profile bindings.
func requestHash(planVersion, assetID string, revision int) ([32]byte, error) {
	plan, err := jobs.PlanByVersion(planVersion)
	if err != nil {
		return [32]byte{}, err
	}
	return planRequestHash(plan, assetID, revision)
}

func planRequestHash(plan jobs.Plan, assetID string, revision int) ([32]byte, error) {
	return jobs.JobRequest{AssetID: assetID, AssetRevision: revision, PlanVersion: plan.Version,
		ProfileBindings: jobs.ProfileBindings(plan.Steps)}.Hash()
}

// --- GET /v1/jobs/{id} ----------------------------------------------------

// visibleJob loads a job the principal may see; anything else is 404.
func (s *Server) visibleJob(w http.ResponseWriter, r *http.Request, p *principal) (jobs.Job, bool) {
	id, ok := jobID(r)
	if !ok {
		s.writeError(w, r, errJobNotFound)
		return jobs.Job{}, false
	}
	j, err := s.st.Jobs.Get(r.Context(), id)
	if errors.Is(err, jobs.ErrNotFound) || err == nil && !p.canSee(j.Principal) {
		s.writeError(w, r, errJobNotFound)
		return jobs.Job{}, false
	}
	if err != nil {
		s.storeError(w, r, "get job", err)
		return jobs.Job{}, false
	}
	return j, true
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request, p *principal) {
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	steps, err := s.st.Jobs.Steps(r.Context(), j.ID)
	if err != nil {
		s.storeError(w, r, "get steps", err)
		return
	}
	snap := jobSnapshot{jobSummary: summarize(j), Steps: make([]stepView, len(steps)),
		Result: resultView{Embeddings: []embeddingView{}}}
	producing, stored := 0, 0
	for i, st := range steps {
		snap.Steps[i] = viewStep(st)
		if st.ProfileID == "" {
			continue
		}
		producing++
		if st.State != jobs.StateSucceeded {
			continue
		}
		e, err := s.st.Results.EffectiveEmbedding(r.Context(), j.AssetID, j.AssetRevision, st.ProfileID)
		if errors.Is(err, jobs.ErrNotFound) {
			continue
		}
		if err != nil {
			s.storeError(w, r, "get result", err)
			return
		}
		stored++
		snap.Result.Embeddings = append(snap.Result.Embeddings, embeddingView{Step: st.Name, ID: e.ID,
			ProfileID: e.ProfileID, Dimension: e.Dimension, CreatedAt: timestamp(e.CreatedAt), ProducedByThisJob: e.JobID == j.ID})
	}
	snap.Result.Available = producing > 0 && stored == producing
	if err := s.runtimeSnapshot(r.Context(), &snap, j, steps); err != nil {
		s.storeError(w, r, "get branches", err)
		return
	}
	var stRec *storage.Record
	if snap.Storage, stRec, err = s.jobStorage(r.Context(), j, p); err != nil {
		s.storeError(w, r, "get storage", err)
		return
	}
	if snap.Metadata, err = s.jobMetadata(r.Context(), j, p, stRec); err != nil {
		s.storeError(w, r, "get metadata", err)
		return
	}
	if snap.Dimensions, err = s.jobDimensions(r.Context(), j, steps, stRec); err != nil {
		s.storeError(w, r, "get security", err)
		return
	}
	if snap.Dimensions!=nil && stRec!=nil && stRec.Provenance==storage.ProvenanceDuplicate && !p.admin && !stRec.ExactReused{
		// The shared upstream's duplicate status is not an owner-visible oracle.
		v:="stored";snap.Dimensions.Ingestion=&v
	}
	s.executionSnapshot(r.Context(), &snap, j, steps)
	s.writeJSON(w, r, http.StatusOK, snap)
}

// --- GET /v1/jobs ---------------------------------------------------------

type jobList struct {
	Items []jobSummary `json:"items"`
	// NextCursor continues the listing; null when the page was not full.
	// A full last page yields a cursor whose next page is empty.
	NextCursor *string `json:"next_cursor"`
}

const cursorVersion = "v1"

func encodeCursor(c jobs.JobCursor) string {
	raw := cursorVersion + "|" + c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(s string) (*jobs.JobCursor, bool) {
	if len(s) > 256 {
		return nil, false
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, false
	}
	parts := strings.Split(string(b), "|")
	if len(parts) != 3 || parts[0] != cursorVersion || !uuidRe.MatchString(parts[2]) {
		return nil, false
	}
	t, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		return nil, false
	}
	return &jobs.JobCursor{CreatedAt: t, ID: parts[2]}, true
}

// parseQuery strictly parses the query string: a malformed one (bad
// escape, semicolon separator) is rejected instead of silently dropping
// parameters as URL.Query does.
func parseQuery(r *http.Request) (url.Values, *apiError) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, badRequest("invalid_query", "the query string is malformed")
	}
	return q, nil
}

// onlyParams rejects unknown or repeated query parameters.
func onlyParams(q url.Values, allowed ...string) *apiError {
	for k, v := range q {
		ok := false
		for _, a := range allowed {
			ok = ok || k == a
		}
		if !ok {
			return badRequest("unknown_parameter", "unknown query parameter")
		}
		if len(v) != 1 {
			return badRequest("invalid_parameter", "query parameters must not repeat")
		}
	}
	return nil
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request, p *principal) {
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "limit", "cursor", "state", "asset_id", "revision")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	lq := jobs.JobListQuery{Limit: s.opts.DefaultPageSize}
	if !p.admin {
		lq.Principal = p.name
	}
	if v := q.Get("limit"); v != "" || q.Has("limit") {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > s.opts.MaxPageSize {
			s.writeError(w, r, badRequest("invalid_parameter", "limit must be an integer between 1 and "+strconv.Itoa(s.opts.MaxPageSize)))
			return
		}
		lq.Limit = n
	}
	if q.Has("asset_id") {
		lq.AssetID = strings.ToLower(q.Get("asset_id"))
		if !uuidRe.MatchString(lq.AssetID) {
			s.writeError(w, r, badRequest("invalid_parameter", "asset_id must be a UUID"))
			return
		}
	}
	if q.Has("revision") {
		n, err := strconv.Atoi(q.Get("revision"))
		if err != nil || n < 1 || n > maxRevision || lq.AssetID == "" {
			s.writeError(w, r, badRequest("invalid_parameter", "revision requires asset_id and a positive 32-bit integer"))
			return
		}
		lq.Revision = n
	}
	if q.Has("state") {
		st := jobs.State(q.Get("state"))
		if !st.Valid() {
			s.writeError(w, r, badRequest("invalid_parameter", "state must be a known job state"))
			return
		}
		lq.State = st
	}
	if q.Has("cursor") {
		c, ok := decodeCursor(q.Get("cursor"))
		if !ok {
			s.writeError(w, r, badRequest("invalid_cursor", "cursor is malformed"))
			return
		}
		lq.After = c
	}
	page, err := s.st.Jobs.List(r.Context(), lq)
	if err != nil {
		s.storeError(w, r, "list jobs", err)
		return
	}
	out := jobList{Items: make([]jobSummary, 0, len(page))}
	for _, j := range page {
		out.Items = append(out.Items, summarize(j))
	}
	if len(page) == lq.Limit && len(page) > 0 {
		last := page[len(page)-1]
		c := encodeCursor(jobs.JobCursor{CreatedAt: last.CreatedAt, ID: last.ID})
		out.NextCursor = &c
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// --- POST /v1/jobs/{id}/retry, /cancel ------------------------------------

func (s *Server) retryJob(w http.ResponseWriter, r *http.Request, p *principal) {
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	job, err := s.st.Jobs.Retry(r.Context(), j.ID)
	switch {
	case errors.Is(err, jobs.ErrContentRatingRefreshBusy):
		s.writeError(w, r, errAnalysisInProgress)
	case errors.Is(err, storage.ErrReconcileRequired):
		// An uncertain or unresolved upload may already have created a
		// post: a plain retry is refused; an admin reconciles instead.
		s.writeError(w, r, errReconcileRequired)
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errJobNotFound)
	case errors.Is(err, jobs.ErrCanceled):
		s.writeError(w, r, newError(http.StatusConflict, "job_canceled", "cancellation of this job was requested; it cannot be retried"))
	case errors.Is(err, jobs.ErrInvalidTransition):
		s.writeError(w, r, newError(http.StatusConflict, "job_not_retryable",
			"only a failed job with retryable steps and remaining retry budget can be retried"))
	case errors.Is(err, jobs.ErrInputInvalidated):
		s.writeError(w, r, newError(http.StatusUnprocessableEntity, "input_invalidated",
			"the job's bound asset revision is no longer active; submit a new job"))
	case err != nil:
		s.storeError(w, r, "retry job", err)
	default:
		s.log.Info("job retried", "request_id", requestID(r.Context()), "job_id", job.ID, "principal", p.name, "retry_count", job.RetryCount)
		s.writeJSON(w, r, http.StatusAccepted, summarize(job))
	}
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request, p *principal) {
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	job, err := s.st.Jobs.RequestCancel(r.Context(), j.ID)
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		s.writeError(w, r, errJobNotFound)
	case err != nil:
		s.storeError(w, r, "cancel job", err)
	case job.CancelRequestedAt == nil:
		// Every step was already terminal: nothing was canceled.
		s.writeError(w, r, newError(http.StatusConflict, "job_finished", "the job already finished; nothing to cancel"))
	default:
		// Accepted: pending/queued steps are canceled now, running steps
		// are cancel_requested until their attempt stops. Idempotent.
		s.log.Info("job cancel requested", "request_id", requestID(r.Context()), "job_id", job.ID, "principal", p.name)
		s.writeJSON(w, r, http.StatusAccepted, summarize(job))
	}
}
