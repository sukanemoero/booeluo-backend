package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/events"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Runtime S2 additions to the job view and two routes:
//
//   - every step shows its identity in the plan (optional, optional
//     dependencies, fan-in, fan-out child key), dispatch/attempt counters,
//     the typed failure class and, while it cannot run, a blocked reason;
//   - the job shows partial results (missing evidence of optional steps),
//     completed/known step counts with whether expansion is final (never a
//     fake percentage), and its fan-out manifests;
//   - GET /v1/jobs/{id}/failures: the safe failure history per attempt;
//   - GET /v1/streams/{stream}/events: SSE over a non-job event stream
//     (stream_events) with cursor resume and retention reset.

// BranchReader reads fan-out manifests (postgres.JobStore.Branches).
// Optional on Stores.Jobs: without it, manifests are not shown.
type BranchReader interface {
	Branches(ctx context.Context, jobID string) (map[string]jobs.BranchState, error)
}

// FailureReader reads the safe failure history (postgres.JobStore.Failures).
// Optional on Stores.Jobs: without it the failures route answers 404.
type FailureReader interface {
	Failures(ctx context.Context, jobID, stepID string, after int64, limit int) ([]jobs.StepFailure, error)
}

type blockedView struct {
	// Reason: waiting_for_dependency, waiting_for_optional_dependency,
	// waiting_for_manifest, waiting_for_children, ready_to_queue,
	// retry_scheduled, waiting_for_provider_capacity, waiting_for_worker,
	// cancel_requested.
	Reason string   `json:"reason"`
	Steps  []string `json:"steps,omitempty"`
	Since  *string  `json:"since,omitempty"`
}

type stepRuntimeView struct {
	ID                 string       `json:"id"`
	Optional           bool         `json:"optional"`
	OptionalDependsOn  []string     `json:"optional_depends_on"`
	FanInOf            *string      `json:"fan_in_of"`
	ParentStepID       *string      `json:"parent_step_id"`
	BranchKey          *string      `json:"branch_key"`
	DispatchGeneration int64        `json:"dispatch_generation"`
	RedispatchCount    int          `json:"redispatch_count"`
	CapacityDeferrals  int          `json:"capacity_deferrals"`
	RetryBudgetUsed    int          `json:"retry_budget_used"`
	Blocked            *blockedView `json:"blocked"`
}

type progressView struct {
	// Completed and Known count terminal steps and every step known so
	// far (children included); Known grows when a fan-out expands, so
	// there is deliberately no percentage.
	Completed int `json:"completed"`
	Known     int `json:"known"`
	// ExpansionFinal is true once every fan-out step of the plan is
	// terminal (no more children can appear).
	ExpansionFinal bool `json:"expansion_final"`

	StateCounts   map[string]int `json:"state_counts"`
	ActiveStepIDs []string       `json:"active_step_ids"`
}

type branchView struct {
	StepID           string `json:"step_id"`
	Step             string `json:"step"`
	Outcome          string `json:"outcome"`
	ChildCount       int    `json:"child_count"`
	ChildrenOptional bool   `json:"children_optional"`
}

type jobRuntimeView struct {
	// Partial is true for a job whose optional steps ended without
	// success; MissingEvidence names them.
	Partial         bool          `json:"partial"`
	MissingEvidence []string      `json:"missing_evidence"`
	Progress        progressView  `json:"progress"`
	Branches        []branchView  `json:"branches"`
	Failures        *failuresLink `json:"failures,omitempty"`

	Outcome           string `json:"outcome"`
	DiagnosticsStatus string `json:"diagnostics_status"`
}

type failuresLink struct {
	Href string `json:"href"`
}

func runtimeStep(st jobs.Step) stepRuntimeView {
	return stepRuntimeView{ID: st.ID, Optional: st.Optional, OptionalDependsOn: append([]string{}, st.OptionalDependsOn...),
		FanInOf: optString(st.FanInOf), ParentStepID: optString(st.ParentStepID), BranchKey: optString(st.BranchKey),
		DispatchGeneration: st.DispatchGeneration, RedispatchCount: st.RedispatchCount,
		CapacityDeferrals: st.CapacityDeferrals, RetryBudgetUsed: st.RetryUsed()}
}

// blockedReason explains why a non-terminal step does not run (nil for a
// running or terminal step).
func blockedReason(st jobs.Step, steps []jobs.Step, branches map[string]jobs.BranchState) *blockedView {
	switch st.State {
	case jobs.StateRetryWait:
		if st.CapacityAccount != "" {
			return &blockedView{Reason: "waiting_for_provider_capacity", Since: optTimestamp(st.CapacityWaitSince)}
		}
		return &blockedView{Reason: "retry_scheduled"}
	case jobs.StateQueued:
		return &blockedView{Reason: "waiting_for_worker"}
	case jobs.StateCancelRequested:
		return &blockedView{Reason: "cancel_requested"}
	case jobs.StatePending:
	default:
		return nil
	}
	static := map[string]jobs.Step{}
	for _, x := range steps {
		if !x.IsChild() {
			static[x.Name] = x
		}
	}
	var waiting []string
	for _, d := range st.DependsOn {
		if static[d].State != jobs.StateSucceeded {
			waiting = append(waiting, d)
		}
	}
	if len(waiting) > 0 {
		return &blockedView{Reason: "waiting_for_dependency", Steps: waiting}
	}
	for _, d := range st.OptionalDependsOn {
		if x, ok := static[d]; ok && !x.State.Terminal() {
			waiting = append(waiting, d)
		}
	}
	if len(waiting) > 0 {
		return &blockedView{Reason: "waiting_for_optional_dependency", Steps: waiting}
	}
	if st.FanInOf != "" {
		p := static[st.FanInOf]
		if p.State == jobs.StateSucceeded {
			b, ok := branches[p.ID]
			if !ok {
				return &blockedView{Reason: "waiting_for_manifest", Steps: []string{p.Name}}
			}
			n := 0
			for _, c := range steps {
				if c.ParentStepID == p.ID && !c.State.Terminal() {
					n++
				}
			}
			if n > 0 || b.ChildCount != countChildren(steps, p.ID) {
				return &blockedView{Reason: "waiting_for_children", Steps: []string{p.Name}}
			}
		}
	}
	return &blockedView{Reason: "ready_to_queue"}
}

func countChildren(steps []jobs.Step, parentID string) int {
	n := 0
	for _, c := range steps {
		if c.ParentStepID == parentID {
			n++
		}
	}
	return n
}

// runtimeSnapshot fills the runtime fields of a job snapshot.
func (s *Server) runtimeSnapshot(ctx context.Context, snap *jobSnapshot, j jobs.Job, steps []jobs.Step) error {
	var branches map[string]jobs.BranchState
	if br, ok := s.st.Jobs.(BranchReader); ok {
		var err error
		if branches, err = br.Branches(ctx, j.ID); err != nil {
			return err
		}
	}
	v := jobRuntimeView{MissingEvidence: jobs.MissingEvidence(steps), Branches: []branchView{}}
	if v.MissingEvidence == nil {
		v.MissingEvidence = []string{}
	}
	v.Partial = len(v.MissingEvidence) > 0
	v.Progress.Known = len(steps)
	v.Outcome = processingOutcome(j, v.Partial)
	v.Progress.StateCounts = map[string]int{}
	v.Progress.ActiveStepIDs = []string{}
	for _, state := range jobs.States {
		v.Progress.StateCounts[string(state)] = 0
	}
	fanOuts := map[string]bool{}
	if p, err := jobs.ParseDocument(j.Plan); err == nil {
		for _, st := range p.Steps {
			if st.FanOut != nil {
				fanOuts[st.Name] = true
			}
		}
	}
	v.Progress.ExpansionFinal = true
	for i, st := range steps {
		v.Progress.StateCounts[string(st.State)]++
		if st.State.Leased() {
			v.Progress.ActiveStepIDs = append(v.Progress.ActiveStepIDs, st.ID)
		}
		if st.State.Terminal() {
			v.Progress.Completed++
		}
		if !st.IsChild() && fanOuts[st.Name] && !st.State.Terminal() {
			v.Progress.ExpansionFinal = false
		}
		snap.Steps[i].Blocked = blockedReason(st, steps, branches)
		if b, ok := branches[st.ID]; ok {
			v.Branches = append(v.Branches, branchView{StepID: st.ID, Step: st.Name, Outcome: string(b.Outcome),
				ChildCount: b.ChildCount, ChildrenOptional: b.ChildrenOptional})
		}
	}
	if _, ok := s.st.Jobs.(FailureReader); ok {
		v.Failures = &failuresLink{Href: jobPath(j.ID) + "/failures"}
	}
	snap.jobRuntimeView = v
	return nil
}

// --- GET /v1/jobs/{id}/failures --------------------------------------------

type failureView struct {
	ID          int64   `json:"id"`
	StepID      string  `json:"step_id"`
	Code        string  `json:"code"`
	Class       string  `json:"class"`
	Category    string  `json:"category"`
	Source      string  `json:"source"`
	Retryable   bool    `json:"retryable"`
	Attempt     int     `json:"attempt"`
	RequestRef  *string `json:"request_ref"`
	OccurredAt  string  `json:"occurred_at"`
	NextAction  string  `json:"next_action"`
	NextRetryAt *string `json:"next_retry_at"`
	TraceID     string  `json:"trace_id"`
	Message     string  `json:"message"`
}

type failureList struct {
	Items     []failureView `json:"items"`
	NextAfter *int64        `json:"next_after"`
}

var uuidLike = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

const maxFailureLimit = 200

func (s *Server) jobFailures(w http.ResponseWriter, r *http.Request, p *principal) {
	fr, ok := s.st.Jobs.(FailureReader)
	if !ok {
		s.writeError(w, r, errRouteNotFound)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "step_id", "after", "limit")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	stepID := q.Get("step_id")
	if stepID != "" && !uuidLike.MatchString(stepID) {
		s.writeError(w, r, badRequest("invalid_step_id", "step_id must be a lowercase UUID"))
		return
	}
	var after int64
	if q.Has("after") {
		n, ok := parseSeq(q.Get("after"))
		if !ok {
			s.writeError(w, r, badRequest("invalid_cursor", "after must be a non-negative integer"))
			return
		}
		after = n
	}
	limit := 50
	if q.Has("limit") {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > maxFailureLimit {
			s.writeError(w, r, badRequest("invalid_limit", fmt.Sprintf("limit must be 1..%d", maxFailureLimit)))
			return
		}
		limit = n
	}
	j, ok := s.visibleJob(w, r, p)
	if !ok {
		return
	}
	fs, err := fr.Failures(r.Context(), j.ID, stepID, after, limit+1)
	if err != nil {
		s.storeError(w, r, "list failures", err)
		return
	}
	out := failureList{Items: []failureView{}}
	if len(fs) > limit {
		fs = fs[:limit]
		n := fs[len(fs)-1].ID
		out.NextAfter = &n
	}
	for _, f := range fs {
		out.Items = append(out.Items, failureView{ID: f.ID, StepID: f.StepID, Code: f.Code, Class: string(f.Class),
			Category: string(f.Class.Category()), Source: f.Source, Retryable: f.Retryable, Attempt: f.Attempt,
			RequestRef: optString(f.RequestRef), OccurredAt: timestamp(f.OccurredAt), NextAction: string(f.NextAction),
			NextRetryAt: optTimestamp(f.NextRetryAt), TraceID: j.TraceID, Message: jobs.SafeMessage(f.Message)})
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// --- GET /v1/streams/{stream}/events ---------------------------------------

type streamEventData struct {
	Stream      string          `json:"stream"`
	Seq         int64           `json:"seq"`
	Type        string          `json:"type"`
	SubjectKind string          `json:"subject_kind"`
	SubjectID   string          `json:"subject_id,omitempty"`
	JobID       string          `json:"job_id,omitempty"`
	CreatedAt   string          `json:"created_at"`
	Data        json.RawMessage `json:"data"`
}

type streamResetData struct {
	Reason       string `json:"reason"`
	LatestSeq    int64  `json:"latest_seq"`
	RetainedFrom int64  `json:"retained_from"`
	ResumeFrom   int64  `json:"resume_from"`
}

var streamNameRe = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,62}$`)

// streamEvents streams a non-job event stream (admin): committed
// stream_events replayed from PostgreSQL after the cursor (Last-Event-ID
// or ?after=), followed by bounded polling. Reset events (invalid_cursor,
// cursor_ahead, events_expired) carry the cursor to continue from; after
// events_expired the client must resync its state from the authoritative
// read APIs (retention removed what it missed). The stream ends after the
// maximum SSE duration (the client reconnects with Last-Event-ID).
func (s *Server) streamEvents(w http.ResponseWriter, r *http.Request, p *principal) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.writeError(w, r, errMethodNotAllowed)
		return
	}
	name := r.PathValue("stream")
	if s.st.Streams == nil || !streamNameRe.MatchString(name) {
		s.writeError(w, r, errRouteNotFound)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "after")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	var cursor int64
	reset := ""
	if vals := r.Header.Values("Last-Event-ID"); len(vals) > 0 {
		n, ok := parseSeq(vals[0])
		if len(vals) != 1 || !ok {
			reset = resetInvalidCursor
		} else {
			cursor = n
		}
	} else if q.Has("after") {
		n, ok := parseSeq(q.Get("after"))
		if !ok {
			s.writeError(w, r, badRequest("invalid_cursor", "after must be a non-negative integer event sequence"))
			return
		}
		cursor = n
	}
	if s.streamsCtx.Err() != nil {
		s.writeError(w, r, errShuttingDown)
		return
	}
	lctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	page, err := s.st.Streams.ListAfter(lctx, name, cursor, 1)
	cancel()
	if errors.Is(err, jobs.ErrNotFound) {
		s.writeError(w, r, errRouteNotFound)
		return
	}
	if err != nil {
		s.storeError(w, r, "read stream", err)
		return
	}
	if !s.acquireStream() {
		s.metrics.sseRejected.Add(1)
		s.writeError(w, r, errTooManyStreams)
		return
	}
	defer s.releaseStream()
	st := &stream{s: s, w: w, rc: http.NewResponseController(w), r: r, cursor: cursor, lastWrite: s.opts.Now(), p: p}
	_ = st.rc.SetReadDeadline(time.Time{})
	_ = st.rc.SetWriteDeadline(time.Time{})
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if err := st.write(fmt.Sprintf("retry: %d\n\n", sseRetryMillis)); err != nil {
		return
	}
	ss := &streamFollower{stream: st, name: name, page: page}
	if err := ss.run(reset); err != nil && !errors.Is(err, errStreamDone) {
		s.log.Debug("stream ended", "request_id", requestID(r.Context()), "stream", name, "reason", err)
	}
}

type streamFollower struct {
	*stream
	name string
	page events.Page
}

func (f *streamFollower) reset(reason string, resumeFrom int64) error {
	f.s.metrics.sseResets.Add(1)
	f.cursor = resumeFrom
	return f.frame(resumeFrom, "reset", streamResetData{Reason: reason, LatestSeq: f.page.LatestSeq,
		RetainedFrom: f.page.RetainedFrom, ResumeFrom: resumeFrom})
}

func (f *streamFollower) run(reset string) error {
	opts := f.s.opts.SSE
	start := f.s.opts.Now()
	if reset != "" {
		if err := f.reset(reset, 0); err != nil {
			return err
		}
	}
	ticker := f.s.opts.NewTicker(opts.PollInterval)
	defer ticker.Stop()
	for {
		if err := f.poll(); err != nil {
			return err
		}
		select {
		case <-f.r.Context().Done():
			return f.r.Context().Err()
		case <-f.s.streamsCtx.Done():
			return errStreamDone
		case <-ticker.C():
		}
		now := f.s.opts.Now()
		if now.Sub(start) >= opts.MaxDuration {
			return errStreamDone
		}
		if now.Sub(f.lastWrite) >= opts.KeepaliveInterval {
			if err := f.write(": keepalive\n\n"); err != nil {
				return err
			}
		}
	}
}

// poll sends every retained event after the cursor, resetting when the
// cursor is ahead of the stream or below its retained range.
func (f *streamFollower) poll() error {
	for {
		ctx, cancel := f.dbCtx()
		page, err := f.s.st.Streams.ListAfter(ctx, f.name, f.cursor, f.s.opts.SSE.BatchSize)
		cancel()
		if err != nil {
			if f.r.Context().Err() != nil {
				return f.r.Context().Err()
			}
			f.s.log.Warn("stream: reading events failed", "request_id", requestID(f.r.Context()), "stream", f.name, "error", err)
			return nil
		}
		f.page = page
		switch {
		case f.cursor > page.LatestSeq:
			if err := f.reset(resetCursorAhead, 0); err != nil {
				return err
			}
			continue
		case f.cursor < page.RetainedFrom-1:
			if err := f.reset(resetExpired, page.RetainedFrom-1); err != nil {
				return err
			}
			continue
		}
		if len(page.Events) == 0 {
			return nil
		}
		if page.Events[0].Seq != f.cursor+1 {
			if err := f.reset(resetExpired, page.Events[0].Seq-1); err != nil {
				return err
			}
		}
		for _, e := range page.Events {
			data := e.Payload
			if len(data) == 0 {
				data = json.RawMessage("{}")
			} else if len(data) > maxEventDataBytes {
				data = omittedPayload
			}
			if err := f.frame(e.Seq, e.Type, streamEventData{Stream: e.Stream, Seq: e.Seq, Type: e.Type,
				SubjectKind: string(e.SubjectKind), SubjectID: e.SubjectID, JobID: e.JobID,
				CreatedAt: timestamp(e.CreatedAt), Data: data}); err != nil {
				return err
			}
			f.cursor = e.Seq
			f.s.metrics.sseEvents.Add(1)
		}
		if len(page.Events) < f.s.opts.SSE.BatchSize {
			return nil
		}
	}
}
