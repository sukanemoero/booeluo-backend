package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// Server-sent events for one job, replayed from PostgreSQL.
//
// Cursor: every job event has a per-job sequence number assigned under the
// job row lock in commit order without gaps, so "seq > cursor ORDER BY seq"
// never skips a committed event. Each event is sent with "id: <seq>"; a
// client resumes with the Last-Event-ID header (EventSource does this on
// reconnect) or the ?after=<seq> query parameter (the header wins).
//
// Reset: when the cursor cannot be honored the stream sends an explicit
// "reset" event and continues from the cursor in its id field:
//   - invalid_cursor: Last-Event-ID is not a non-negative integer;
//   - cursor_ahead: the cursor is beyond the job's latest event (e.g. a
//     cursor of another job or a restored database);
//   - events_expired: events after the cursor are no longer retained (the
//     first retained event is not cursor+1). P0 has no retention job, so
//     this happens only after manual cleanup; it is handled anyway.
// After a reset the client should refetch the job snapshot
// (GET /v1/jobs/{id}) and then apply the following events.
//
// Event types are the job's durable events, e.g. job.accepted, step.*,
// for storage jobs (plans p1-storage-v1, p1-storage-v2) storage.uploading,
// storage.uncertain, storage.stored, storage.transformed,
// storage.unresolved, storage.failed, storage.reconcile_requested and
// staging.released (internal/core/storage), and for metadata jobs
// (p1-storage-v2, p1-metadata-refresh-v1) metadata.acquired,
// metadata.unchanged, metadata.content_conflict, metadata.failed and
// metadata.refresh_requested (internal/core/metadata). Their payloads carry
// no secrets, file paths or Booru URLs; each is bounded by
// maxEventDataBytes. Metadata payloads are reduced to allowlisted scalar
// fields (metadataEventPayload): never tags, tag types or source.
// The data line is compact JSON (json.Marshal compacts the raw payload),
// so a payload can never break the SSE framing.
//
// End: when the job is terminal and every event has been sent, an "end"
// event is sent and the stream closes. An explicit retry of a failed job
// appends new events; reconnecting with the last ID receives them.
//
// Bounds: database polling every SSE.PollInterval (each poll reads the job
// row and, when it has new events, at most SSE.BatchSize events), a comment
// keepalive after SSE.KeepaliveInterval of silence, a maximum stream
// duration (the client reconnects with Last-Event-ID), a process-wide
// connection cap (503 when reached) and a write deadline per write. A
// failed write or a closed request context (client disconnect) ends the
// stream. The stream never depends on an in-memory event bus.

// sseRetryMillis is the reconnection delay advertised to EventSource.
const sseRetryMillis = 3000

// maxEventDataBytes bounds the payload of one streamed event. Stores write
// small, bounded payloads (storage events carry at most
// storage.MaxEvidenceBytes of evidence); a larger one is replaced by
// omittedPayload instead of being streamed.
const maxEventDataBytes = 16 << 10

var omittedPayload = json.RawMessage(`{"payload_omitted":true}`)

type eventData struct {
	JobID     string          `json:"job_id"`
	Seq       int64           `json:"seq"`
	Type      string          `json:"type"`
	CreatedAt string          `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

type resetData struct {
	Reason     string `json:"reason"`
	LatestSeq  int64  `json:"latest_seq"`
	ResumeFrom int64  `json:"resume_from"`
	Snapshot   string `json:"snapshot"`
}

type endData struct {
	State   string `json:"state"`
	LastSeq int64  `json:"last_seq"`
}

// Reset reasons.
const (
	resetInvalidCursor = "invalid_cursor"
	resetCursorAhead   = "cursor_ahead"
	resetExpired       = "events_expired"
)

func (s *Server) acquireStream() bool {
	s.sseMu.Lock()
	defer s.sseMu.Unlock()
	if s.sseActive >= s.opts.SSE.MaxConnections {
		return false
	}
	s.sseActive++
	s.metrics.sseActive.Add(1)
	return true
}

func (s *Server) releaseStream() {
	s.sseMu.Lock()
	s.sseActive--
	s.sseMu.Unlock()
	s.metrics.sseActive.Add(-1)
}

// parseSeq parses a non-negative event cursor.
func parseSeq(v string) (int64, bool) {
	if v == "" || len(v) > 19 {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func (s *Server) jobEvents(w http.ResponseWriter, r *http.Request, p *principal) {
	// The GET pattern also matches HEAD; a stream has no meaningful HEAD
	// response, so HEAD never opens one.
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.writeError(w, r, errMethodNotAllowed)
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

	// The visibility check uses a bounded context like any request.
	lookupCtx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	job, ok := s.visibleJob(w, r.WithContext(lookupCtx), p)
	cancel()
	if !ok {
		return
	}
	if !s.acquireStream() {
		s.metrics.sseRejected.Add(1)
		s.writeError(w, r, errTooManyStreams)
		return
	}
	defer s.releaseStream()

	st := &stream{s: s, w: w, rc: http.NewResponseController(w), r: r, job: job, cursor: cursor,
		lastWrite: s.opts.Now(), p: p}
	// The server-wide write and read deadlines do not apply to a stream;
	// each write sets its own deadline instead. Errors mean the writer
	// does not support deadlines (e.g. a test recorder), which is fine.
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
	err := st.run(reset)
	if err != nil && !errors.Is(err, errStreamDone) {
		s.log.Debug("event stream ended", "request_id", requestID(r.Context()), "job_id", job.ID, "reason", err)
	}
}

var errStreamDone = errors.New("stream done")

type stream struct {
	s         *Server
	w         http.ResponseWriter
	rc        *http.ResponseController
	r         *http.Request
	job       jobs.Job
	cursor    int64
	lastWrite time.Time
	// p is the streaming principal: a non-admin does not receive the post
	// ID of a duplicate_existing binding (hideDuplicate).
	p *principal
}

func (st *stream) write(chunk string) error {
	_ = st.rc.SetWriteDeadline(time.Now().Add(st.s.opts.WriteTimeout))
	if _, err := st.w.Write([]byte(chunk)); err != nil {
		return err
	}
	if err := st.rc.Flush(); err != nil {
		return err
	}
	st.lastWrite = st.s.opts.Now()
	return nil
}

// frame writes one SSE event.
func (st *stream) frame(id int64, event string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return st.write(fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, b))
}

func (st *stream) sendReset(reason string, resumeFrom int64) error {
	st.s.metrics.sseResets.Add(1)
	st.cursor = resumeFrom
	return st.frame(resumeFrom, "reset", resetData{Reason: reason, LatestSeq: st.job.LastEventSeq,
		ResumeFrom: resumeFrom, Snapshot: jobPath(st.job.ID)})
}

// dbCtx bounds one database call of the stream.
func (st *stream) dbCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(st.r.Context(), st.s.opts.RequestTimeout)
}

// run is the stream loop. It returns when the client disconnects, a write
// fails, the job is terminal and drained, the maximum duration elapsed or
// the server closes streams.
func (st *stream) run(reset string) error {
	opts := st.s.opts.SSE
	start := st.s.opts.Now()
	if reset != "" {
		if err := st.sendReset(reset, 0); err != nil {
			return err
		}
	}
	ticker := st.s.opts.NewTicker(opts.PollInterval)
	defer ticker.Stop()
	for {
		if err := st.poll(); err != nil {
			return err
		}
		if st.job.State.Terminal() && st.cursor >= st.job.LastEventSeq {
			return st.end()
		}
		select {
		case <-st.r.Context().Done():
			return st.r.Context().Err()
		case <-st.s.streamsCtx.Done():
			return errStreamDone
		case <-ticker.C():
		}
		now := st.s.opts.Now()
		if now.Sub(start) >= opts.MaxDuration {
			return errStreamDone // the client reconnects with Last-Event-ID
		}
		if err := st.refresh(); err != nil {
			return err
		}
		if now.Sub(st.lastWrite) >= opts.KeepaliveInterval {
			if err := st.write(": keepalive\n\n"); err != nil {
				return err
			}
		}
	}
}

// refresh rereads the job row (state and latest cursor). A transient
// database error keeps the stream open; the next tick retries.
func (st *stream) refresh() error {
	ctx, cancel := st.dbCtx()
	defer cancel()
	j, err := st.s.st.Jobs.Get(ctx, st.job.ID)
	if err != nil {
		if st.r.Context().Err() != nil {
			return st.r.Context().Err()
		}
		st.s.log.Warn("event stream: reading job failed", "request_id", requestID(st.r.Context()), "job_id", st.job.ID, "error", err)
		return nil
	}
	st.job = j
	return nil
}

// poll sends every committed event after the cursor, in batches.
func (st *stream) poll() error {
	if st.cursor > st.job.LastEventSeq {
		if err := st.sendReset(resetCursorAhead, 0); err != nil {
			return err
		}
	}
	for st.cursor < st.job.LastEventSeq {
		ctx, cancel := st.dbCtx()
		evs, err := st.s.st.Jobs.ListEvents(ctx, st.job.ID, st.cursor, st.s.opts.SSE.BatchSize)
		cancel()
		if err != nil {
			if st.r.Context().Err() != nil {
				return st.r.Context().Err()
			}
			st.s.log.Warn("event stream: reading events failed", "request_id", requestID(st.r.Context()), "job_id", st.job.ID, "error", err)
			return nil
		}
		if len(evs) == 0 {
			// Events up to LastEventSeq are committed with it; none
			// after the cursor means they were removed.
			if err := st.sendReset(resetExpired, st.job.LastEventSeq); err != nil {
				return err
			}
			return nil
		}
		if evs[0].Seq != st.cursor+1 {
			if err := st.sendReset(resetExpired, evs[0].Seq-1); err != nil {
				return err
			}
		}
		dup, err := st.duplicateBinding(evs)
		if err != nil {
			if st.r.Context().Err() != nil {
				return st.r.Context().Err()
			}
			st.s.log.Warn("event stream: reading storage failed", "request_id", requestID(st.r.Context()), "job_id", st.job.ID, "error", err)
			return nil
		}
		for _, e := range evs {
			data := e.Payload
			switch {
			case len(data) == 0:
				data = json.RawMessage("{}")
			case len(data) > maxEventDataBytes:
				data = omittedPayload
			case isMetadataEvent(e.Type):
				// Versions, digests and codes only (no tag or source
				// content); the post identity for admins only.
				// A non-admin whose revision is bound to a post its upload
				// did not create gets no version or digest either.
				admin := st.p == nil || st.p.admin
				data = metadataEventPayload(data, admin, !admin && dup)
			default:
				data = st.redact(data, dup)
			}
			if err := st.frame(e.Seq, e.Type, eventData{JobID: e.JobID, Seq: e.Seq, Type: e.Type,
				CreatedAt: timestamp(e.CreatedAt), Data: data}); err != nil {
				return err
			}
			st.cursor = e.Seq
			st.s.metrics.sseEvents.Add(1)
		}
		if st.r.Context().Err() != nil {
			return st.r.Context().Err()
		}
	}
	return nil
}

// duplicateBinding reports whether the job's storage record is bound as
// duplicate_existing, for a non-admin stream of a storage job whose batch
// names a post (read after the events, so it is at least as new as them;
// the first recorded provenance never changes).
func (st *stream) duplicateBinding(evs []jobs.Event) (bool, error) {
	if st.p == nil || st.p.admin || st.s.st.Storage == nil ||
		!jobs.StoresPermanently(st.job.PlanVersion) && !jobs.AcquiresMetadata(st.job.PlanVersion) {
		return false, nil
	}
	named := false
	for _, e := range evs {
		// Metadata events and the metadata step's step.succeeded carry
		// snapshot versions of the bound post.
		if bytes.Contains(e.Payload, []byte(`"post_id"`)) || bytes.Contains(e.Payload, []byte(`"metadata_version"`)) ||
			isMetadataEvent(e.Type) {
			named = true
			break
		}
	}
	if !named {
		return false, nil
	}
	ctx, cancel := st.dbCtx()
	defer cancel()
	rec, err := st.s.st.Storage.ForRevision(ctx, st.job.AssetID, st.job.AssetRevision)
	if errors.Is(err, jobs.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// An unbound record (no provenance yet) hides nothing by itself: the
	// events before the binding carry their own provenance (judged in
	// redact), and the events written with the binding are read after it.
	return rec.Provenance != "" && rec.Provenance != storage.ProvenanceCreated, nil
}

// redact removes the actor (redactActor) and post_id and provenance from
// an event payload for a non-admin stream when the binding is duplicate_existing (dup) or the
// event itself records that provenance (hideDuplicate), and with dup also
// the metadata step's snapshot version fields (metadata_version,
// new_version, previous_version of step.succeeded: metadataStepFields
// only; metadata.* events are reduced by metadataEventPayload). Other
// payloads are returned unchanged.
func (st *stream) redact(data json.RawMessage, dup bool) json.RawMessage {
	if st.p == nil || st.p.admin {
		return data
	}
	data = redactActor(data)
	hasPost := bytes.Contains(data, []byte(`"post_id"`))
	hasVersion := false
	for _, k := range metadataStepFields {
		hasVersion = hasVersion || dup && bytes.Contains(data, []byte(`"`+k+`"`))
	}
	if !hasPost && !hasVersion {
		return data
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(data, &m) != nil {
		return omittedPayload
	}
	var prov storage.Provenance
	if raw, ok := m["provenance"]; ok {
		_ = json.Unmarshal(raw, &prov)
	}
	// dup covers the bound record; an event that records its own
	// provenance is judged by it as well.
	if !dup && (prov == "" || !hideDuplicate(st.p, prov)) {
		return data
	}
	delete(m, "post_id")
	delete(m, "provenance")
	if dup {
		for _, k := range metadataStepFields {
			delete(m, k)
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		return omittedPayload
	}
	return out
}

// redactActor removes the actor field (the principal that requested an
// operator action, e.g. the admin of storage.reconcile_requested) from a
// payload streamed to a non-admin: administrator names are not shown to
// clients. Other payloads are returned unchanged.
func redactActor(data json.RawMessage) json.RawMessage {
	if !bytes.Contains(data, []byte(`"actor"`)) {
		return data
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(data, &m) != nil {
		return omittedPayload
	}
	if _, ok := m["actor"]; !ok {
		return data
	}
	delete(m, "actor")
	out, err := json.Marshal(m)
	if err != nil {
		return omittedPayload
	}
	return out
}

func (st *stream) end() error {
	if err := st.frame(st.cursor, "end", endData{State: string(st.job.State), LastSeq: st.cursor}); err != nil {
		return err
	}
	return errStreamDone
}
