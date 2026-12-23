package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func newChunkedRequest(body string) *http.Request {
	req := httptest.NewRequest("POST", "/v1/jobs", io.MultiReader(strings.NewReader(body)))
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/json")
	return req
}

func recorder() *httptest.ResponseRecorder { return httptest.NewRecorder() }

type sseFrame struct {
	id, event, data, comment, retry string
	hasID                           bool
}

type sseClient struct {
	t      *testing.T
	resp   *http.Response
	frames chan sseFrame
	done   chan error
	cancel context.CancelFunc
}

func (h *harness) openStream(srv *httptest.Server, token, target string, hdr map[string]string) *sseClient {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+target, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	c := &sseClient{t: h.t, resp: resp, frames: make(chan sseFrame, 64), done: make(chan error, 1), cancel: cancel}
	h.t.Cleanup(func() { cancel(); resp.Body.Close() })
	if resp.StatusCode != 200 {
		return c
	}
	go func() {
		br := bufio.NewReader(resp.Body)
		var f sseFrame
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				c.done <- err
				close(c.frames)
				return
			}
			line = strings.TrimSuffix(line, "\n")
			switch {
			case line == "":
				c.frames <- f
				f = sseFrame{}
			case strings.HasPrefix(line, ":"):
				f.comment = strings.TrimSpace(line[1:])
			default:
				k, v, _ := strings.Cut(line, ": ")
				switch k {
				case "id":
					f.id, f.hasID = v, true
				case "event":
					f.event = v
				case "data":
					f.data = v
				case "retry":
					f.retry = v
				}
			}
		}
	}()
	return c
}

func (c *sseClient) next() sseFrame {
	c.t.Helper()
	select {
	case f, ok := <-c.frames:
		if !ok {
			c.t.Fatal("stream closed while a frame was expected")
		}
		return f
	case <-time.After(10 * time.Second):
		c.t.Fatal("timed out waiting for a frame")
	}
	return sseFrame{}
}

// expectEvents reads job events and checks their sequence numbers.
func (c *sseClient) expectEvents(seqs ...int64) {
	c.t.Helper()
	for _, want := range seqs {
		f := c.next()
		var d eventData
		if err := json.Unmarshal([]byte(f.data), &d); err != nil {
			c.t.Fatalf("frame %+v: %v", f, err)
		}
		if f.id != strconv.FormatInt(want, 10) || d.Seq != want || f.event != d.Type || !strings.HasSuffix(d.CreatedAt, "Z") {
			c.t.Fatalf("frame = %+v (data %+v), want seq %d", f, d, want)
		}
	}
}

func (c *sseClient) expectReset(reason string, resume int64) {
	c.t.Helper()
	f := c.next()
	var d resetData
	if err := json.Unmarshal([]byte(f.data), &d); err != nil || f.event != "reset" || d.Reason != reason ||
		d.ResumeFrom != resume || f.id != strconv.FormatInt(resume, 10) || !strings.HasPrefix(d.Snapshot, "/v1/jobs/") {
		c.t.Fatalf("reset frame = %+v (%v), want %s from %d", f, err, reason, resume)
	}
}

func (c *sseClient) expectClosed() {
	c.t.Helper()
	select {
	case f, ok := <-c.frames:
		if ok {
			c.t.Fatalf("unexpected frame %+v", f)
		}
	case <-time.After(10 * time.Second):
		c.t.Fatal("stream did not close")
	}
}

// server starts a test server; cleanup closes the streams first so Close
// does not wait for them.
func (h *harness) server(cfg func(*http.Server)) *httptest.Server {
	ts := httptest.NewUnstartedServer(h.srv.Handler())
	if cfg != nil {
		cfg(ts.Config)
	}
	ts.Start()
	h.t.Cleanup(func() {
		h.srv.CloseStreams()
		ts.Close()
	})
	return ts
}

func (h *harness) ticker() *fakeTicker {
	h.t.Helper()
	select {
	case t := <-h.tickers:
		return t
	case <-time.After(10 * time.Second):
		h.t.Fatal("no stream ticker created")
	}
	return nil
}

func (h *harness) activeStreams() int {
	h.srv.sseMu.Lock()
	defer h.srv.sseMu.Unlock()
	return h.srv.sseActive
}

func (h *harness) waitStreams(n int) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for h.activeStreams() != n {
		if time.Now().After(deadline) {
			h.t.Fatalf("active streams = %d, want %d", h.activeStreams(), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// eventsJob creates a job with n committed events (1 = job.accepted).
func (h *harness) eventsJob(n int) string {
	id := h.create(clientToken, "k-"+strconv.Itoa(h.store.n))
	for i := 1; i < n; i++ {
		h.store.appendEvent(id, "step.queued", "")
	}
	return id
}

func TestSSEReplayResumeAndEnd(t *testing.T) {
	h := newHarness(t, nil)
	srv := h.server(nil)
	id := h.eventsJob(3)

	c := h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", map[string]string{"Last-Event-ID": "1"})
	if c.resp.StatusCode != 200 || c.resp.Header.Get("Content-Type") != "text/event-stream" || c.resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("stream = %d %v", c.resp.StatusCode, c.resp.Header)
	}
	if f := c.next(); f.retry != "3000" {
		t.Fatalf("first frame = %+v", f)
	}
	// Batch size 2: events 2 and 3 arrive in order, nothing before the cursor.
	c.expectEvents(2, 3)
	tk := h.ticker()

	// New events committed while connected arrive after the next poll.
	h.store.appendEvent(id, "step.running", jobs.StateRunning)
	h.store.appendEvent(id, "step.succeeded", "")
	h.store.appendEvent(id, "job.state_changed", jobs.StateSucceeded)
	tk.tick(t)
	c.expectEvents(4, 5, 6)
	f := c.next()
	if f.event != "end" || f.id != "6" || !strings.Contains(f.data, `"state":"succeeded"`) {
		t.Fatalf("end frame = %+v", f)
	}
	c.expectClosed()
	h.waitStreams(0)

	// ?after= resumes too; the header takes precedence over it.
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events?after=4", nil)
	c.next()
	c.expectEvents(5, 6)
	if f := c.next(); f.event != "end" || f.id != "6" {
		t.Fatalf("end frame = %+v", f)
	}
	c.expectClosed()
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events?after=1", map[string]string{"Last-Event-ID": "5"})
	c.next()
	c.expectEvents(6)
	if f := c.next(); f.event != "end" || f.id != "6" {
		t.Fatalf("end frame = %+v", f)
	}
	// Wait for terminal stream completion before inspecting server metrics.
	c.expectClosed()
	h.waitStreams(0)
	if h.srv.metrics.sseEvents.Load() != 8 {
		t.Errorf("events sent = %d", h.srv.metrics.sseEvents.Load())
	}
}

func TestSSEReset(t *testing.T) {
	h := newHarness(t, nil)
	srv := h.server(nil)
	id := h.eventsJob(3)

	// Malformed Last-Event-ID: reset, then full replay.
	c := h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", map[string]string{"Last-Event-ID": "abc"})
	c.next()
	c.expectReset(resetInvalidCursor, 0)
	c.expectEvents(1, 2, 3)

	// Cursor beyond the latest event.
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", map[string]string{"Last-Event-ID": "99"})
	c.next()
	c.expectReset(resetCursorAhead, 0)
	c.expectEvents(1, 2, 3)

	// Events before the first retained one were removed (retention).
	h.store.mu.Lock()
	h.store.events[id] = h.store.events[id][2:] // only seq 3 left
	h.store.mu.Unlock()
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", map[string]string{"Last-Event-ID": "0"})
	c.next()
	c.expectReset(resetExpired, 2)
	c.expectEvents(3)
	if h.srv.metrics.sseResets.Load() != 3 {
		t.Errorf("resets = %d", h.srv.metrics.sseResets.Load())
	}

	// A malformed ?after= is a client error.
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events?after=-1", nil)
	if c.resp.StatusCode != 400 {
		t.Fatalf("bad after = %d", c.resp.StatusCode)
	}
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events?from=1", nil)
	if c.resp.StatusCode != 400 {
		t.Fatalf("unknown param = %d", c.resp.StatusCode)
	}
}

func TestSSEKeepaliveDurationAndDisconnect(t *testing.T) {
	h := newHarness(t, nil)
	srv := h.server(nil)
	id := h.eventsJob(1)

	c := h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", nil)
	c.next()
	c.expectEvents(1)
	tk := h.ticker()
	// Wait for the initial event write to finish before advancing the clock.
	// Receiving a flushed frame does not synchronize with lastWrite being updated.
	tk.tick(t)
	// No keepalive before the interval elapsed.
	h.clock.Advance(10 * time.Second)
	tk.tick(t)
	h.clock.Advance(5 * time.Second)
	tk.tick(t)
	if f := c.next(); f.comment != "keepalive" || f.hasID {
		t.Fatalf("keepalive frame = %+v", f)
	}
	// A transient database error keeps the stream open.
	h.store.setEventsErr(errors.New("db down"))
	h.store.appendEvent(id, "step.queued", "")
	tk.tick(t)
	h.store.setEventsErr(nil)
	tk.tick(t)
	c.expectEvents(2)
	// Maximum duration: the stream closes (the client reconnects).
	h.clock.Advance(time.Hour)
	tk.tick(t)
	c.expectClosed()
	h.waitStreams(0)

	// Client disconnect ends the stream and frees its slot.
	c = h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", nil)
	c.next()
	c.expectEvents(1, 2)
	h.ticker()
	h.waitStreams(1)
	c.cancel()
	h.waitStreams(0)
}

func TestSSELimitsAndAuthorization(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SSE.MaxConnections = 1 })
	srv := h.server(nil)
	id := h.eventsJob(1)

	if c := h.openStream(srv, client2Token, "/v1/jobs/"+id+"/events", nil); c.resp.StatusCode != 404 {
		t.Fatalf("other principal = %d", c.resp.StatusCode)
	}
	if c := h.openStream(srv, clientToken, "/v1/jobs/not-a-job/events", nil); c.resp.StatusCode != 404 {
		t.Fatalf("bad id = %d", c.resp.StatusCode)
	}
	c := h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", nil)
	c.next()
	c.expectEvents(1)
	h.ticker()
	second := h.openStream(srv, adminToken, "/v1/jobs/"+id+"/events", nil)
	if second.resp.StatusCode != 503 || second.resp.Header.Get("Retry-After") == "" {
		t.Fatalf("over the cap = %d", second.resp.StatusCode)
	}
	if h.srv.metrics.sseRejected.Load() != 1 {
		t.Error("rejection not counted")
	}
	// Shutdown closes open streams and refuses new ones.
	h.srv.CloseStreams()
	c.expectClosed()
	h.waitStreams(0)
	if c := h.openStream(srv, clientToken, "/v1/jobs/"+id+"/events", nil); c.resp.StatusCode != 503 {
		t.Fatalf("after CloseStreams = %d", c.resp.StatusCode)
	}
}

// The server-wide read and write timeouts do not cut an event stream: the
// stream outlives both and still delivers events.
func TestSSEOutlivesServerTimeouts(t *testing.T) {
	h := newHarness(t, nil)
	ts := h.server(func(s *http.Server) {
		s.ReadTimeout = 150 * time.Millisecond
		s.WriteTimeout = 150 * time.Millisecond
	})
	id := h.eventsJob(1)

	c := h.openStream(ts, clientToken, "/v1/jobs/"+id+"/events", nil)
	c.next()
	c.expectEvents(1)
	tk := h.ticker()
	time.Sleep(500 * time.Millisecond) // well past both server timeouts
	h.store.appendEvent(id, "step.queued", "")
	tk.tick(t)
	c.expectEvents(2)

	// A normal request on the same server is still bounded by them.
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("GET /health/live HTTP/1.1\r\nHost: x\r\n")); err != nil { // headers never finish
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(conn); err != nil {
		t.Fatalf("slow request was not cut by the read timeout: %v", err)
	}
}

func TestSSEHeadAndMalformedQuery(t *testing.T) {
	h := newHarness(t, nil)
	id := h.eventsJob(1)
	rec := h.do("HEAD", "/v1/jobs/"+id+"/events", clientToken, "", nil)
	if rec.Code != 405 || rec.Header().Get("Allow") != "GET" || h.activeStreams() != 0 {
		t.Fatalf("HEAD = %d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
	// Authentication still comes first.
	if rec := h.do("HEAD", "/v1/jobs/"+id+"/events", "", "", nil); rec.Code != 401 {
		t.Fatalf("unauthenticated HEAD = %d", rec.Code)
	}
	for _, target := range []string{
		"/v1/jobs/" + id + "/events?after=%zz",
		"/v1/jobs/" + id + "/events?after=1;x=2",
		"/v1/jobs?limit=%zz",
		"/v1/jobs?state=failed;limit=1",
		"/v1/jobs?cursor=%",
	} {
		rec := h.do("GET", target, clientToken, "", nil)
		if rec.Code != 400 || errCode(t, rec) != "invalid_query" {
			t.Errorf("%s = %d %s", target, rec.Code, rec.Body)
		}
	}
}
