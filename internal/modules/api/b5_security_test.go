package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// One client cannot hold more than its share of staging: further uploads
// are 507 staging_principal_quota_exceeded (Retry-After, nothing stored),
// while replays, other clients and admins are unaffected.
func TestUploadPrincipalQuota(t *testing.T) {
	img := pngBytes(t, 4, 3)
	h, fs := uploadHarness(t, 1<<20, func(o *Options) { o.Uploads.MaxFilesPerPrincipal = 1 })
	if rec := h.upload(clientToken, "k1", "image/png", img, false); rec.Code != http.StatusAccepted {
		t.Fatalf("first = %d %s", rec.Code, rec.Body)
	}
	rec := h.upload(clientToken, "k2", "image/png", img, false)
	if rec.Code != http.StatusInsufficientStorage || errCode(t, rec) != "staging_principal_quota_exceeded" ||
		rec.Header().Get("Retry-After") != "60" {
		t.Fatalf("over quota = %d %s %v", rec.Code, rec.Body, rec.Header())
	}
	if files, temps, _, reserved := fs.state(); files != 1 || temps != 0 || reserved != 0 {
		t.Fatalf("refused upload left %d files %d temps %d reserved", files, temps, reserved)
	}
	if rec := h.upload(clientToken, "k1", "image/png", img, false); rec.Code != http.StatusOK {
		t.Fatalf("replay = %d %s", rec.Code, rec.Body)
	}
	if rec := h.upload(client2Token, "k1", "image/png", img, false); rec.Code != http.StatusAccepted {
		t.Fatalf("other client = %d %s", rec.Code, rec.Body)
	}
	for _, k := range []string{"a1", "a2", "a3"} {
		if rec := h.upload(adminToken, k, "image/png", img, false); rec.Code != http.StatusAccepted {
			t.Fatalf("admin %s = %d %s", k, rec.Code, rec.Body)
		}
	}
	if h.srv.upInFlight["client"] != (jobs.StagingUsage{}) || len(h.srv.upInFlight) != 0 {
		t.Fatalf("in-flight reservations leaked: %+v", h.srv.upInFlight)
	}

	// Bytes bound.
	h, _ = uploadHarness(t, 1<<20, func(o *Options) {
		o.Uploads.MaxBytes = int64(2*len(img) - 1)
		o.Uploads.MaxBytesPerPrincipal = int64(2*len(img) - 1)
	})
	if rec := h.upload(clientToken, "b1", "image/png", img, false); rec.Code != http.StatusAccepted {
		t.Fatalf("bytes first = %d %s", rec.Code, rec.Body)
	}
	if rec := h.upload(clientToken, "b2", "image/png", img, false); rec.Code != http.StatusInsufficientStorage ||
		errCode(t, rec) != "staging_principal_quota_exceeded" {
		t.Fatalf("bytes over quota = %d %s", rec.Code, rec.Body)
	}

	// The usage lookup failing is a store error, never an acceptance.
	h, fs = uploadHarness(t, 1<<20, func(o *Options) { o.Uploads.MaxFilesPerPrincipal = 5 })
	h.store.usageErr = errors.New("db down")
	if rec := h.upload(clientToken, "u1", "image/png", img, false); rec.Code != http.StatusInternalServerError {
		t.Fatalf("usage error = %d %s", rec.Code, rec.Body)
	}
	if files, temps, _, _ := fs.state(); files != 0 || temps != 0 {
		t.Fatal("file written although the usage lookup failed")
	}
}

// The accepting transaction has the last word: another upload of the same
// principal that committed while this one streamed makes it 507, and its
// file is removed.
func TestUploadPrincipalQuotaRefusedAtCommit(t *testing.T) {
	h, fs := uploadHarness(t, 1<<20, func(o *Options) { o.Uploads.MaxFilesPerPrincipal = 5 })
	var got jobs.StagingQuota
	h.srv.st.Uploads = quotaStoreFunc(func(_ context.Context, _ jobs.AssetContent, q jobs.StagingQuota) error {
		got = q
		return fmt.Errorf("x: %w", jobs.ErrStagingPrincipalQuotaExceeded)
	})
	rec := h.upload(clientToken, "c1", "image/png", pngBytes(t, 2, 2), false)
	if rec.Code != http.StatusInsufficientStorage || errCode(t, rec) != "staging_principal_quota_exceeded" {
		t.Fatalf("refused at commit = %d %s", rec.Code, rec.Body)
	}
	if got != (jobs.StagingQuota{MaxFiles: 5}) {
		t.Fatalf("quota passed to the store = %+v", got)
	}
	if files, temps, _, _ := fs.state(); files != 0 || temps != 0 {
		t.Fatalf("refused upload left %d files %d temps", files, temps)
	}
	// Admins are passed the zero (unlimited) quota.
	rec = h.upload(adminToken, "c2", "image/png", pngBytes(t, 2, 2), false)
	if rec.Code != http.StatusInsufficientStorage || got != (jobs.StagingQuota{}) {
		t.Fatalf("admin quota = %+v (%d)", got, rec.Code)
	}
}

type quotaStoreFunc func(context.Context, jobs.AssetContent, jobs.StagingQuota) error

func (f quotaStoreFunc) CreateStagedWithin(ctx context.Context, c jobs.AssetContent, q jobs.StagingQuota, _ func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
	return jobs.Job{}, false, f(ctx, c, q)
}

func (f quotaStoreFunc) StagedUsage(context.Context, string) (jobs.StagingUsage, error) {
	return jobs.StagingUsage{}, nil
}

// Uploads in progress count against the principal's quota until released.
func TestReserveForPrincipal(t *testing.T) {
	h, _ := uploadHarness(t, 1<<20, nil)
	s := h.srv
	q := jobs.StagingQuota{MaxBytes: 15, MaxFiles: 2}
	r1, ok := s.reserveForPrincipal("c", jobs.StagingUsage{}, 10, q)
	if !ok {
		t.Fatal("first reservation refused")
	}
	if _, ok := s.reserveForPrincipal("c", jobs.StagingUsage{}, 10, q); ok {
		t.Fatal("bytes in flight not counted")
	}
	if _, ok := s.reserveForPrincipal("c", jobs.StagingUsage{Bytes: 6}, 1, q); ok {
		t.Fatal("committed bytes not counted")
	}
	r2, ok := s.reserveForPrincipal("other", jobs.StagingUsage{}, 10, q)
	if !ok {
		t.Fatal("another principal refused")
	}
	r3, ok := s.reserveForPrincipal("c", jobs.StagingUsage{}, 1, q)
	if !ok {
		t.Fatal("small reservation refused")
	}
	if _, ok := s.reserveForPrincipal("c", jobs.StagingUsage{}, 1, q); ok {
		t.Fatal("files in flight not counted")
	}
	r1()
	r1() // idempotent
	if s.upInFlight["c"] != (jobs.StagingUsage{Bytes: 1, Files: 1}) {
		t.Fatalf("after release = %+v", s.upInFlight["c"])
	}
	r3()
	r2()
	if len(s.upInFlight) != 0 {
		t.Fatalf("reservations left: %+v", s.upInFlight)
	}
}

// A non-admin refresh within the cooldown is 429 metadata_refresh_too_soon
// with Retry-After; a key replay still returns its job and admins are
// exempt (the store gets no interval for them).
func TestRefreshMetadataCooldown(t *testing.T) {
	h, fst, fmd := metadataHarness(t, func(o *Options) { o.MetadataRefreshMinInterval = time.Minute })
	j := uploadJob(t, h, p2Path, clientToken, "cd")
	fst.set(j.AssetID, 1, storage.Record{State: storage.StateStored, Provenance: storage.ProvenanceCreated})
	path := "/v1/jobs/" + j.ID + "/metadata/refresh"
	key := func(k string) map[string]string { return map[string]string{"Idempotency-Key": k} }

	// Allowed (the store decides): accepted, with the interval passed.
	rec := h.do("POST", path, clientToken, "", key("a"))
	if rec.Code != http.StatusAccepted || fmd.calls[len(fmd.calls)-1] != "client|false|"+j.AssetID+"|1|a|1m0s" {
		t.Fatalf("refresh = %d %s %v", rec.Code, rec.Body, fmd.calls)
	}
	var first jobSummary
	decode(t, rec, &first)
	h.store.setJob(first.ID, func(x *jobs.Job) { x.State = jobs.StateSucceeded })

	fmd.tooSoon = 30*time.Second + 200*time.Millisecond
	rec = h.do("POST", path, clientToken, "", key("b"))
	if rec.Code != http.StatusTooManyRequests || errCode(t, rec) != "metadata_refresh_too_soon" || rec.Header().Get("Retry-After") != "31" {
		t.Fatalf("too soon = %d %s %v", rec.Code, rec.Body, rec.Header())
	}
	// Replay of the earlier key: the existing job.
	rec = h.do("POST", path, clientToken, "", key("a"))
	var again jobSummary
	decode(t, rec, &again)
	if rec.Code != http.StatusOK || again.ID != first.ID || rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay = %d %s", rec.Code, rec.Body)
	}
	// Admin: exempt.
	rec = h.do("POST", path, adminToken, "", key("adm"))
	if rec.Code != http.StatusAccepted || fmd.calls[len(fmd.calls)-1] != "admin|true|"+j.AssetID+"|1|adm|0s" {
		t.Fatalf("admin = %d %s %v", rec.Code, rec.Body, fmd.calls)
	}
	// A sub-second remainder still advertises at least one second.
	h.store.setJob(again.ID, func(x *jobs.Job) { x.State = jobs.StateSucceeded })
	for _, jb := range h.store.jobs {
		if jb.PlanVersion == jobs.P1MetadataRefreshPlanVersion {
			h.store.setJob(jb.ID, func(x *jobs.Job) { x.State = jobs.StateSucceeded })
		}
	}
	fmd.tooSoon = 10 * time.Millisecond
	if rec := h.do("POST", path, clientToken, "", key("c")); rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("short wait = %d %v", rec.Code, rec.Header())
	}
}

// The operator who requested a reconcile (actor) is streamed to admins
// only.
func TestStorageEventsHideActor(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "actor")
	payloads := []struct{ typ, data string }{
		{storage.EventReconcile, `{"actor":"admin","send_count":1,"acknowledge_duplicate_risk":true}`},
		{"metadata.refresh_requested", `{"actor":"admin","asset_revision":1}`},
		{storage.EventUncertain, `{"code":"booru_uncertain","reason":"actor"}`},
	}
	h.store.mu.Lock()
	for _, p := range payloads {
		x := h.store.jobs[j.ID]
		x.LastEventSeq++
		h.store.jobs[j.ID] = x
		h.store.events[j.ID] = append(h.store.events[j.ID], jobs.Event{JobID: j.ID, Seq: x.LastEventSeq, Type: p.typ,
			Payload: json.RawMessage(p.data), CreatedAt: h.store.base})
	}
	x := h.store.jobs[j.ID]
	x.State = jobs.StateFailed
	h.store.jobs[j.ID] = x
	h.store.mu.Unlock()

	srv := h.server(nil)
	for _, tok := range []string{clientToken, adminToken} {
		c := h.openStream(srv, tok, "/v1/jobs/"+j.ID+"/events", nil)
		if f := c.next(); f.retry == "" {
			t.Fatalf("first frame %+v", f)
		}
		c.expectEvents(1)
		for _, p := range payloads {
			f := c.next()
			if f.event != p.typ {
				t.Fatalf("frame %+v", f)
			}
			var ev struct {
				Data map[string]any `json:"data"`
			}
			if err := json.Unmarshal([]byte(f.data), &ev); err != nil {
				t.Fatal(err)
			}
			_, hasActor := ev.Data["actor"]
			if hasActor != (tok == adminToken && strings.Contains(p.data, `"actor":`)) {
				t.Fatalf("token %s, %s: %s", tok[:4], p.typ, f.data)
			}
			if p.typ == storage.EventReconcile && !strings.Contains(f.data, `"send_count":1`) {
				t.Fatalf("redaction dropped other fields: %s", f.data)
			}
			if p.typ == storage.EventUncertain && !strings.Contains(f.data, `"reason":"actor"`) {
				t.Fatalf("a value named actor was touched: %s", f.data)
			}
		}
		if f := c.next(); f.event != "end" {
			t.Fatalf("end frame %+v", f)
		}
	}
}

// A discarded input (a canceled or failed upload that never sent
// anything, released after the retention) is reported as staging
// discarded, with and without a storage record.
func TestJobStorageViewDiscarded(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "disc")
	h.store.setJob(j.ID, func(x *jobs.Job) { x.State = jobs.StateCanceled })
	fst.discarded = map[string]bool{fmt.Sprintf("%s/%d", j.AssetID, j.AssetRevision): true}
	rec := h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	var snap jobSnapshot
	decode(t, rec, &snap)
	if rec.Code != 200 || snap.Storage == nil || *snap.Storage != (storageView{State: "failed", Staging: "discarded"}) {
		t.Fatalf("discarded without record = %d %s", rec.Code, rec.Body)
	}
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateFailed, StagingDiscarded: true})
	rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if rec.Code != 200 || snap.Storage == nil || snap.Storage.Staging != "discarded" || snap.Storage.State != "failed" {
		t.Fatalf("discarded with record = %d %s", rec.Code, rec.Body)
	}
	// A lookup failure is an error, never a wrong staging state.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{})
	fst.mu.Lock()
	delete(fst.recs, fmt.Sprintf("%s/%d", j.AssetID, j.AssetRevision))
	fst.mu.Unlock()
	fst.readErr = errors.New("db down")
	if rec := h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil); rec.Code == http.StatusOK {
		t.Fatalf("read error = %d", rec.Code)
	}
}
