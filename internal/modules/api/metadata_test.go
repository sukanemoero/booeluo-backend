package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// scopeTestRefresh is the idempotency scope the fake refresh store uses.
const scopeTestRefresh = "POST/v1/jobs/metadata/refresh"

// fakeMetadata is an in-memory MetadataStore. CreateMetadataRefresh
// creates jobs in the job fake (PostgreSQL-like idempotency; at most one
// non-terminal refresh per revision).
type fakeMetadata struct {
	mu         sync.Mutex
	store      *fakeStore
	recs       map[string]metadata.Record
	readErr    error
	refreshErr error
	calls      []string // principal|admin|asset|rev|key|minInterval
	// tooSoon, when positive, is the remaining cooldown a new refresh with
	// a positive minInterval is refused with (after replay and in-progress).
	tooSoon time.Duration
}

func newFakeMetadata(fs *fakeStore) *fakeMetadata {
	return &fakeMetadata{store: fs, recs: map[string]metadata.Record{}}
}

func (f *fakeMetadata) set(assetID string, rev int, r metadata.Record) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs[fmt.Sprintf("%s/%d", assetID, rev)] = r
}

func (f *fakeMetadata) ForRevision(_ context.Context, assetID string, rev int) (metadata.Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return metadata.Record{}, f.readErr
	}
	r, ok := f.recs[fmt.Sprintf("%s/%d", assetID, rev)]
	if !ok {
		return metadata.Record{}, fmt.Errorf("%w: metadata", jobs.ErrNotFound)
	}
	return r, nil
}

func (f *fakeMetadata) CreateMetadataRefresh(ctx context.Context, principal string, admin bool, assetID string, revision int,
	key, traceID string, minInterval time.Duration) (jobs.Job, bool, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fmt.Sprintf("%s|%v|%s|%d|%s|%s", principal, admin, assetID, revision, key, minInterval))
	err := f.refreshErr
	tooSoon := f.tooSoon
	f.mu.Unlock()
	if err != nil {
		return jobs.Job{}, false, err
	}
	nj, err := jobs.P1MetadataRefreshPlan().NewJob(jobs.Submission{Principal: principal, Scope: scopeTestRefresh,
		IdempotencyKey: key, AssetID: assetID, AssetRevision: revision, TraceID: traceID})
	if err != nil {
		return jobs.Job{}, false, err
	}
	nj.AnyStagedOwner = admin
	fs := f.store
	fs.mu.Lock()
	_, replay := fs.keys[principal+"|"+scopeTestRefresh+"|"+key]
	if !replay {
		for _, j := range fs.jobs {
			if j.PlanVersion == jobs.P1MetadataRefreshPlanVersion && j.AssetID == assetID && j.AssetRevision == revision &&
				!j.State.Terminal() {
				fs.mu.Unlock()
				return j, false, nil
			}
		}
		if minInterval > 0 && tooSoon > 0 {
			fs.mu.Unlock()
			return jobs.Job{}, false, &metadata.RefreshTooSoonError{RetryAfter: tooSoon}
		}
	}
	fs.mu.Unlock()
	return fs.Create(ctx, nj)
}

// metadataHarness is a storage harness with the metadata store (png,
// jpeg and ppm allowed).
func metadataHarness(t *testing.T, mut func(*Options)) (*harness, *fakeStorage, *fakeMetadata) {
	t.Helper()
	fs := newFakeStaging(1 << 20)
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)},
		tickers: make(chan *fakeTicker, 16)}
	opts := testOptions()
	opts.Now = h.clock.Now
	opts.NewTicker = func(time.Duration) Ticker {
		ft := &fakeTicker{c: make(chan time.Time)}
		h.tickers <- ft
		return ft
	}
	opts.Uploads = UploadOptions{Enabled: true, MaxBytes: 4096, MaxPixels: 100,
		AllowedFormats: []media.Format{media.PNG, media.JPEG, media.PPM}}
	opts.MetadataStaleAfter = 30 * 24 * time.Hour
	if mut != nil {
		mut(&opts)
	}
	fst, fmd := newFakeStorage(), newFakeMetadata(h.store)
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store,
		Heartbeats: h.store, Uploads: h.store, Staging: fs, Storage: fst, Metadata: fmd}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h, fst, fmd
}

const p2Path = "/v1/uploads?plan=" + jobs.P1StorageMetadataPlanVersion

// uploadJob uploads a png under target as token and returns the job.
func uploadJob(t *testing.T, h *harness, target, token, key string) jobs.Job {
	t.Helper()
	rec := h.uploadTo(target, token, key, "image/png", pngBytes(t, 2, 2))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var resp uploadResponse
	decode(t, rec, &resp)
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	return h.store.jobs[resp.ID]
}

func TestUploadMetadataPlanSelection(t *testing.T) {
	h, _, _ := metadataHarness(t, nil)
	rec := h.uploadTo(p2Path, clientToken, "v2", "image/png", pngBytes(t, 2, 2))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("v2 upload = %d %s", rec.Code, rec.Body)
	}
	var resp uploadResponse
	decode(t, rec, &resp)
	if resp.PlanVersion != jobs.P1StorageMetadataPlanVersion || resp.Input.SourceType != "staged_upload" ||
		resp.Input.Storage != "booru_pending" || resp.Input.Permanent {
		t.Fatalf("v2 response = %+v", resp)
	}
	if steps := h.store.steps[resp.ID]; len(steps) != 2 || steps[0].Name != jobs.P1IngestionStep || steps[1].Name != jobs.P1MetadataStep {
		t.Fatalf("v2 steps = %+v", steps)
	}
	// v2 accepts png and jpeg only, like v1.
	if rec := h.uploadTo(p2Path, clientToken, "v2-ppm", "image/x-portable-pixmap", ppmBytes(2, 2)); rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("v2 ppm = %d %s", rec.Code, rec.Body)
	}
	// The refresh plan is never selectable on upload.
	for _, target := range []string{"/v1/uploads?plan=" + jobs.P1MetadataRefreshPlanVersion, "/v1/uploads?plan=p1-storage-v3"} {
		rec := h.uploadTo(target, clientToken, "refresh-plan", "image/png", pngBytes(t, 2, 2))
		if rec.Code != http.StatusBadRequest || errCode(t, rec) != "unknown_plan" {
			t.Fatalf("%s = %d %s", target, rec.Code, rec.Body)
		}
	}
	// Same key and bytes under v1 is a different request (plan in hash).
	if rec := h.uploadTo(p1Path, clientToken, "v2", "image/png", pngBytes(t, 2, 2)); rec.Code != http.StatusConflict {
		t.Fatalf("v1 with v2 key = %d %s", rec.Code, rec.Body)
	}
	if rec := h.uploadTo(p2Path, clientToken, "v2", "image/png", pngBytes(t, 2, 2)); rec.Code != http.StatusOK ||
		rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("v2 replay = %d %s", rec.Code, rec.Body)
	}

	// Without the metadata store (or without storage) v2 is unavailable;
	// v1 still works.
	hs, _ := storageHarness(t, newFakeStorage(), nil)
	if rec := hs.uploadTo(p2Path, clientToken, "k", "image/png", pngBytes(t, 2, 2)); rec.Code != http.StatusBadRequest ||
		errCode(t, rec) != "plan_unavailable" {
		t.Fatalf("v2 without metadata = %d %s", rec.Code, rec.Body)
	}
	hn, _ := storageHarness(t, nil, nil)
	if rec := hn.uploadTo(p2Path, clientToken, "k", "image/png", pngBytes(t, 2, 2)); rec.Code != http.StatusBadRequest ||
		errCode(t, rec) != "plan_unavailable" {
		t.Fatalf("v2 without storage = %d %s", rec.Code, rec.Body)
	}

	// Default plan: v2 is allowed with both stores, refused without the
	// metadata store; the refresh plan is never a valid default.
	hd, _, _ := metadataHarness(t, func(o *Options) { o.Uploads.DefaultPlan = jobs.P1StorageMetadataPlanVersion })
	if j := uploadJob(t, hd, "/v1/uploads", clientToken, "d"); j.PlanVersion != jobs.P1StorageMetadataPlanVersion {
		t.Fatalf("default v2 plan = %s", j.PlanVersion)
	}
	opts := testOptions()
	opts.Uploads = UploadOptions{Enabled: true, MaxBytes: 4096, MaxPixels: 100, AllowedFormats: []media.Format{media.PNG},
		DefaultPlan: jobs.P1StorageMetadataPlanVersion}
	fsr := newFakeStore()
	base := Stores{Jobs: fsr, Assets: fsr, Results: fsr, Status: fsr, Readiness: fsr, Heartbeats: fsr, Uploads: fsr,
		Staging: newFakeStaging(1 << 20), Storage: newFakeStorage()}
	if _, err := New(base, opts); err == nil || !strings.Contains(err.Error(), "metadata store") {
		t.Fatalf("default v2 without metadata store: %v", err)
	}
	opts.Uploads.DefaultPlan = jobs.P1MetadataRefreshPlanVersion
	base.Metadata = newFakeMetadata(fsr)
	if _, err := New(base, opts); err == nil || !strings.Contains(err.Error(), "selectable") {
		t.Fatalf("default refresh plan: %v", err)
	}
	opts.Uploads.DefaultPlan = ""
	opts.MetadataStaleAfter = -time.Second
	if _, err := New(base, opts); err == nil {
		t.Fatal("negative stale-after accepted")
	}
}

func TestMetadataState(t *testing.T) {
	now := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	old, recent := now.Add(-31*24*time.Hour), now.Add(-time.Hour)
	for _, c := range []struct {
		state metadata.State
		last  *time.Time
		after time.Duration
		want  string
	}{
		{metadata.StateAvailable, &old, 30 * 24 * time.Hour, "stale"},
		{metadata.StateAvailable, &recent, 30 * 24 * time.Hour, "available"},
		{metadata.StateAvailable, &old, 0, "available"},
		{metadata.StateFailed, &old, 30 * 24 * time.Hour, "failed"},
		{metadata.StateContentConflict, &old, time.Hour, "content_conflict"},
		{metadata.StateNotAcquired, nil, time.Hour, "not_acquired"},
	} {
		if got := metadataState(metadata.Record{State: c.state, LastSuccessAt: c.last}, c.after, now); got != c.want {
			t.Errorf("%s last %v after %s = %s, want %s", c.state, c.last, c.after, got, c.want)
		}
	}
}

func snapshotOf(tags ...string) *metadata.Snapshot {
	tt := booru.TagTypes{}
	for _, t := range tags {
		tt[t] = "general"
	}
	return &metadata.Snapshot{Instance: "main", PostID: 42, Tags: tags, TagTypes: tt, Source: "https://example.invalid/<b>x</b>",
		Rating: booru.RatingSafe, Status: booru.PostActive, Width: 2, Height: 2, FileSize: 77, FileExt: "png",
		MD5: strings.Repeat("a", 32), UpstreamCreatedAt: time.Unix(1700000000, 0), Change: 9}
}

// getMetadata returns the raw metadata member of a job snapshot (nil when
// absent) and the decoded view.
func getMetadata(t *testing.T, h *harness, id, token string) (json.RawMessage, *metadataView) {
	t.Helper()
	rec := h.do("GET", "/v1/jobs/"+id, token, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", id, rec.Code, rec.Body)
	}
	var raw map[string]json.RawMessage
	decode(t, rec, &raw)
	m, ok := raw["metadata"]
	if !ok {
		return nil, nil
	}
	var v metadataView
	if err := json.Unmarshal(m, &v); err != nil {
		t.Fatal(err)
	}
	return m, &v
}

func TestJobMetadataView(t *testing.T) {
	h, fst, fmd := metadataHarness(t, nil)
	j := uploadJob(t, h, p2Path, clientToken, "m1")
	now := h.clock.Now()

	// No record (storage not bound yet): not_acquired placeholder.
	raw, v := getMetadata(t, h, j.ID, clientToken)
	if v == nil || v.State != "not_acquired" || v.Version != nil || v.Snapshot != nil || v.SnapshotWithheld != nil {
		t.Fatalf("placeholder = %s", raw)
	}
	for _, k := range []string{`"version":null`, `"snapshot":null`, `"error_code":null`, `"last_success_at":null`} {
		if !strings.Contains(string(raw), k) {
			t.Fatalf("placeholder %s lacks %s", raw, k)
		}
	}

	// Stored by this upload (created): the owner sees the content.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored, Instance: "main", PostID: 42,
		Provenance: storage.ProvenanceCreated, BooruMD5: strings.Repeat("a", 32)})
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{AssetID: j.AssetID, AssetRevision: 1, State: metadata.StateNotAcquired})
	if _, v := getMetadata(t, h, j.ID, clientToken); v.State != "not_acquired" || v.Version != nil {
		t.Fatalf("not acquired = %+v", v)
	}

	// Available with zero tags: tags [] and tag_types {}, never null.
	digest := [32]byte{1, 2, 3}
	ok := now.Add(-time.Hour)
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{State: metadata.StateAvailable, Instance: "main", PostID: 42,
		Version: 1, Snapshot: snapshotOf(), Digest: &digest, ObservedAt: &ok, LastSuccessAt: &ok, LastAttemptAt: &ok})
	raw, v = getMetadata(t, h, j.ID, clientToken)
	if v.State != "available" || v.Version == nil || *v.Version != 1 || v.Snapshot == nil || len(v.Snapshot.Tags) != 0 ||
		v.Digest == nil || !strings.HasPrefix(*v.Digest, "010203") || v.SnapshotWithheld != nil {
		t.Fatalf("available = %s", raw)
	}
	for _, k := range []string{`"tags":[]`, `"tag_types":{}`, `"upstream_updated_at":null`, `"upstream_created_at":"2023-11-14T22:13:20Z"`,
		`"rating":"s"`, `"status":"active"`, `"change":9`} {
		if !strings.Contains(string(raw), k) {
			t.Fatalf("available %s lacks %s", raw, k)
		}
	}
	// Metadata strings are JSON data (HTML-escaped by encoding/json).
	if strings.Contains(string(raw), "<b>") {
		t.Fatalf("source not escaped: %s", raw)
	}

	// Stale: the last success is older than stale_after.
	old := now.Add(-31 * 24 * time.Hour)
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{State: metadata.StateAvailable, Version: 2,
		Snapshot: snapshotOf("a", "b"), Digest: &digest, ObservedAt: &old, LastSuccessAt: &old, LastAttemptAt: &old})
	if _, v := getMetadata(t, h, j.ID, clientToken); v.State != "stale" || len(v.Snapshot.Tags) != 2 ||
		v.Snapshot.TagTypes["a"] != "general" {
		t.Fatalf("stale = %+v", v)
	}

	// Failed with an earlier snapshot: still readable, error code shown.
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{State: metadata.StateFailed, Version: 2, Snapshot: snapshotOf("a"),
		Digest: &digest, ObservedAt: &old, LastSuccessAt: &old, LastAttemptAt: &ok, ErrorCode: "booru_unavailable"})
	if _, v := getMetadata(t, h, j.ID, clientToken); v.State != "failed" || v.ErrorCode == nil || *v.ErrorCode != "booru_unavailable" ||
		v.Snapshot == nil || *v.Version != 2 || *v.LastAttemptAt == *v.LastSuccessAt {
		t.Fatalf("failed = %+v", v)
	}

	// Content conflict: the reported MD5 is shown, the snapshot kept.
	conflict := strings.Repeat("b", 32)
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{State: metadata.StateContentConflict, Version: 2, Snapshot: snapshotOf("a"),
		Digest: &digest, LastSuccessAt: &old, LastAttemptAt: &ok, ErrorCode: "metadata_content_conflict", ConflictMD5: conflict})
	if _, v := getMetadata(t, h, j.ID, clientToken); v.State != "content_conflict" || v.ConflictBooruMD5 == nil ||
		*v.ConflictBooruMD5 != conflict || v.Snapshot == nil {
		t.Fatalf("conflict = %+v", v)
	}

	// Another principal: 404, nothing revealed.
	if rec := h.do("GET", "/v1/jobs/"+j.ID, client2Token, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("other principal = %d", rec.Code)
	}

	// A binding this upload did not create: a non-admin sees the state,
	// attempt / success times and error code only (no version, observed_at,
	// digest or conflicting MD5); the admin sees everything.
	for _, prov := range []storage.Provenance{storage.ProvenanceDuplicate, storage.ProvenanceReconciled} {
		fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored, Instance: "main", PostID: 42, Provenance: prov})
		raw, v := getMetadata(t, h, j.ID, clientToken)
		if v.State != "content_conflict" || v.Version != nil || v.ObservedAt != nil || v.Snapshot != nil || v.Digest != nil ||
			v.ConflictBooruMD5 != nil || v.SnapshotWithheld == nil || *v.SnapshotWithheld != withheldDuplicate ||
			v.LastAttemptAt == nil || v.LastSuccessAt == nil || v.ErrorCode == nil {
			t.Fatalf("%s client = %s", prov, raw)
		}
		for _, key := range []string{`"version":null`, `"observed_at":null`, `"digest":null`, `"conflict_booru_md5":null`} {
			if !strings.Contains(string(raw), key) {
				t.Fatalf("%s client lacks %s: %s", prov, key, raw)
			}
		}
		if strings.Contains(string(raw), `"tags"`) || strings.Contains(string(raw), "example.invalid") {
			t.Fatalf("%s client leaks content: %s", prov, raw)
		}
		if _, v := getMetadata(t, h, j.ID, adminToken); v.Snapshot == nil || v.Digest == nil || v.SnapshotWithheld != nil ||
			v.Version == nil || *v.Version != 2 || v.ConflictBooruMD5 == nil {
			t.Fatalf("%s admin = %+v", prov, v)
		}
	}
	// Withheld only when there is something to withhold.
	fmd.set(j.AssetID, j.AssetRevision, metadata.Record{State: metadata.StateNotAcquired})
	if _, v := getMetadata(t, h, j.ID, clientToken); v.SnapshotWithheld != nil {
		t.Fatalf("not acquired duplicate = %+v", v)
	}

	// Read errors are reported, never a partial snapshot.
	fmd.mu.Lock()
	fmd.readErr = errors.New("db down")
	fmd.mu.Unlock()
	if rec := h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil); rec.Code < 500 || strings.Contains(rec.Body.String(), "db down") {
		t.Fatalf("read error = %d %s", rec.Code, rec.Body)
	}
}

// metadata is present for v1 jobs only once their revision has metadata,
// never for P0 jobs, and never without the metadata store.
func TestJobMetadataPresence(t *testing.T) {
	h, fst, fmd := metadataHarness(t, nil)
	v1 := uploadJob(t, h, p1Path, clientToken, "v1")
	p0 := uploadJob(t, h, "/v1/uploads", clientToken, "p0")
	fst.set(v1.AssetID, 1, storage.Record{State: storage.StateStored, Provenance: storage.ProvenanceCreated})
	if raw, _ := getMetadata(t, h, v1.ID, clientToken); raw != nil {
		t.Fatalf("v1 without metadata = %s", raw)
	}
	fmd.set(v1.AssetID, 1, metadata.Record{State: metadata.StateNotAcquired})
	if raw, _ := getMetadata(t, h, v1.ID, clientToken); raw != nil {
		t.Fatalf("v1 not acquired = %s", raw)
	}
	at := h.clock.Now()
	fmd.set(v1.AssetID, 1, metadata.Record{State: metadata.StateAvailable, Version: 1, Snapshot: snapshotOf("x"), LastSuccessAt: &at})
	if _, v := getMetadata(t, h, v1.ID, clientToken); v == nil || v.State != "available" || v.Snapshot.Tags[0] != "x" {
		t.Fatalf("v1 refreshed = %+v", v)
	}
	if raw, _ := getMetadata(t, h, p0.ID, clientToken); raw != nil {
		t.Fatalf("P0 = %s", raw)
	}
	hs, _ := storageHarness(t, newFakeStorage(), nil)
	j := storageJob(t, hs, "s")
	if raw, _ := getMetadata(t, hs, j.ID, clientToken); raw != nil {
		t.Fatalf("no metadata store = %s", raw)
	}
}

func TestRefreshMetadata(t *testing.T) {
	h, fst, fmd := metadataHarness(t, nil)
	j := uploadJob(t, h, p2Path, clientToken, "r1")
	path := "/v1/jobs/" + j.ID + "/metadata/refresh"
	key := func(k string) map[string]string { return map[string]string{"Idempotency-Key": k} }

	// Request checks.
	if rec := h.do("POST", path, clientToken, "", nil); rec.Code != http.StatusBadRequest || errCode(t, rec) != "idempotency_key_required" {
		t.Fatalf("no key = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", path, clientToken, `{}`, key("a")); rec.Code != http.StatusBadRequest || errCode(t, rec) != "unexpected_body" {
		t.Fatalf("body = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("POST", path, "", "", key("a")); rec.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d", rec.Code)
	}
	if rec := h.do("POST", path, client2Token, "", key("a")); rec.Code != http.StatusNotFound || errCode(t, rec) != "job_not_found" {
		t.Fatalf("other principal = %d %s", rec.Code, rec.Body)
	}
	// Not stored yet (no record, then uploading).
	if rec := h.do("POST", path, clientToken, "", key("a")); rec.Code != http.StatusConflict || errCode(t, rec) != "storage_not_stored" {
		t.Fatalf("no storage = %d %s", rec.Code, rec.Body)
	}
	fst.set(j.AssetID, 1, storage.Record{State: storage.StateUploading})
	if rec := h.do("POST", path, clientToken, "", key("a")); rec.Code != http.StatusConflict || errCode(t, rec) != "storage_not_stored" {
		t.Fatalf("uploading = %d %s", rec.Code, rec.Body)
	}
	// A P0 job has nothing to refresh.
	p0 := uploadJob(t, h, "/v1/uploads", clientToken, "p0")
	if rec := h.do("POST", "/v1/jobs/"+p0.ID+"/metadata/refresh", clientToken, "", key("a")); rec.Code != http.StatusConflict ||
		errCode(t, rec) != "not_a_storage_job" {
		t.Fatalf("P0 = %d %s", rec.Code, rec.Body)
	}
	if len(fmd.calls) != 0 {
		t.Fatalf("store called for refused requests: %v", fmd.calls)
	}

	// Stored: 202 with a refresh job for the same revision.
	fst.set(j.AssetID, 1, storage.Record{State: storage.StateStored, Provenance: storage.ProvenanceCreated})
	rec := h.do("POST", path, clientToken, "", key("a"))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("refresh = %d %s", rec.Code, rec.Body)
	}
	var rj jobSummary
	decode(t, rec, &rj)
	if rj.PlanVersion != jobs.P1MetadataRefreshPlanVersion || rj.Asset != (assetRef{ID: j.AssetID, Revision: 1}) ||
		rec.Header().Get("Location") != "/v1/jobs/"+rj.ID || rj.ID == j.ID {
		t.Fatalf("refresh job = %+v %v", rj, rec.Header())
	}
	if fmd.calls[0] != "client|false|"+j.AssetID+"|1|a|0s" {
		t.Fatalf("store call = %v", fmd.calls)
	}
	// Replay: same key, same job.
	rec = h.do("POST", path, clientToken, "", key("a"))
	var again jobSummary
	decode(t, rec, &again)
	if rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" || again.ID != rj.ID {
		t.Fatalf("replay = %d %s", rec.Code, rec.Body)
	}
	// The refresh job's snapshot carries the metadata object.
	if _, v := getMetadata(t, h, rj.ID, clientToken); v == nil || v.State != "not_acquired" {
		t.Fatalf("refresh job metadata = %+v", v)
	}
	// A refresh job is not itself refreshable.
	if rec := h.do("POST", "/v1/jobs/"+rj.ID+"/metadata/refresh", clientToken, "", key("b")); rec.Code != http.StatusConflict ||
		errCode(t, rec) != "not_a_storage_job" {
		t.Fatalf("refresh of refresh = %d %s", rec.Code, rec.Body)
	}

	// One active refresh per revision: the owner with a new key gets the
	// active job (200, not a replay); the admin likewise.
	for _, tok := range []string{clientToken, adminToken} {
		rec = h.do("POST", path, tok, "", key("c"))
		var cur jobSummary
		decode(t, rec, &cur)
		if rec.Code != http.StatusOK || cur.ID != rj.ID || rec.Header().Get("Idempotent-Replayed") != "" {
			t.Fatalf("active refresh (%s) = %d %s", tok[:4], rec.Code, rec.Body)
		}
	}
	// Once finished, an admin refresh is a new job owned by the admin;
	// while it runs the owner cannot see it: 409 in progress.
	h.store.setJob(rj.ID, func(x *jobs.Job) { x.State = jobs.StateSucceeded })
	rec = h.do("POST", path, adminToken, "", key("adm"))
	var aj jobSummary
	decode(t, rec, &aj)
	if rec.Code != http.StatusAccepted || aj.ID == rj.ID || h.store.jobs[aj.ID].Principal != "admin" {
		t.Fatalf("admin refresh = %d %s", rec.Code, rec.Body)
	}
	if fmd.calls[len(fmd.calls)-1] != "admin|true|"+j.AssetID+"|1|adm|0s" {
		t.Fatalf("admin store call = %v", fmd.calls)
	}
	if rec := h.do("POST", path, clientToken, "", key("d")); rec.Code != http.StatusConflict || errCode(t, rec) != "metadata_refresh_in_progress" {
		t.Fatalf("client during admin refresh = %d %s", rec.Code, rec.Body)
	}
	h.store.setJob(aj.ID, func(x *jobs.Job) { x.State = jobs.StateFailed })

	// The same key for another revision is a conflict.
	j2 := uploadJob(t, h, p1Path, clientToken, "r2")
	fst.set(j2.AssetID, 1, storage.Record{State: storage.StateStored, Provenance: storage.ProvenanceCreated})
	if rec := h.do("POST", "/v1/jobs/"+j2.ID+"/metadata/refresh", clientToken, "", key("a")); rec.Code != http.StatusConflict ||
		errCode(t, rec) != "idempotency_conflict" {
		t.Fatalf("key reuse = %d %s", rec.Code, rec.Body)
	}
	// A v1 job is refreshable too.
	if rec := h.do("POST", "/v1/jobs/"+j2.ID+"/metadata/refresh", clientToken, "", key("v1")); rec.Code != http.StatusAccepted {
		t.Fatalf("v1 refresh = %d %s", rec.Code, rec.Body)
	}

	// Store outcomes are mapped.
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{metadata.ErrNotStored, http.StatusConflict, "storage_not_stored"},
		{fmt.Errorf("%w: x", jobs.ErrInvalidTransition), http.StatusConflict, "storage_not_stored"},
		{fmt.Errorf("%w: x", jobs.ErrInputInvalidated), http.StatusUnprocessableEntity, "input_invalidated"},
		{fmt.Errorf("%w: x", jobs.ErrNotFound), http.StatusNotFound, "job_not_found"},
		{fmt.Errorf("%w: x", jobs.ErrConflict), http.StatusConflict, "idempotency_conflict"},
	} {
		fmd.mu.Lock()
		fmd.refreshErr = c.err
		fmd.mu.Unlock()
		if rec := h.do("POST", path, clientToken, "", key("e")); rec.Code != c.status || errCode(t, rec) != c.code {
			t.Fatalf("%v = %d %s", c.err, rec.Code, rec.Body)
		}
	}

	// Without the metadata store: 409 metadata_unavailable.
	hs, _ := storageHarness(t, newFakeStorage(), nil)
	sj := storageJob(t, hs, "s")
	if rec := hs.do("POST", "/v1/jobs/"+sj.ID+"/metadata/refresh", clientToken, "", key("a")); rec.Code != http.StatusConflict ||
		errCode(t, rec) != "metadata_unavailable" {
		t.Fatalf("no metadata store = %d %s", rec.Code, rec.Body)
	}
}

func TestMetadataEventPayload(t *testing.T) {
	in := json.RawMessage(`{"metadata_version":3,"digest":"` + strings.Repeat("ab", 32) + `","new_version":true,` +
		`"tags":["secret_tag"],"source":"https://example.invalid","tag_types":{"secret_tag":"artist"},` +
		`"post_id":42,"booru_instance":"main","code":"` + strings.Repeat("x", 200) + `","error_code":null,"reason":{"x":1}}`)
	client := string(metadataEventPayload(in, false, false))
	admin := string(metadataEventPayload(in, true, false))
	for _, out := range []string{client, admin} {
		for _, bad := range []string{"secret_tag", "example.invalid", "tag_types", `"code"`, `"reason"`} {
			if strings.Contains(out, bad) {
				t.Fatalf("payload leaks %s: %s", bad, out)
			}
		}
		for _, good := range []string{`"metadata_version":3`, `"new_version":true`, `"digest":"abab`, `"error_code":null`} {
			if !strings.Contains(out, good) {
				t.Fatalf("payload lacks %s: %s", good, out)
			}
		}
	}
	if strings.Contains(client, "post_id") || strings.Contains(client, "booru_instance") {
		t.Fatalf("client payload names the post: %s", client)
	}
	if !strings.Contains(admin, `"post_id":42`) || !strings.Contains(admin, `"booru_instance":"main"`) {
		t.Fatalf("admin payload lacks the post: %s", admin)
	}
	if got := string(metadataEventPayload(json.RawMessage(`[1]`), true, false)); got != string(omittedPayload) {
		t.Fatalf("non-object = %s", got)
	}
	// A non-admin whose binding was not created by its upload: no version,
	// digest or ordering either; state and codes remain.
	hidden := string(metadataEventPayload(json.RawMessage(`{"metadata_version":3,"previous_version":2,"version":3,`+
		`"new_version":true,"digest":"ab","observed_at":"2026-01-01T00:00:00Z","conflict_md5":"`+strings.Repeat("c", 32)+
		`","state":"available","error_code":"x","asset_revision":1}`), false, true))
	for _, bad := range []string{"version", "digest", "observed_at", "conflict_md5"} {
		if strings.Contains(hidden, bad) {
			t.Fatalf("hidden payload leaks %s: %s", bad, hidden)
		}
	}
	if !strings.Contains(hidden, `"state":"available"`) || !strings.Contains(hidden, `"error_code":"x"`) {
		t.Fatalf("hidden payload lost state: %s", hidden)
	}
}

// metadata.* events stream through the job stream reduced to versions,
// digests and codes; the post identity only for admins.
func TestMetadataEventsStream(t *testing.T) {
	h, fst, _ := metadataHarness(t, nil)
	j := uploadJob(t, h, p2Path, clientToken, "ev")
	payloads := []struct{ typ, data string }{
		{metadata.EventRefresh, `{"actor":"client","asset_revision":1}`},
		{metadata.EventAcquired, `{"metadata_version":1,"digest":"aa","new_version":true,"post_id":42,"tags":["t1"],"source":"s1"}`},
		{metadata.EventUnchanged, `{"metadata_version":1,"digest":"aa"}`},
		{metadata.EventConflict, `{"reported_md5":"` + strings.Repeat("c", 32) + `","code":"metadata_content_conflict"}`},
		{metadata.EventFailed, `{"code":"booru_unavailable"}`},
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
	// The owner's upload created the post: still no content in events.
	fst.set(j.AssetID, 1, storage.Record{State: storage.StateStored, Instance: "main", PostID: 42, Provenance: storage.ProvenanceCreated})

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
			if strings.Contains(f.data, "t1") || strings.Contains(f.data, `"source"`) || strings.Contains(f.data, `"tags"`) {
				t.Fatalf("%s leaks content: %s", p.typ, f.data)
			}
			if hasPost := strings.Contains(f.data, `"post_id"`) || strings.Contains(f.data, "reported_md5"); hasPost !=
				(tok == adminToken && (strings.Contains(p.data, "post_id") || strings.Contains(p.data, "reported_md5"))) {
				t.Fatalf("token %s, %s: %s", tok[:4], p.typ, f.data)
			}
		}
		if !strings.Contains(c.next().event, "end") {
			t.Fatal("no end frame")
		}
	}
}

// A non-admin stream of a revision bound to a post its upload did not
// create receives no snapshot version, digest or ordering in metadata
// events nor in the metadata step's step.succeeded; the admin does.
func TestMetadataEventsStreamDuplicateBinding(t *testing.T) {
	h, fst, _ := metadataHarness(t, nil)
	j := uploadJob(t, h, p2Path, clientToken, "evdup")
	payloads := []struct{ typ, data string }{
		{metadata.EventAcquired, `{"metadata_version":2,"previous_version":1,"digest":"aa","new_version":true,"post_id":42,"state":"available"}`},
		{metadata.EventUnchanged, `{"metadata_version":2,"digest":"aa","new_version":false,"superseded_observation":true,"state":"available"}`},
		{"step.succeeded", `{"step":"metadata","metadata_version":2,"new_version":false,"previous_version":1}`},
		// A storage event of the same stream: only post_id and provenance
		// go; its own digest-like keys are not metadata fields.
		{"storage.stored", `{"post_id":42,"provenance":"duplicate_existing","digest":"ff","observed_at":"2026-01-01T00:00:00Z","stored_sha256":"aa"}`},
		{metadata.EventConflict, `{"reported_md5":"` + strings.Repeat("c", 32) + `","conflict_md5":"` + strings.Repeat("c", 32) +
			`","state":"content_conflict","error_code":"metadata_content_conflict"}`},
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
	fst.set(j.AssetID, 1, storage.Record{State: storage.StateStored, Instance: "main", PostID: 42, Provenance: storage.ProvenanceDuplicate})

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
			if p.typ == "storage.stored" {
				keep := []string{`"digest":"ff"`, `"observed_at":"2026-01-01T00:00:00Z"`, `"stored_sha256":"aa"`}
				if tok == adminToken {
					keep = append(keep, `"post_id":42`)
				} else if strings.Contains(f.data, "post_id") || strings.Contains(f.data, "provenance") {
					t.Fatalf("client storage event names the post: %s", f.data)
				}
				for _, k := range keep {
					if !strings.Contains(f.data, k) {
						t.Fatalf("token %s: storage event lost %s: %s", tok[:4], k, f.data)
					}
				}
				continue
			}
			leaks := strings.Contains(f.data, "version") || strings.Contains(f.data, "digest") || strings.Contains(f.data, "superseded") ||
				strings.Contains(f.data, "conflict_md5") || strings.Contains(f.data, "post_id")
			if tok == clientToken && leaks {
				t.Fatalf("client %s leaks: %s", p.typ, f.data)
			}
			if tok == adminToken && !strings.Contains(f.data, "version") && !strings.Contains(f.data, "conflict_md5") {
				t.Fatalf("admin %s lacks versions: %s", p.typ, f.data)
			}
			if strings.Contains(p.data, `"state"`) && !strings.Contains(f.data, `"state"`) {
				t.Fatalf("%s lost its state: %s", p.typ, f.data)
			}
		}
		if !strings.Contains(c.next().event, "end") {
			t.Fatal("no end frame")
		}
	}
}
