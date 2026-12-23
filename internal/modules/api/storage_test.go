package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// fakeStorage is an in-memory StorageStore.
type fakeStorage struct {
	mu          sync.Mutex
	recs        map[string]storage.Record // by asset/revision
	readErr     error
	reconcileFn func(jobID, actor string) (jobs.Job, error)
	reconciles  []string        // jobID|actor
	discarded   map[string]bool // by asset/revision (StagingDiscarded)
}

func newFakeStorage() *fakeStorage { return &fakeStorage{recs: map[string]storage.Record{}} }

func (f *fakeStorage) set(assetID string, rev int, r storage.Record) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs[fmt.Sprintf("%s/%d", assetID, rev)] = r
}

func (f *fakeStorage) ForRevision(_ context.Context, assetID string, rev int) (storage.Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return storage.Record{}, f.readErr
	}
	r, ok := f.recs[fmt.Sprintf("%s/%d", assetID, rev)]
	if !ok {
		return storage.Record{}, fmt.Errorf("%w: storage", jobs.ErrNotFound)
	}
	return r, nil
}

func (f *fakeStorage) StagingDiscarded(_ context.Context, assetID string, rev int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return false, f.readErr
	}
	return f.discarded[fmt.Sprintf("%s/%d", assetID, rev)], nil
}

func (f *fakeStorage) ReconcileStorage(_ context.Context, jobID, actor string) (jobs.Job, error) {
	f.mu.Lock()
	f.reconciles = append(f.reconciles, jobID+"|"+actor)
	fn := f.reconcileFn
	f.mu.Unlock()
	if fn == nil {
		return jobs.Job{}, fmt.Errorf("%w: not reconcilable", jobs.ErrInvalidTransition)
	}
	return fn(jobID, actor)
}

// storageHarness is an upload harness with the storage store (nil
// storage: none) and png, jpeg and ppm allowed.
func storageHarness(t *testing.T, fst *fakeStorage, mut func(*Options)) (*harness, *fakeStaging) {
	t.Helper()
	fs := newFakeStaging(1 << 20)
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{}, tickers: make(chan *fakeTicker, 1)}
	opts := testOptions()
	opts.Uploads = UploadOptions{Enabled: true, MaxBytes: 4096, MaxPixels: 100,
		AllowedFormats: []media.Format{media.PNG, media.JPEG, media.PPM}}
	if mut != nil {
		mut(&opts)
	}
	st := Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store, Heartbeats: h.store,
		Uploads: h.store, Staging: fs}
	if fst != nil {
		st.Storage = fst
	}
	srv, err := New(st, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h, fs
}

// uploadTo posts body to target (path with query) with a Content-Length.
func (h *harness) uploadTo(target, token, key, ct string, body []byte) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest("POST", target, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", ct)
	rec := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(rec, req)
	return rec
}

const p1Path = "/v1/uploads?plan=" + jobs.P1StoragePlanVersion

func ppmBytes(w, h int) []byte {
	b := []byte(fmt.Sprintf("P6\n%d %d\n255\n", w, h))
	return append(b, make([]byte, 3*w*h)...)
}

func TestUploadStoragePlanAccepted(t *testing.T) {
	h, fs := storageHarness(t, newFakeStorage(), nil)
	img := pngBytes(t, 4, 3)
	rec := h.uploadTo(p1Path, clientToken, "p1-a", "image/png", img)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var resp uploadResponse
	decode(t, rec, &resp)
	sum := sha256.Sum256(img)
	if resp.Input != (uploadInput{SourceType: "staged_upload", SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(img)),
		Format: "png", Width: 4, Height: 3, Storage: "booru_pending", Permanent: false}) {
		t.Fatalf("input = %+v", resp.Input)
	}
	if resp.PlanVersion != jobs.P1StoragePlanVersion || rec.Header().Get("Location") != "/v1/jobs/"+resp.ID {
		t.Fatalf("response = %+v", resp)
	}
	j := h.store.jobs[resp.ID]
	a := h.store.assets[j.AssetID]
	if a.Content.SourceType != jobs.SourceStagedUpload || a.Content.SHA256 != sum || h.store.owners[j.AssetID] != "client" {
		t.Fatalf("asset = %+v owner %q", a, h.store.owners[j.AssetID])
	}
	steps := h.store.steps[resp.ID]
	if len(steps) != 1 || steps[0].Name != jobs.P1IngestionStep || steps[0].ProfileID != "" {
		t.Fatalf("steps = %+v", steps)
	}
	want, _ := jobs.P1StoragePlan().UploadHash(sum, int64(len(img)), "png")
	if j.RequestHash != want {
		t.Fatal("request hash is not the storage plan's upload hash")
	}
	if files, _, _, _ := fs.state(); files != 1 {
		t.Fatalf("files = %d", files)
	}
	var b strings.Builder
	if err := h.srv.metrics.write(&b, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "booeluo_api_storage_uploads_accepted_total 1\n") {
		t.Fatalf("metrics:\n%s", b.String())
	}
}

func TestUploadPlanSelection(t *testing.T) {
	img := pngBytes(t, 2, 2)
	cases := []struct {
		name, target, defPlan string
		status                int
		code, plan            string
	}{
		{"default P0", "/v1/uploads", "", http.StatusAccepted, "", jobs.P0PlanVersion},
		{"explicit P0", "/v1/uploads?plan=" + jobs.P0PlanVersion, "", http.StatusAccepted, "", jobs.P0PlanVersion},
		{"explicit P1", p1Path, "", http.StatusAccepted, "", jobs.P1StoragePlanVersion},
		{"default P1", "/v1/uploads", jobs.P1StoragePlanVersion, http.StatusAccepted, "", jobs.P1StoragePlanVersion},
		{"explicit P0 over default P1", "/v1/uploads?plan=" + jobs.P0PlanVersion, jobs.P1StoragePlanVersion, http.StatusAccepted, "", jobs.P0PlanVersion},
		{"unknown plan", "/v1/uploads?plan=p9-nope", "", http.StatusBadRequest, "unknown_plan", ""},
		{"empty plan", "/v1/uploads?plan=", "", http.StatusBadRequest, "unknown_plan", ""},
		{"repeated plan", "/v1/uploads?plan=" + jobs.P0PlanVersion + "&plan=" + jobs.P0PlanVersion, "", http.StatusBadRequest, "invalid_parameter", ""},
		{"rating not supported", p1Path + "&rating=s", "", http.StatusBadRequest, "unknown_parameter", ""},
		{"source not supported", p1Path + "&source=x", "", http.StatusBadRequest, "unknown_parameter", ""},
	}
	for _, c := range cases {
		h, fs := storageHarness(t, newFakeStorage(), func(o *Options) { o.Uploads.DefaultPlan = c.defPlan })
		rec := h.uploadTo(c.target, clientToken, "k", "image/png", img)
		if rec.Code != c.status {
			t.Fatalf("%s: %d %s", c.name, rec.Code, rec.Body)
		}
		if c.code != "" {
			if got := errCode(t, rec); got != c.code {
				t.Fatalf("%s: code %s", c.name, got)
			}
			if fs.begins != 0 {
				t.Fatalf("%s: staging used for a rejected plan", c.name)
			}
			continue
		}
		var resp uploadResponse
		decode(t, rec, &resp)
		if resp.PlanVersion != c.plan {
			t.Fatalf("%s: plan %s", c.name, resp.PlanVersion)
		}
	}
}

func TestUploadStoragePlanFormats(t *testing.T) {
	h, fs := storageHarness(t, newFakeStorage(), nil)
	// ppm is refused for the storage plan before anything is staged.
	rec := h.uploadTo(p1Path, clientToken, "f1", "image/x-portable-pixmap", ppmBytes(2, 2))
	if rec.Code != http.StatusUnsupportedMediaType || errCode(t, rec) != "unsupported_media_type" {
		t.Fatalf("ppm under P1 = %d %s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "image/png, image/jpeg") || strings.Contains(rec.Body.String(), "pixmap") {
		t.Fatalf("message = %s", rec.Body)
	}
	if fs.begins != 0 {
		t.Fatal("staging used")
	}
	// ppm bytes declared as png: content mismatch, as for P0.
	rec = h.uploadTo(p1Path, clientToken, "f2", "image/png", ppmBytes(2, 2))
	if rec.Code != http.StatusUnsupportedMediaType || errCode(t, rec) != "content_type_mismatch" {
		t.Fatalf("ppm as png = %d %s", rec.Code, rec.Body)
	}
	// P0 still accepts ppm.
	if rec = h.uploadTo("/v1/uploads", clientToken, "f3", "image/x-portable-pixmap", ppmBytes(2, 2)); rec.Code != http.StatusAccepted {
		t.Fatalf("ppm under P0 = %d %s", rec.Code, rec.Body)
	}
	// Storage plan without png/jpeg in allowed formats: unavailable.
	h2, _ := storageHarness(t, newFakeStorage(), func(o *Options) { o.Uploads.AllowedFormats = []media.Format{media.PPM} })
	rec = h2.uploadTo(p1Path, clientToken, "f4", "image/png", pngBytes(t, 1, 1))
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" {
		t.Fatalf("P1 without formats = %d %s", rec.Code, rec.Body)
	}
}

func TestUploadReplayAcrossPlans(t *testing.T) {
	h, fs := storageHarness(t, newFakeStorage(), nil)
	img := pngBytes(t, 3, 3)
	first := h.uploadTo(p1Path, clientToken, "same", "image/png", img)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first = %d %s", first.Code, first.Body)
	}
	var a uploadResponse
	decode(t, first, &a)
	// Same key, plan and bytes: replay with the storage input.
	rec := h.uploadTo(p1Path, clientToken, "same", "image/png", img)
	var b uploadResponse
	decode(t, rec, &b)
	if rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" || b.ID != a.ID || b.Input != a.Input {
		t.Fatalf("replay = %d %s", rec.Code, rec.Body)
	}
	// Same key and bytes under the P0 plan: conflict.
	rec = h.uploadTo("/v1/uploads", clientToken, "same", "image/png", img)
	if rec.Code != http.StatusConflict || errCode(t, rec) != "idempotency_conflict" {
		t.Fatalf("P0 with P1 key = %d %s", rec.Code, rec.Body)
	}
	// And the reverse: a P0 key reused for P1.
	if rec = h.uploadTo("/v1/uploads", clientToken, "p0key", "image/png", img); rec.Code != http.StatusAccepted {
		t.Fatalf("P0 = %d", rec.Code)
	}
	rec = h.uploadTo(p1Path, clientToken, "p0key", "image/png", img)
	if rec.Code != http.StatusConflict || errCode(t, rec) != "idempotency_conflict" {
		t.Fatalf("P1 with P0 key = %d %s", rec.Code, rec.Body)
	}
	if files, _, _, _ := fs.state(); files != 2 {
		t.Fatalf("files = %d (replays and conflicts must not store)", files)
	}
}

func TestUploadStoragePlanUnavailable(t *testing.T) {
	h, fs := storageHarness(t, nil, nil)
	rec := h.uploadTo(p1Path, clientToken, "k", "image/png", pngBytes(t, 1, 1))
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" || fs.begins != 0 {
		t.Fatalf("P1 without storage = %d %s", rec.Code, rec.Body)
	}
	opts := testOptions()
	opts.Uploads = UploadOptions{Enabled: true, MaxBytes: 4096, MaxPixels: 100, AllowedFormats: []media.Format{media.PNG},
		DefaultPlan: jobs.P1StoragePlanVersion}
	st := Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store, Heartbeats: h.store,
		Uploads: h.store, Staging: fs}
	if _, err := New(st, opts); err == nil {
		t.Fatal("default storage plan without a storage store accepted")
	}
	for _, bad := range []UploadOptions{
		{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG}, DefaultPlan: "p9"},
		{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{media.PPM}, DefaultPlan: jobs.P1StoragePlanVersion},
	} {
		if errs := bad.validate(); len(errs) == 0 {
			t.Errorf("options %+v accepted", bad)
		}
	}
}

// A failed commit of a storage upload checks the staged_upload source key
// before removing the file.
func TestUploadStorageFailedCommitDiscards(t *testing.T) {
	h, fs := storageHarness(t, newFakeStorage(), nil)
	h.store.stagedErr = errors.New("boom")
	rec := h.uploadTo(p1Path, clientToken, "k", "image/png", pngBytes(t, 1, 1))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("= %d %s", rec.Code, rec.Body)
	}
	if files, _, _, _ := fs.state(); files != 0 {
		t.Fatalf("files = %d", files)
	}
	// A registered staged_upload with that key is kept.
	h2, fs2 := storageHarness(t, newFakeStorage(), nil)
	h2.store.stagedErr = errors.New("boom")
	key := fmt.Sprintf("%02x/%032x.%s", 1, 1, "png") // the fake's first key
	key = key[:2] + "/" + key[:2] + key[5:]
	h2.store.assets["22222222-2222-4222-8222-222222222222"] = jobs.Asset{ID: "22222222-2222-4222-8222-222222222222",
		Content: jobs.AssetContent{SourceType: jobs.SourceStagedUpload, StorageRef: key}}
	h2.uploadTo(p1Path, clientToken, "k", "image/png", pngBytes(t, 1, 1))
	if files, _, _, _ := fs2.state(); files != 1 {
		t.Fatalf("registered staged_upload file removed (files = %d)", files)
	}
}

// storageJob uploads under the storage plan as client and returns the job.
func storageJob(t *testing.T, h *harness, key string) jobs.Job {
	t.Helper()
	rec := h.uploadTo(p1Path, clientToken, key, "image/png", pngBytes(t, 2, 2))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var resp uploadResponse
	decode(t, rec, &resp)
	return h.store.jobs[resp.ID]
}

func TestJobStorageView(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "s1")

	// No record yet: pending placeholder.
	rec := h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	var snap jobSnapshot
	decode(t, rec, &snap)
	if rec.Code != 200 || snap.Storage == nil || *snap.Storage != (storageView{State: "pending", Staging: "retained"}) {
		t.Fatalf("pending = %d %s", rec.Code, rec.Body)
	}
	// Still no record but the job is terminal (its ingestion never opened
	// the storage, nothing was sent): failed, not pending.
	for _, st := range []jobs.State{jobs.StateFailed, jobs.StateCanceled} {
		h.store.setJob(j.ID, func(x *jobs.Job) { x.State = st })
		rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
		snap = jobSnapshot{}
		decode(t, rec, &snap)
		if rec.Code != 200 || snap.Storage == nil || *snap.Storage != (storageView{State: "failed", Staging: "retained"}) {
			t.Fatalf("terminal %s without record = %d %s", st, rec.Code, rec.Body)
		}
	}

	up := sha256.Sum256([]byte("up"))
	stored := sha256.Sum256([]byte("stored"))
	verified := time.Date(2026, 12, 6, 12, 0, 0, 0, time.FixedZone("x", 3600))
	tr := true
	size := int64(10)
	fst.set(j.AssetID, j.AssetRevision, storage.Record{AssetID: j.AssetID, AssetRevision: 1, State: storage.StateStored,
		Instance: "main", PostID: 42, UploadSHA256: up, UploadSize: 12, MediaType: "image/png", StoredSHA256: &stored,
		StoredSize: &size, BooruMD5: "0123456789abcdef0123456789abcdef", Transformed: &tr, Provenance: storage.ProvenanceDuplicate,
		UnresolvedReason: "ignored when stored", StagingReleased: true, VerifiedAt: &verified})
	h.store.setJob(j.ID, func(x *jobs.Job) { x.State = jobs.StateSucceeded })
	h.store.mu.Lock()
	h.store.steps[j.ID][0].State = jobs.StateSucceeded
	h.store.mu.Unlock()

	for _, tok := range []string{clientToken, adminToken} {
		rec = h.do("GET", "/v1/jobs/"+j.ID, tok, "", nil)
		snap = jobSnapshot{}
		decode(t, rec, &snap)
		s := snap.Storage
		if rec.Code != 200 || s == nil || s.State != "stored" || *s.BooruInstance != "main" ||
			*s.UploadSHA256 != hex.EncodeToString(up[:]) || *s.StoredSHA256 != hex.EncodeToString(stored[:]) ||
			*s.BooruMD5 != "0123456789abcdef0123456789abcdef" || !*s.Transformed ||
			*s.VerifiedAt != "2026-12-06T11:00:00Z" || s.Staging != "released" || s.UnresolvedReason != nil {
			t.Fatalf("stored view = %d %s", rec.Code, rec.Body)
		}
		// A duplicate_existing binding names a post an earlier upload
		// (possibly another principal's) created: only an admin sees the
		// post ID and the provenance; the owner sees the state.
		if tok == adminToken {
			if s.PostID == nil || *s.PostID != 42 || s.Provenance == nil || *s.Provenance != "duplicate_existing" {
				t.Fatalf("admin view = %s", rec.Body)
			}
		} else if s.PostID != nil || s.Provenance != nil {
			t.Fatalf("owner view reveals the duplicate's post: %s", rec.Body)
		}
		// Storage jobs produce no embedding: result is never available.
		if snap.Result.Available || len(snap.Result.Embeddings) != 0 {
			t.Fatalf("result = %+v", snap.Result)
		}
		// No path, URL or reference of the staged file.
		a := h.store.assets[j.AssetID]
		if strings.Contains(rec.Body.String(), a.Content.StorageRef) || strings.Contains(rec.Body.String(), "http") {
			t.Fatalf("storage view leaks a path or URL: %s", rec.Body)
		}
	}
	// A post the owner's own upload created is shown to the owner.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored, Instance: "main", PostID: 43,
		UploadSHA256: up, StoredSHA256: &up, StoredSize: &size, Provenance: storage.ProvenanceCreated, VerifiedAt: &verified})
	rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if s := snap.Storage; s == nil || s.PostID == nil || *s.PostID != 43 || s.Provenance == nil || *s.Provenance != "created" {
		t.Fatalf("created view = %s", rec.Body)
	}
	// A reconciled binding (found by lookup or a re-send answered 423) may
	// also name another principal's post: hidden from the owner, shown to
	// an admin.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored, Instance: "main", PostID: 44,
		UploadSHA256: up, StoredSHA256: &up, StoredSize: &size, Provenance: storage.ProvenanceReconciled, VerifiedAt: &verified})
	rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if s := snap.Storage; s == nil || s.State != "stored" || s.PostID != nil || s.Provenance != nil {
		t.Fatalf("owner view reveals a reconciled post: %s", rec.Body)
	}
	rec = h.do("GET", "/v1/jobs/"+j.ID, adminToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if s := snap.Storage; s == nil || s.PostID == nil || *s.PostID != 44 || *s.Provenance != "reconciled" {
		t.Fatalf("admin reconciled view = %s", rec.Body)
	}
	// Another client: 404 like an unknown job.
	if rec = h.do("GET", "/v1/jobs/"+j.ID, client2Token, "", nil); rec.Code != 404 || errCode(t, rec) != "job_not_found" ||
		strings.Contains(rec.Body.String(), "storage") {
		t.Fatalf("other client = %d %s", rec.Code, rec.Body)
	}

	// Unresolved: reason shown, staging retained.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateUnresolved, Instance: "main", UploadSHA256: up,
		UnresolvedReason: "contradictory evidence"})
	rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil)
	snap = jobSnapshot{}
	decode(t, rec, &snap)
	if s := snap.Storage; s == nil || s.State != "unresolved" || s.UnresolvedReason == nil || *s.UnresolvedReason != "contradictory evidence" ||
		s.PostID != nil || s.StoredSHA256 != nil || s.Transformed != nil || s.Staging != "retained" {
		t.Fatalf("unresolved = %s", rec.Body)
	}

	// A read failure is a safe error.
	fst.readErr = fmt.Errorf("%w: down", jobs.ErrRetryable)
	if rec = h.do("GET", "/v1/jobs/"+j.ID, clientToken, "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("read error = %d %s", rec.Code, rec.Body)
	}
}

// P0 jobs without a storage record have no storage key at all (the P0
// snapshot is unchanged).
func TestJobStorageAbsentForP0(t *testing.T) {
	for _, fst := range []*fakeStorage{nil, newFakeStorage()} {
		h, _ := storageHarness(t, fst, nil)
		id := h.create(clientToken, "p0")
		rec := h.do("GET", "/v1/jobs/"+id, clientToken, "", nil)
		var raw map[string]json.RawMessage
		decode(t, rec, &raw)
		if _, ok := raw["storage"]; ok || rec.Code != 200 {
			t.Fatalf("P0 snapshot = %d %s", rec.Code, rec.Body)
		}
	}
	// Without the storage store, a storage-plan job has no storage object
	// either (and none can be created through this server).
	h, _ := storageHarness(t, nil, nil)
	if v, _, err := h.srv.jobStorage(context.Background(), jobs.Job{PlanVersion: jobs.P1StoragePlanVersion}, &principal{name: "client"}); v != nil || err != nil {
		t.Fatalf("jobStorage = %v %v", v, err)
	}
}

func TestReconcileStorage(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "r1")
	p0 := h.create(clientToken, "p0")
	path := "/v1/jobs/" + j.ID + "/storage/reconcile"
	ack := `{"acknowledge_duplicate_risk":true}`

	cases := []struct {
		name, path, token, body string
		status                  int
		code                    string
	}{
		{"no token", path, "", ack, 401, "unauthorized"},
		{"client", path, clientToken, ack, 403, "forbidden"},
		{"no body", path, adminToken, "", 415, "unsupported_media_type"},
		{"no ack", path, adminToken, `{}`, 400, "acknowledgement_required"},
		{"ack false", path, adminToken, `{"acknowledge_duplicate_risk":false}`, 400, "acknowledgement_required"},
		{"ack wrong type", path, adminToken, `{"acknowledge_duplicate_risk":"yes"}`, 400, "invalid_json"},
		{"unknown field", path, adminToken, `{"acknowledge_duplicate_risk":true,"force":true}`, 400, "unknown_field"},
		{"unknown job", "/v1/jobs/99999999-9999-4999-8999-999999999999/storage/reconcile", adminToken, ack, 404, "job_not_found"},
		{"malformed id", "/v1/jobs/nope/storage/reconcile", adminToken, ack, 404, "job_not_found"},
		{"P0 job", "/v1/jobs/" + p0 + "/storage/reconcile", adminToken, ack, 409, "not_a_storage_job"},
		{"store refuses", path, adminToken, ack, 409, "reconcile_not_applicable"},
	}
	for _, c := range cases {
		rec := h.do("POST", c.path, c.token, c.body, nil)
		if rec.Code != c.status || errCode(t, rec) != c.code {
			t.Fatalf("%s: %d %s", c.name, rec.Code, rec.Body)
		}
	}
	if len(fst.reconciles) != 1 {
		t.Fatalf("store called %d times; only the applicable request may reach it", len(fst.reconciles))
	}

	// Already stored: refused before the store is called.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored})
	if rec := h.do("POST", path, adminToken, ack, nil); rec.Code != 409 || errCode(t, rec) != "storage_already_stored" {
		t.Fatalf("stored = %d %s", rec.Code, rec.Body)
	}
	if len(fst.reconciles) != 1 {
		t.Fatal("store called for a stored job")
	}

	// Store error mapping.
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateUnresolved})
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{jobs.ErrNotFound, 404, "job_not_found"},
		{jobs.ErrInvalidTransition, 409, "reconcile_not_applicable"},
		{jobs.ErrInputInvalidated, 422, "input_invalidated"},
		{jobs.ErrConflict, 409, "reconcile_not_applicable"},
		{jobs.ErrCanceled, 409, "job_canceled"},
		{errors.New("db down"), 500, "internal_error"},
	} {
		fst.reconcileFn = func(string, string) (jobs.Job, error) { return jobs.Job{}, fmt.Errorf("x: %w", c.err) }
		if rec := h.do("POST", path, adminToken, ack, nil); rec.Code != c.status || errCode(t, rec) != c.code {
			t.Fatalf("%v: %d %s", c.err, rec.Code, rec.Body)
		}
	}

	// Accepted: 202 with the job summary; the actor is the admin.
	fst.reconciles = nil
	fst.reconcileFn = func(id, _ string) (jobs.Job, error) {
		x := h.store.jobs[id]
		x.State = jobs.StateQueued
		return x, nil
	}
	rec := h.do("POST", path, adminToken, ack, nil)
	var s jobSummary
	decode(t, rec, &s)
	if rec.Code != http.StatusAccepted || s.ID != j.ID || s.State != "queued" || len(fst.reconciles) != 1 || fst.reconciles[0] != j.ID+"|admin" {
		t.Fatalf("reconcile = %d %s %v", rec.Code, rec.Body, fst.reconciles)
	}

	// Without a storage store the endpoint is unavailable.
	h2, _ := storageHarness(t, nil, nil)
	id := h2.create(clientToken, "x")
	if rec := h2.do("POST", "/v1/jobs/"+id+"/storage/reconcile", adminToken, ack, nil); rec.Code != 409 || errCode(t, rec) != "storage_unavailable" {
		t.Fatalf("no storage = %d %s", rec.Code, rec.Body)
	}
	if rec := h2.do("GET", "/v1/jobs/"+id+"/storage/reconcile", adminToken, "", nil); rec.Code != 405 {
		t.Fatalf("GET reconcile = %d", rec.Code)
	}
}

func TestRetryRequiresReconcile(t *testing.T) {
	h, _ := storageHarness(t, newFakeStorage(), nil)
	j := storageJob(t, h, "rt")
	h.store.retryFn = func(string) (jobs.Job, error) {
		return jobs.Job{}, fmt.Errorf("retry: %w (%w)", storage.ErrReconcileRequired, jobs.ErrInvalidTransition)
	}
	rec := h.do("POST", "/v1/jobs/"+j.ID+"/retry", clientToken, "", nil)
	if rec.Code != http.StatusConflict || errCode(t, rec) != "reconcile_required" ||
		!strings.Contains(rec.Body.String(), "/storage/reconcile") {
		t.Fatalf("retry = %d %s", rec.Code, rec.Body)
	}
	// Invisible to another client: 404 before the store is asked.
	if rec = h.do("POST", "/v1/jobs/"+j.ID+"/retry", client2Token, "", nil); rec.Code != 404 {
		t.Fatalf("other client retry = %d", rec.Code)
	}
}

// The idempotency hash of POST /v1/jobs follows the job's own plan.
func TestRequestHashUsesJobPlan(t *testing.T) {
	p0, err := requestHash(jobs.P0PlanVersion, assetID, 1)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := requestHash(jobs.P1StoragePlanVersion, assetID, 1)
	if err != nil || p0 == p1 {
		t.Fatalf("hashes not plan-specific: %v", err)
	}
	if _, err := requestHash("p9-unknown", assetID, 1); err == nil {
		t.Fatal("unknown plan hashed")
	}
	h := newHarness(t, nil)
	id := h.create(clientToken, "k")
	h.store.setJob(id, func(j *jobs.Job) { j.PlanVersion = "p9-unknown" })
	rec := h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": "k"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("replay against an unknown plan = %d %s", rec.Code, rec.Body)
	}
}

func TestStorageEventsStream(t *testing.T) {
	fs := newFakeStorage()
	h, _ := storageHarness(t, fs, nil)
	j := storageJob(t, h, "ev")
	// The owner's own upload created the post, so the owner sees it.
	fs.set(j.AssetID, j.AssetRevision, storage.Record{AssetID: j.AssetID, AssetRevision: j.AssetRevision,
		State: storage.StateStored, PostID: 42, Provenance: storage.ProvenanceCreated})
	big := `{"x":"` + strings.Repeat("a", maxEventDataBytes) + `"}`
	payloads := []struct{ typ, data string }{
		{storage.EventUploading, `{"send_count": 1}`},
		{storage.EventUncertain, `{"code":"booru_uncertain"}`},
		{storage.EventStored, `{"post_id":42,"booru_instance":"main"}`},
		{storage.EventTransformed, `{"transformed":true}`},
		{storage.EventReleased, big},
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
	x.State = jobs.StateSucceeded
	h.store.jobs[j.ID] = x
	h.store.mu.Unlock()

	srv := h.server(nil)
	c := h.openStream(srv, clientToken, "/v1/jobs/"+j.ID+"/events", nil)
	if c.resp.StatusCode != 200 {
		t.Fatalf("stream = %d", c.resp.StatusCode)
	}
	if f := c.next(); f.retry == "" {
		t.Fatalf("first frame %+v", f)
	}
	c.expectEvents(1)
	for i, p := range payloads {
		f := c.next()
		var d eventData
		if err := json.Unmarshal([]byte(f.data), &d); err != nil || f.event != p.typ || d.Seq != int64(i+2) {
			t.Fatalf("frame %+v: %v", f, err)
		}
		if p.typ == storage.EventReleased {
			if string(d.Data) != string(omittedPayload) {
				t.Fatalf("oversized payload streamed: %d bytes", len(d.Data))
			}
		} else if strings.Contains(f.data, "\n") || !strings.Contains(f.data, strings.ReplaceAll(p.data, " ", "")) {
			t.Fatalf("payload %s not compacted into %s", p.data, f.data)
		}
	}
	if f := c.next(); f.event != "end" {
		t.Fatalf("end frame %+v", f)
	}
}

// A non-admin stream of a storage job bound as duplicate_existing never
// carries the post ID (nor the duplicate provenance); an admin's does.
func TestStorageEventsHideDuplicatePost(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "evdup")
	payloads := []struct{ typ, data string }{
		{"storage.uploaded", `{"post_id":42,"provenance":"duplicate_existing","send_count":1}`},
		{storage.EventStored, `{"post_id":42,"provenance":"duplicate_existing","booru_instance":"main"}`},
		{"step.succeeded", `{"post_id":42,"step":"ingestion"}`},
		{storage.EventUncertain, `{"code":"booru_uncertain"}`},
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
	x.State = jobs.StateSucceeded
	h.store.jobs[j.ID] = x
	h.store.mu.Unlock()
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateStored, Instance: "main", PostID: 42,
		Provenance: storage.ProvenanceDuplicate})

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
			hasPost := strings.Contains(f.data, `"post_id"`) || strings.Contains(f.data, "duplicate_existing")
			wantPost := tok == adminToken && strings.Contains(p.data, "post_id")
			if hasPost != wantPost {
				t.Fatalf("token %s, %s: %s", tok[:4], p.typ, f.data)
			}
			if p.typ == storage.EventStored && !strings.Contains(f.data, `"booru_instance":"main"`) {
				t.Fatalf("redaction dropped other fields: %s", f.data)
			}
		}
		if f := c.next(); f.event != "end" {
			t.Fatalf("end frame %+v", f)
		}
	}

	// An event recording duplicate_existing is redacted even when the
	// record no longer shows the provenance (e.g. unresolved afterwards).
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateUnresolved, Instance: "main"})
	c := h.openStream(srv, clientToken, "/v1/jobs/"+j.ID+"/events", nil)
	c.next()
	c.expectEvents(1)
	if f := c.next(); strings.Contains(f.data, "post_id") {
		t.Fatalf("uploaded event leaks the post: %s", f.data)
	}
}

// Before the binding is committed the record has no provenance: an event
// recording created is shown to the owner (its own upload created the
// post); one recording duplicate_existing stays hidden.
func TestStorageEventsUnboundRecord(t *testing.T) {
	fst := newFakeStorage()
	h, _ := storageHarness(t, fst, nil)
	j := storageJob(t, h, "evunbound")
	payloads := []struct{ typ, data string }{
		{"storage.uploaded", `{"post_id":7,"provenance":"created","send_count":1}`},
		{"storage.uploaded", `{"post_id":8,"provenance":"duplicate_existing","send_count":2}`},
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
	x.State = jobs.StateSucceeded
	h.store.jobs[j.ID] = x
	h.store.mu.Unlock()
	fst.set(j.AssetID, j.AssetRevision, storage.Record{State: storage.StateVerificationPending, Instance: "main"})

	c := h.openStream(h.server(nil), clientToken, "/v1/jobs/"+j.ID+"/events", nil)
	c.next()
	c.expectEvents(1)
	if f := c.next(); !strings.Contains(f.data, `"post_id":7`) {
		t.Fatalf("own created post hidden: %s", f.data)
	}
	if f := c.next(); strings.Contains(f.data, "post_id") || strings.Contains(f.data, "duplicate_existing") {
		t.Fatalf("duplicate post leaked: %s", f.data)
	}
}

// POST /v1/jobs creates P0 jobs only: binding an input uploaded for
// permanent storage (staged_upload) is refused with a clear code.
func TestCreateJobRefusesStagedUpload(t *testing.T) {
	h, _ := storageHarness(t, newFakeStorage(), nil)
	j := storageJob(t, h, "src")
	body := `{"asset_id":"` + j.AssetID + `","asset_revision":1}`
	for _, tok := range []string{clientToken, adminToken} {
		rec := h.do("POST", "/v1/jobs", tok, body, map[string]string{"Idempotency-Key": "p0-on-upload-" + tok[:4]})
		if rec.Code != http.StatusUnprocessableEntity || errCode(t, rec) != "plan_source_mismatch" {
			t.Fatalf("P0 job on staged_upload = %d %s", rec.Code, rec.Body)
		}
	}
	// Another client still sees an unknown asset (nothing revealed).
	rec := h.do("POST", "/v1/jobs", client2Token, body, map[string]string{"Idempotency-Key": "p0-other"})
	if rec.Code != http.StatusUnprocessableEntity || errCode(t, rec) != "asset_not_found" {
		t.Fatalf("other client = %d %s", rec.Code, rec.Body)
	}
}
