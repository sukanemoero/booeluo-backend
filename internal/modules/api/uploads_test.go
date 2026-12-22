package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

// fakeStaging is an in-memory staging storage with quota accounting and
// injectable faults. files holds committed files, temps open uploads.
type fakeStaging struct {
	mu        sync.Mutex
	quota     int64
	used      int64
	reserved  int64
	n         int
	files     map[string][]byte
	temps     int
	writeErr  error
	commitErr error
	removeErr error
	begins    int
}

func newFakeStaging(quota int64) *fakeStaging {
	return &fakeStaging{quota: quota, files: map[string][]byte{}}
}

func (s *fakeStaging) Begin(reserve int64) (staged.Upload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.begins++
	if s.used+s.reserved+reserve > s.quota {
		return nil, fmt.Errorf("fake: %w", jobs.ErrStagingQuotaExceeded)
	}
	s.reserved += reserve
	s.temps++
	return &fakeUpload{s: s, reserve: reserve}, nil
}

func (s *fakeStaging) Remove(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.removeErr != nil {
		return false, s.removeErr
	}
	b, ok := s.files[key]
	if !ok {
		return false, nil
	}
	delete(s.files, key)
	s.used -= int64(len(b))
	return true, nil
}

func (s *fakeStaging) state() (files, temps int, used, reserved int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.files), s.temps, s.used, s.reserved
}

type fakeUpload struct {
	s       *fakeStaging
	reserve int64
	buf     bytes.Buffer
	done    bool
}

func (u *fakeUpload) Write(p []byte) (int, error) {
	u.s.mu.Lock()
	err := u.s.writeErr
	u.s.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if int64(u.buf.Len()+len(p)) > u.reserve {
		return 0, errors.New("fake: reservation exceeded")
	}
	return u.buf.Write(p)
}

func (u *fakeUpload) Commit(ext string) (string, error) {
	s := u.s
	s.mu.Lock()
	err := s.commitErr
	s.mu.Unlock()
	if err != nil {
		u.Abort()
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u.done = true
	s.n++
	key := fmt.Sprintf("%02x/%032x.%s", s.n%256, s.n, ext)
	key = key[:2] + "/" + key[:2] + key[5:]
	s.files[key] = append([]byte(nil), u.buf.Bytes()...)
	s.used += int64(u.buf.Len())
	s.reserved -= u.reserve
	s.temps--
	return key, nil
}

func (u *fakeUpload) Abort() {
	if u.done {
		return
	}
	u.done = true
	u.s.mu.Lock()
	u.s.reserved -= u.reserve
	u.s.temps--
	u.s.mu.Unlock()
}

// CreateStaged mimics postgres.JobStore.CreateStaged: a new asset and the
// job in one step, rolled back on replay, conflict or error.
func (f *fakeStore) CreateStaged(ctx context.Context, c jobs.AssetContent, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
	return f.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, build)
}

// stagedUsageLocked sums the active staged assets owned by principal.
func (f *fakeStore) stagedUsageLocked(principal string) jobs.StagingUsage {
	var u jobs.StagingUsage
	for id, a := range f.assets {
		if a.Content.SourceType.Staged() && a.Lifecycle == jobs.AssetActive && f.owners[id] == principal {
			u.Bytes += a.Content.Size
			u.Files++
		}
	}
	return u
}

// StagedUsage mimics postgres.JobStore.StagedUsage.
func (f *fakeStore) StagedUsage(_ context.Context, principal string) (jobs.StagingUsage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.usageErr != nil {
		return jobs.StagingUsage{}, f.usageErr
	}
	return f.stagedUsageLocked(principal), nil
}

// CreateStagedWithin mimics postgres.JobStore.CreateStagedWithin (the
// quota is checked after the replay check).
func (f *fakeStore) CreateStagedWithin(ctx context.Context, c jobs.AssetContent, q jobs.StagingQuota, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
	f.mu.Lock()
	if f.stagedErr != nil {
		f.mu.Unlock()
		return jobs.Job{}, false, f.stagedErr
	}
	if !q.Unlimited() {
		f.mu.Unlock()
		nj, err := build("probe", 1)
		if err != nil {
			return jobs.Job{}, false, err
		}
		f.mu.Lock()
		_, replay := f.keys[nj.Principal+"|"+nj.Scope+"|"+nj.IdempotencyKey]
		if !replay && !q.Admits(f.stagedUsageLocked(nj.Principal), c.Size) {
			f.mu.Unlock()
			return jobs.Job{}, false, fmt.Errorf("%w: fake", jobs.ErrStagingPrincipalQuotaExceeded)
		}
	}
	id := f.newID()
	f.assets[id] = jobs.Asset{ID: id, Lifecycle: jobs.AssetActive, Generation: 1, Revision: 1,
		RevisionLifecycle: jobs.RevisionActive, Content: c}
	f.mu.Unlock()
	nj, err := build(id, 1)
	var job jobs.Job
	created := false
	if err == nil {
		f.mu.Lock()
		f.owners[id] = nj.Principal
		f.mu.Unlock()
		job, created, err = f.Create(ctx, nj)
	}
	if err != nil || !created {
		f.mu.Lock()
		delete(f.assets, id)
		delete(f.owners, id)
		f.mu.Unlock()
	}
	return job, created, err
}

func pngBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewGray(image.Rect(0, 0, w, h))); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func uploadHarness(t *testing.T, quota int64, mut func(*Options)) (*harness, *fakeStaging) {
	t.Helper()
	fs := newFakeStaging(quota)
	h := &harness{t: t, store: newFakeStore(), clock: &fakeClock{}, tickers: make(chan *fakeTicker, 1)}
	opts := testOptions()
	opts.Uploads = UploadOptions{Enabled: true, MaxBytes: 4096, MaxPixels: 100, AllowedFormats: []media.Format{media.PNG, media.PPM}}
	if mut != nil {
		mut(&opts)
	}
	srv, err := New(Stores{Jobs: h.store, Assets: h.store, Results: h.store, Status: h.store, Readiness: h.store, Heartbeats: h.store,
		Uploads: h.store, Staging: fs}, opts)
	if err != nil {
		t.Fatal(err)
	}
	h.srv = srv
	return h, fs
}

func (h *harness) upload(token, key, ct string, body []byte, chunked bool) *httptest.ResponseRecorder {
	h.t.Helper()
	var rd io.Reader = bytes.NewReader(body)
	if chunked {
		rd = io.MultiReader(bytes.NewReader(body)) // hides the length
	}
	req := httptest.NewRequest("POST", "/v1/uploads", rd)
	if chunked {
		req.ContentLength = -1
	}
	if body == nil {
		req.ContentLength = 0
		req.Body = http.NoBody
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	rec := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestUploadAccepted(t *testing.T) {
	h, fs := uploadHarness(t, 1<<20, nil)
	img := pngBytes(t, 4, 3)
	rec := h.upload(clientToken, "u-1", "image/png", img, false)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var resp uploadResponse
	decode(t, rec, &resp)
	sum := sha256.Sum256(img)
	if resp.Input != (uploadInput{SourceType: "staged_mock", SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(img)),
		Format: "png", Width: 4, Height: 3, Storage: "mock_staging", Permanent: false}) {
		t.Fatalf("input = %+v", resp.Input)
	}
	if rec.Header().Get("Location") != "/v1/jobs/"+resp.ID || resp.State != "pending" || resp.PlanVersion != jobs.P0PlanVersion {
		t.Fatalf("response = %+v %v", resp, rec.Header())
	}
	files, temps, used, reserved := fs.state()
	if files != 1 || temps != 0 || used != int64(len(img)) || reserved != 0 {
		t.Fatalf("staging = %d files %d temps used %d reserved %d", files, temps, used, reserved)
	}
	j := h.store.jobs[resp.ID]
	a := h.store.assets[j.AssetID]
	if a.Content.SourceType != jobs.SourceStagedMock || a.Content.SHA256 != sum || a.Content.Size != int64(len(img)) ||
		fs.files[a.Content.StorageRef] == nil || j.Scope != ScopeUpload || j.Principal != "client" {
		t.Fatalf("asset %+v job %+v", a, j)
	}
	want, _ := jobs.P0EmbeddingPlan().UploadHash(sum, int64(len(img)), "png")
	if j.RequestHash != want {
		t.Fatal("job request hash is not the upload identity")
	}

	// Replay: same job, 200, nothing written (not even a temporary file,
	// so a replay succeeds with the quota exhausted).
	begins := fs.begins
	fs.quota = 0
	rec = h.upload(clientToken, "u-1", "image/png", img, false)
	var again uploadResponse
	decode(t, rec, &again)
	if rec.Code != 200 || again.ID != resp.ID || rec.Header().Get("Idempotent-Replayed") != "true" || again.Input != resp.Input {
		t.Fatalf("replay = %d %s", rec.Code, rec.Body)
	}
	// Conflict: different content under the same key.
	rec = h.upload(clientToken, "u-1", "image/png", pngBytes(t, 5, 3), false)
	if rec.Code != 409 || errCode(t, rec) != "idempotency_conflict" {
		t.Fatalf("conflict = %d %s", rec.Code, rec.Body)
	}
	if fs.begins != begins {
		t.Fatal("replay or conflict started a staged file")
	}
	fs.quota = 1 << 20
	// The same key of another principal is independent; the same content
	// under a new key is a new job and a new file.
	if rec := h.upload(client2Token, "u-1", "image/png", img, false); rec.Code != 202 {
		t.Fatalf("other principal = %d %s", rec.Code, rec.Body)
	}
	if rec := h.upload(clientToken, "u-2", "image/png", img, false); rec.Code != 202 {
		t.Fatalf("new key = %d %s", rec.Code, rec.Body)
	}
	if files, temps, _, reserved := fs.state(); files != 3 || temps != 0 || reserved != 0 {
		t.Fatalf("staging = %d files %d temps %d reserved", files, temps, reserved)
	}
	// A fixture job request with the same key is a different scope.
	if rec := h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`,
		map[string]string{"Idempotency-Key": "u-1"}); rec.Code != 202 {
		t.Fatalf("jobs scope = %d %s", rec.Code, rec.Body)
	}
	m := h.do("GET", "/metrics", adminToken, "", nil).Body.String()
	for _, line := range []string{"booeluo_api_uploads_accepted_total 3", `booeluo_api_uploads_rejected_total{reason="idempotency_conflict"} 1`} {
		if !strings.Contains(m, line+"\n") {
			t.Errorf("metrics lack %q", line)
		}
	}
}

func TestUploadRejections(t *testing.T) {
	ppm := []byte("P6 2 2 255\n" + strings.Repeat("x", 12))
	big := pngBytes(t, 11, 10) // 110 pixels > 100
	cases := []struct {
		name, key, ct string
		body          []byte
		chunked       bool
		mut           func(*Options)
		want          int
		code          string
	}{
		{"missing key", "", "image/png", pngBytes(t, 1, 1), false, nil, 400, "idempotency_key_required"},
		{"bad key", "a b", "image/png", pngBytes(t, 1, 1), false, nil, 400, "invalid_idempotency_key"},
		{"no content type", "k", "", pngBytes(t, 1, 1), false, nil, 415, "unsupported_media_type"},
		{"json", "k", "application/json", []byte(`{}`), false, nil, 415, "unsupported_media_type"},
		{"format not allowed", "k", "image/jpeg", []byte{0xff, 0xd8, 0xff, 0xe0}, false, nil, 415, "unsupported_media_type"},
		{"type mismatch", "k", "image/png", ppm, false, nil, 415, "content_type_mismatch"},
		{"unknown content", "k", "image/png", []byte("GIF89a......"), false, nil, 415, "unsupported_image_format"},
		{"truncated header", "k", "image/png", pngBytes(t, 1, 1)[:20], false, nil, 422, "invalid_image"},
		{"too many pixels", "k", "image/png", big, false, nil, 422, "too_many_pixels"},
		{"ppm dimensions wrapping int64", "k", "image/x-portable-pixmap", []byte("P6 4294967296 4294967296 255\nxxxx"), false, nil, 422, "invalid_image"},
		{"ppm huge but bounded dimensions", "k", "image/x-portable-pixmap", []byte("P6 2147483647 2147483647 255\nxxxx"), false, nil, 422, "too_many_pixels"},
		{"empty", "k", "image/png", nil, false, nil, 400, "empty_body"},
		{"chunked", "k", "image/png", pngBytes(t, 1, 1), true, nil, 411, "length_required"},
		{"declared too large", "k", "image/x-portable-pixmap", append(ppm, make([]byte, 4096)...), false, nil, 413, "upload_too_large"},
		{"chunked too large", "k", "image/x-portable-pixmap", append(ppm, make([]byte, 4096)...), true, nil, 411, "length_required"},
		{"disabled", "k", "image/png", pngBytes(t, 1, 1), false, func(o *Options) { o.Uploads = UploadOptions{} }, 404, "uploads_disabled"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, fs := uploadHarness(t, 1<<20, c.mut)
			rec := h.upload(clientToken, c.key, c.ct, c.body, c.chunked)
			if rec.Code != c.want || errCode(t, rec) != c.code {
				t.Fatalf("= %d %s, want %d %s", rec.Code, rec.Body, c.want, c.code)
			}
			files, temps, used, reserved := fs.state()
			if files != 0 || temps != 0 || used != 0 || reserved != 0 {
				t.Fatalf("staging left %d files %d temps (used %d reserved %d)", files, temps, used, reserved)
			}
			if len(h.store.jobs) != 0 || len(h.store.assets) != 1 {
				t.Fatalf("durable state changed: %d jobs %d assets", len(h.store.jobs), len(h.store.assets))
			}
			if c.code == "content_type_mismatch" || c.code == "invalid_image" || c.code == "too_many_pixels" || c.code == "unsupported_image_format" {
				if fs.begins != 0 {
					t.Fatal("a file was created for a rejected header")
				}
			}
		})
	}
	// Authentication comes first.
	h, fs := uploadHarness(t, 1<<20, nil)
	if rec := h.upload("", "k", "image/png", pngBytes(t, 1, 1), false); rec.Code != 401 {
		t.Fatalf("unauthenticated = %d", rec.Code)
	}
	// Query parameters are rejected.
	r := httptest.NewRequest("POST", "/v1/uploads?x=1", bytes.NewReader(pngBytes(t, 1, 1)))
	r.Header.Set("Authorization", "Bearer "+clientToken)
	r.Header.Set("Idempotency-Key", "k")
	r.Header.Set("Content-Type", "image/png")
	w := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, r)
	if w.Code != 400 || errCode(t, w) != "unknown_parameter" || fs.begins != 0 {
		t.Fatalf("query = %d %s", w.Code, w.Body)
	}
}

func TestUploadStorageFailures(t *testing.T) {
	img := pngBytes(t, 2, 2)
	cases := []struct {
		name  string
		quota int64
		set   func(*fakeStaging, *fakeStore)
		want  int
		code  string
		files int
	}{
		{"quota exceeded", 10, nil, 507, "staging_quota_exceeded", 0},
		{"disk full on write", 1 << 20, func(s *fakeStaging, _ *fakeStore) {
			s.writeErr = fmt.Errorf("w: %w", jobs.ErrStagingFull)
		}, 507, "insufficient_storage", 0},
		{"io error on write", 1 << 20, func(s *fakeStaging, _ *fakeStore) { s.writeErr = syscall.EIO }, 503, "staging_unavailable", 0},
		{"commit failure", 1 << 20, func(s *fakeStaging, _ *fakeStore) { s.commitErr = syscall.EIO }, 503, "staging_unavailable", 0},
		{"lookup failure", 1 << 20, func(_ *fakeStaging, st *fakeStore) { st.findErr = errors.New("db down") }, 500, "internal_error", 0},
		{"db failure before commit", 1 << 20, func(_ *fakeStaging, st *fakeStore) {
			st.stagedErr = fmt.Errorf("x: %w", jobs.ErrRetryable)
		}, 503, "unavailable", 0},
		{"commit outcome unknown keeps the file", 1 << 20, func(_ *fakeStaging, st *fakeStore) {
			st.stagedErr = fmt.Errorf("postgres: commit: %w: eof", jobs.ErrCommitOutcomeUnknown)
		}, 500, "internal_error", 1},
		{"removal failure keeps the file", 1 << 20, func(s *fakeStaging, st *fakeStore) {
			st.stagedErr = errors.New("insert failed")
			s.removeErr = errors.New("eio")
		}, 500, "internal_error", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, fs := uploadHarness(t, c.quota, nil)
			if c.set != nil {
				c.set(fs, h.store)
			}
			rec := h.upload(clientToken, "k", "image/png", img, false)
			if rec.Code != c.want || errCode(t, rec) != c.code {
				t.Fatalf("= %d %s, want %d %s", rec.Code, rec.Body, c.want, c.code)
			}
			if c.want == 507 && rec.Header().Get("Retry-After") == "" {
				t.Error("507 without Retry-After")
			}
			files, temps, _, reserved := fs.state()
			if files != c.files || temps != 0 || reserved != 0 {
				t.Fatalf("staging = %d files %d temps %d reserved", files, temps, reserved)
			}
			if len(h.store.jobs) != 0 {
				t.Fatal("job created")
			}
		})
	}
}

// Concurrent requests with the same key and content: the store reports a
// replay (created=false) for the loser, whose file is removed.
func TestUploadConcurrentReplayRemovesLoserFile(t *testing.T) {
	h, fs := uploadHarness(t, 1<<20, nil)
	img := pngBytes(t, 2, 2)
	// Simulate the race: the winner commits between the loser's key lookup
	// and its transaction.
	var once sync.Once
	orig := h.srv.st.Uploads
	h.srv.st.Uploads = uploadStoreFunc(func(ctx context.Context, c jobs.AssetContent, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		once.Do(func() {
			// The winner: another request with the same key and content.
			sum := sha256.Sum256(img)
			hash, _ := jobs.P0EmbeddingPlan().UploadHash(sum, int64(len(img)), "png")
			_, _, _ = h.store.CreateStaged(ctx, jobs.AssetContent{SourceType: jobs.SourceStagedMock, StorageRef: "ff/" + strings.Repeat("f", 32) + ".png",
				Size: int64(len(img)), SHA256: sum}, func(id string, rev int) (jobs.NewJob, error) {
				return jobs.P0EmbeddingPlan().NewStagedJob(jobs.Submission{Principal: "client", Scope: ScopeUpload, IdempotencyKey: "k",
					AssetID: id, AssetRevision: rev}, hash)
			})
		})
		return orig.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, build)
	})
	rec := h.upload(clientToken, "k", "image/png", img, false)
	if rec.Code != 200 || rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("loser = %d %s", rec.Code, rec.Body)
	}
	if files, temps, _, _ := fs.state(); files != 0 || temps != 0 {
		t.Fatalf("loser left %d files %d temps", files, temps)
	}
	if len(h.store.jobs) != 1 {
		t.Fatalf("jobs = %d", len(h.store.jobs))
	}
}

type uploadStoreFunc func(context.Context, jobs.AssetContent, func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error)

func (f uploadStoreFunc) CreateStagedWithin(ctx context.Context, c jobs.AssetContent, _ jobs.StagingQuota, b func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
	return f(ctx, c, b)
}

func (f uploadStoreFunc) StagedUsage(context.Context, string) (jobs.StagingUsage, error) {
	return jobs.StagingUsage{}, nil
}

func TestUploadOptionsValidation(t *testing.T) {
	for _, mut := range []func(*Options){
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 0, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG}}
		},
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 0, AllowedFormats: []media.Format{media.PNG}}
		},
		func(o *Options) { o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 1} },
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG, media.PNG}}
		},
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{"gif"}}
		},
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG},
				MaxFilesPerPrincipal: -1}
		},
		func(o *Options) {
			o.Uploads = UploadOptions{Enabled: true, MaxBytes: 10, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG},
				MaxBytesPerPrincipal: 9}
		},
		func(o *Options) { o.MetadataRefreshMinInterval = -time.Second },
	} {
		o := testOptions()
		mut(&o)
		if o.Validate() == nil {
			t.Errorf("invalid upload options accepted: %+v", o.Uploads)
		}
	}
	st := newFakeStore()
	o := testOptions()
	o.Uploads = UploadOptions{Enabled: true, MaxBytes: 1, MaxPixels: 1, AllowedFormats: []media.Format{media.PNG}}
	if _, err := New(Stores{Jobs: st, Assets: st, Results: st, Status: st, Readiness: st, Heartbeats: st}, o); err == nil {
		t.Error("enabled uploads without staging accepted")
	}
}

// errAfter returns data, then err (a connection that broke mid-body).
type errAfter struct {
	r   io.Reader
	err error
}

func (e *errAfter) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		return n, e.err
	}
	return n, err
}

// A body shorter than its Content-Length (the client aborted) is never
// accepted, whether it ends within the header bytes or after them.
func TestUploadTruncatedBody(t *testing.T) {
	small := pngBytes(t, 2, 2)
	large := append([]byte("P6 2 2 255\n"), make([]byte, UploadHeaderBytes+1000)...)
	cases := []struct {
		name     string
		body     io.Reader
		declared int64
	}{
		{"short within header bytes", bytes.NewReader(small), int64(len(small)) + 10},
		{"short after header bytes", bytes.NewReader(large), int64(len(large)) + 10},
		{"aborted within header bytes", &errAfter{bytes.NewReader(small[:20]), io.ErrUnexpectedEOF}, int64(len(small))},
		{"aborted after header bytes", &errAfter{bytes.NewReader(large[:UploadHeaderBytes+10]), io.ErrUnexpectedEOF}, int64(len(large))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, fs := uploadHarness(t, 1<<22, func(o *Options) { o.Uploads.MaxBytes = 1 << 20 })
			req := httptest.NewRequest("POST", "/v1/uploads", c.body)
			req.ContentLength = c.declared
			req.Header.Set("Authorization", "Bearer "+clientToken)
			req.Header.Set("Idempotency-Key", "short")
			ct := "image/png"
			if c.body != nil && strings.Contains(c.name, "after") {
				ct = "image/x-portable-pixmap"
			}
			req.Header.Set("Content-Type", ct)
			rec := httptest.NewRecorder()
			h.srv.Handler().ServeHTTP(rec, req)
			if rec.Code != 400 || errCode(t, rec) != "body_incomplete" {
				t.Fatalf("= %d %s", rec.Code, rec.Body)
			}
			if files, temps, used, reserved := fs.state(); files != 0 || temps != 0 || used != 0 || reserved != 0 {
				t.Fatalf("staging left %d files %d temps (%d/%d bytes)", files, temps, used, reserved)
			}
			if len(h.store.jobs) != 0 {
				t.Fatal("job created")
			}
		})
	}
}

// gatedBody returns head at once, then blocks until released, then the
// rest.
type gatedBody struct {
	head, rest []byte
	gate       chan struct{}
	stage      int
}

func (g *gatedBody) Read(p []byte) (int, error) {
	switch g.stage {
	case 0:
		g.stage = 1
		return copy(p, g.head), nil
	case 1:
		<-g.gate
		g.stage = 2
		return copy(p, g.rest), nil
	}
	return 0, io.EOF
}

// The request timeout does not run while the body is being received: the
// database phase starts with a full api.request_timeout after the body
// was read (deterministic: the deadline is compared with the time the
// body was released, no sleeping).
func TestUploadDatabasePhaseGetsFullTimeout(t *testing.T) {
	h, _ := uploadHarness(t, 1<<20, func(o *Options) { o.RequestTimeout = time.Hour; o.WriteTimeout = 2 * time.Hour })
	img := pngBytes(t, 3, 3)
	g := &gatedBody{head: img[:40], rest: img[40:], gate: make(chan struct{})}
	var released time.Time
	var deadline time.Time
	var hadDeadline bool
	orig := h.srv.st.Uploads
	h.srv.st.Uploads = uploadStoreFunc(func(ctx context.Context, c jobs.AssetContent, b func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		deadline, hadDeadline = ctx.Deadline()
		return orig.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, b)
	})
	req := httptest.NewRequest("POST", "/v1/uploads", g)
	req.ContentLength = int64(len(img))
	req.Header.Set("Authorization", "Bearer "+clientToken)
	req.Header.Set("Idempotency-Key", "slow")
	req.Header.Set("Content-Type", "image/png")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.srv.Handler().ServeHTTP(rec, req)
	}()
	released = time.Now()
	close(g.gate)
	<-done
	if rec.Code != 202 {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	if !hadDeadline || deadline.Before(released.Add(time.Hour)) {
		t.Fatalf("database deadline %v, want at least %v (released + request timeout)", deadline, released.Add(time.Hour))
	}
}

// POST /v1/jobs by asset_id: a staged upload is usable by its uploader and
// admins; another client gets the answer of an unknown asset, also when the
// upload is no longer active, and a stored job still replays first.
func TestCreateJobStagedAssetAccess(t *testing.T) {
	h, _ := uploadHarness(t, 1<<20, nil)
	rec := h.upload(clientToken, "u-1", "image/png", pngBytes(t, 4, 3), false)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var up uploadResponse
	decode(t, rec, &up)
	byID := `{"asset_id":"` + up.Asset.ID + `","asset_revision":1}`
	unknown := `{"asset_id":"22222222-2222-4222-8222-222222222222","asset_revision":1}`
	post := func(token, key, body string) *httptest.ResponseRecorder {
		return h.do("POST", "/v1/jobs", token, body, map[string]string{"Idempotency-Key": key})
	}
	message := func(rec *httptest.ResponseRecorder) string {
		var e struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		decode(t, rec, &e)
		return e.Error.Code + "|" + e.Error.Message
	}

	for name, token := range map[string]string{"owner": clientToken, "admin": adminToken} {
		if rec := post(token, "own", byID); rec.Code != http.StatusAccepted {
			t.Fatalf("%s = %d %s", name, rec.Code, rec.Body)
		}
	}
	// Fixtures stay shared.
	if rec := post(client2Token, "fixture", `{"asset_id":"`+assetID+`","asset_revision":1}`); rec.Code != http.StatusAccepted {
		t.Fatalf("fixture by other client = %d %s", rec.Code, rec.Body)
	}
	other := post(client2Token, "theirs", byID)
	missing := post(client2Token, "missing", unknown)
	if other.Code != 422 || errCode(t, other) != "asset_not_found" || other.Header().Get("Location") != "" {
		t.Fatalf("other client = %d %s", other.Code, other.Body)
	}
	if missing.Code != other.Code || message(missing) != message(other) {
		t.Fatalf("another client's upload is distinguishable from an unknown asset: %s vs %s", other.Body, missing.Body)
	}
	// Deactivated: the owner learns it is inactive, the other client still
	// gets not found.
	h.store.mu.Lock()
	a := h.store.assets[up.Asset.ID]
	a.Lifecycle, a.RevisionLifecycle = jobs.AssetDeleted, jobs.RevisionInvalidated
	h.store.assets[up.Asset.ID] = a
	h.store.mu.Unlock()
	if rec := post(clientToken, "own-2", byID); rec.Code != 422 || errCode(t, rec) != "asset_inactive" {
		t.Fatalf("owner after deactivation = %d %s", rec.Code, rec.Body)
	}
	if rec := post(client2Token, "theirs-2", byID); rec.Code != 422 || errCode(t, rec) != "asset_not_found" {
		t.Fatalf("other client after deactivation = %d %s", rec.Code, rec.Body)
	}
	// The owner's stored job replays before the asset is resolved again.
	if rec := post(clientToken, "own", byID); rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("owner replay = %d %s", rec.Code, rec.Body)
	}
}
