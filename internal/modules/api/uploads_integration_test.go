package api_test

// Integration tests of staged uploads and staging cleanup against a real
// PostgreSQL and a real staging directory (under the test's temporary
// directory). Skipped unless BOOELUO_TEST_POSTGRES_DSN is set.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/staging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/cleanup"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
)

type uploadEnv struct {
	*env
	dir     string
	staging *staging.Store
	uploads *storeFault
}

// storeFault wraps the real CreateStaged with injectable failures.
type storeFault struct {
	real *postgres.JobStore
	mu   sync.Mutex
	// fn replaces the call when set; it may call real.
	fn func(ctx context.Context, c jobs.AssetContent, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error)
}

func (s *storeFault) CreateStagedWithin(ctx context.Context, c jobs.AssetContent, q jobs.StagingQuota, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
	s.mu.Lock()
	fn := s.fn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, c, build)
	}
	return s.real.CreateStagedWithin(ctx, c, q, build)
}

func (s *storeFault) StagedUsage(ctx context.Context, principal string) (jobs.StagingUsage, error) {
	return s.real.StagedUsage(ctx, principal)
}

func (s *storeFault) set(fn func(context.Context, jobs.AssetContent, func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error)) {
	s.mu.Lock()
	s.fn = fn
	s.mu.Unlock()
}

func newUploadEnv(t *testing.T, quota int64) *uploadEnv {
	t.Helper()
	return newUploadEnvWith(t, quota, nil)
}

// newUploadEnvWith is newUploadEnv with an options hook run after the
// upload options are set.
func newUploadEnvWith(t *testing.T, quota int64, mut func(*api.Options)) *uploadEnv {
	t.Helper()
	pool, _ := schemaPool(t)
	t.Parallel()
	migrate(t, pool)
	if _, err := postgres.NewProfileStore(pool).Register(testCtx(t), mock.Profile()); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	st, err := staging.Open(dir, quota)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	e := &uploadEnv{env: &env{t: t, pool: pool}, dir: dir, staging: st, uploads: &storeFault{real: postgres.NewJobStore(pool)}}
	e.srv, e.http = newServerWith(t, pool, func(s *api.Stores) { s.Uploads, s.Staging = e.uploads, st }, func(o *api.Options) {
		o.Uploads = api.UploadOptions{Enabled: true, MaxBytes: 64 << 10, MaxPixels: 10000,
			AllowedFormats: []media.Format{media.PNG, media.JPEG, media.PPM}}
		if mut != nil {
			mut(o)
		}
	})
	return e
}

func (e *uploadEnv) upload(token, key, ct string, body []byte, chunked bool) response {
	e.t.Helper()
	var rd io.Reader = bytes.NewReader(body)
	if chunked {
		rd = io.MultiReader(rd)
	}
	req, err := http.NewRequestWithContext(testCtx(e.t), "POST", e.http.URL+"/v1/uploads", rd)
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", ct)
	resp, err := e.http.Client().Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return response{resp.StatusCode, resp.Header, b}
}

// stagedFiles lists regular files under the staging root, excluding the
// temporary directory unless withTemps.
func (e *uploadEnv) stagedFiles(withTemps bool) []string {
	e.t.Helper()
	var out []string
	err := filepath.WalkDir(e.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(e.dir, p)
		if !withTemps && d.IsDir() && rel == staging.TmpDir {
			return filepath.SkipDir
		}
		if d.Type().IsRegular() {
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func genPNG(t *testing.T, w, h int, seed uint8) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for x := range w {
		for y := range h {
			img.Set(x, y, color.RGBA{R: seed, G: uint8(x * 40), B: uint8(y * 40), A: 255})
		}
	}
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

type uploadBody struct {
	ID    string `json:"id"`
	State string `json:"state"`
	Asset struct {
		ID       string `json:"id"`
		Revision int    `json:"revision"`
	} `json:"asset"`
	Input struct {
		SourceType string `json:"source_type"`
		SHA256     string `json:"sha256"`
		SizeBytes  int64  `json:"size_bytes"`
		Format     string `json:"format"`
		Width      int    `json:"width"`
		Height     int    `json:"height"`
		Storage    string `json:"storage"`
		Permanent  bool   `json:"permanent"`
	} `json:"input"`
}

func parseUpload(t *testing.T, r response) uploadBody {
	t.Helper()
	var u uploadBody
	if err := json.Unmarshal(r.body, &u); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
	return u
}

func TestIntegrationUploadAcceptedReplayConflict(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	img := genPNG(t, 4, 4, 1)
	r := e.upload(itClient, "up-1", "image/png", img, false)
	if r.code != 202 {
		t.Fatalf("upload = %d %s", r.code, r.body)
	}
	u := parseUpload(t, r)
	sum := sha256.Sum256(img)
	if r.header.Get("Location") != "/v1/jobs/"+u.ID || u.State != "pending" || u.Input.SHA256 != hex.EncodeToString(sum[:]) ||
		u.Input.SizeBytes != int64(len(img)) || u.Input.Format != "png" || u.Input.Width != 4 || u.Input.Storage != "mock_staging" ||
		u.Input.Permanent || u.Input.SourceType != "staged_mock" {
		t.Fatalf("response = %+v", u)
	}
	files := e.stagedFiles(true)
	if len(files) != 1 || !staging.ValidKey(files[0]) {
		t.Fatalf("staged files = %v", files)
	}
	b, err := os.ReadFile(filepath.Join(e.dir, files[0]))
	if err != nil || !bytes.Equal(b, img) {
		t.Fatal("staged bytes differ")
	}
	// Durable state: asset + revision with the verified identity, job
	// with its step and accepted event, all bound together.
	a, err := postgres.NewAssetStore(e.pool).GetBySourceKey(testCtx(t), jobs.SourceStagedMock, files[0])
	if err != nil {
		t.Fatal(err)
	}
	if a.ID != u.Asset.ID || a.Content.SHA256 != sum || a.Content.Size != int64(len(img)) || a.Content.StorageRef != files[0] ||
		a.Lifecycle != jobs.AssetActive {
		t.Fatalf("asset = %+v", a)
	}
	if n := e.count(`SELECT count(*) FROM jobs j JOIN job_steps s ON s.job_id = j.id JOIN job_events ev ON ev.job_id = j.id
		WHERE j.id = $1 AND j.asset_id = $2 AND j.scope = $3 AND ev.type = 'job.accepted'`, u.ID, a.ID, api.ScopeUpload); n != 1 {
		t.Fatalf("job rows = %d", n)
	}
	// The same file is readable by the worker's input adapter.
	in, err := openInputs(t, e.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := in(a.Content); err != nil || !bytes.Equal(got, img) {
		t.Fatalf("worker read = %v", err)
	}

	// Replay: same job, no second file.
	r = e.upload(itClient, "up-1", "image/png", img, false)
	if r.code != 200 || parseUpload(t, r).ID != u.ID || r.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}
	// Conflict: different content under the same key.
	r = e.upload(itClient, "up-1", "image/png", genPNG(t, 4, 4, 2), false)
	if r.code != 409 || !strings.Contains(string(r.body), "idempotency_conflict") {
		t.Fatalf("conflict = %d %s", r.code, r.body)
	}
	if got := e.stagedFiles(true); len(got) != 1 || e.count("SELECT count(*) FROM assets") != 1 || e.count("SELECT count(*) FROM jobs") != 1 {
		t.Fatalf("after replay/conflict: files %v", got)
	}
	// Same bytes under a new key: a new asset with its own file.
	if r := e.upload(itClient, "up-2", "image/png", img, false); r.code != 202 {
		t.Fatalf("second upload = %d %s", r.code, r.body)
	}
	if got := e.stagedFiles(true); len(got) != 2 || e.count("SELECT count(*) FROM assets WHERE source_type = 'staged_mock'") != 2 {
		t.Fatalf("files = %v", got)
	}
	// The snapshot is readable by the owner only.
	if r := e.do("GET", "/v1/jobs/"+u.ID, itOther, "", nil); r.code != 404 {
		t.Fatalf("other principal = %d", r.code)
	}
	if u := e.staging.Usage(); u.Used != int64(2*len(img)) || u.Reserved != 0 {
		t.Fatalf("usage = %+v", u)
	}
}

// openInputs returns a reader of staged content through the worker's
// read-only input adapter.
func openInputs(t *testing.T, stagingDir string) (func(jobs.AssetContent) ([]byte, error), error) {
	t.Helper()
	in, err := openWorkerInputs(t.TempDir(), stagingDir)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = in.Close() })
	return func(c jobs.AssetContent) ([]byte, error) { return in.Read(testCtx(t), c) }, nil
}

func openWorkerInputs(fixtureDir, stagingDir string) (*fixturefs.Inputs, error) {
	return fixturefs.OpenInputs(fixtureDir, stagingDir, 0)
}

func TestIntegrationUploadRejectionsLeaveNothing(t *testing.T) {
	e := newUploadEnv(t, 100<<10)
	big := genPNG(t, 101, 100, 1) // 10100 pixels
	ppm := []byte("P6 2 2 255\n" + strings.Repeat("z", 12))
	huge := append(append([]byte{}, ppm...), make([]byte, 70<<10)...)
	cases := []struct {
		name, ct string
		body     []byte
		chunked  bool
		want     int
		code     string
	}{
		{"oversized", "image/x-portable-pixmap", huge, false, 413, "upload_too_large"},
		{"chunked (no Content-Length)", "image/x-portable-pixmap", ppm, true, 411, "length_required"},
		{"unknown format", "image/png", []byte("GIF89a not accepted"), false, 415, "unsupported_image_format"},
		{"mismatch", "image/png", ppm, false, 415, "content_type_mismatch"},
		{"wrong content type", "text/plain", ppm, false, 415, "unsupported_media_type"},
		{"too many pixels", "image/png", big, false, 422, "too_many_pixels"},
		{"truncated", "image/png", genPNG(t, 2, 2, 1)[:24], false, 422, "invalid_image"},
	}
	for i, c := range cases {
		r := e.upload(itClient, fmt.Sprintf("rej-%d", i), c.ct, c.body, c.chunked)
		if r.code != c.want || !strings.Contains(string(r.body), `"code":"`+c.code+`"`) {
			t.Errorf("%s = %d %s, want %d %s", c.name, r.code, r.body, c.want, c.code)
		}
	}
	// Quota: 100 KiB; two 60 KiB-declared uploads cannot both fit.
	fill := append(append([]byte{}, ppm...), make([]byte, 60<<10)...)
	if r := e.upload(itClient, "q-1", "image/x-portable-pixmap", fill, false); r.code != 202 {
		t.Fatalf("first = %d %s", r.code, r.body)
	}
	r := e.upload(itClient, "q-2", "image/x-portable-pixmap", append(fill, 1), false)
	if r.code != 507 || !strings.Contains(string(r.body), "staging_quota_exceeded") || r.header.Get("Retry-After") == "" {
		t.Fatalf("over quota = %d %s", r.code, r.body)
	}
	if got := e.stagedFiles(true); len(got) != 1 {
		t.Fatalf("files = %v", got)
	}
	if n := e.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Fatalf("jobs = %d", n)
	}
	if n := e.count("SELECT count(*) FROM assets"); n != 1 {
		t.Fatalf("assets = %d", n)
	}
}

// A failure after the file was finalized but before the transaction
// committed never answers 202; the file is removed at once, or (commit
// outcome unknown) kept and reconciled.
func TestIntegrationUploadFailedCommit(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	ctx := testCtx(t)
	// 1. A real database failure inside the accepting transaction.
	if _, err := e.pool.Exec(ctx, `
		CREATE FUNCTION fail_accept() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected failure before commit'; END; $$;
		CREATE TRIGGER fail_accept BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION fail_accept();`); err != nil {
		t.Fatal(err)
	}
	img := genPNG(t, 3, 3, 7)
	r := e.upload(itClient, "fc-1", "image/png", img, false)
	if r.code == 202 || r.code == 200 || r.header.Get("Location") != "" || strings.Contains(string(r.body), "injected") {
		t.Fatalf("failed commit answered %d %s", r.code, r.body)
	}
	if got := e.stagedFiles(true); len(got) != 0 {
		t.Fatalf("file left after a failed commit: %v", got)
	}
	if n := e.count("SELECT count(*) FROM assets"); n != 0 {
		t.Fatalf("assets = %d", n)
	}
	if _, err := e.pool.Exec(ctx, `DROP TRIGGER fail_accept ON job_events`); err != nil {
		t.Fatal(err)
	}

	// 2. Commit outcome unknown, not committed: the file is kept (it might
	// be referenced) and the cleanup loop removes it after the grace
	// period because no revision references it.
	e.uploads.set(func(context.Context, jobs.AssetContent, func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		return jobs.Job{}, false, fmt.Errorf("postgres: commit: %w: connection reset", jobs.ErrCommitOutcomeUnknown)
	})
	r = e.upload(itClient, "fc-2", "image/png", img, false)
	if r.code == 202 || r.code == 200 {
		t.Fatalf("unknown commit answered %d", r.code)
	}
	orphans := e.stagedFiles(false)
	if len(orphans) != 1 {
		t.Fatalf("files = %v", orphans)
	}

	// 3. Commit outcome unknown, actually committed: the file is kept and
	// a replay returns the job.
	e.uploads.set(func(ctx context.Context, c jobs.AssetContent, b func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		if _, _, err := e.uploads.real.CreateStaged(ctx, c, b); err != nil {
			return jobs.Job{}, false, err
		}
		return jobs.Job{}, false, fmt.Errorf("postgres: commit: %w: eof", jobs.ErrCommitOutcomeUnknown)
	})
	r = e.upload(itClient, "fc-3", "image/png", img, false)
	if r.code == 202 || r.code == 200 {
		t.Fatalf("lost response answered %d", r.code)
	}
	e.uploads.set(nil)
	r = e.upload(itClient, "fc-3", "image/png", img, false)
	if r.code != 200 || r.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay after lost response = %d %s", r.code, r.body)
	}
	accepted := parseUpload(t, r)
	if got := e.stagedFiles(false); len(got) != 2 {
		t.Fatalf("files = %v", got)
	}

	// Reconciliation after the grace period: the orphan goes, the
	// registered file stays.
	rec := newReconciler(t, e, time.Now().Add(2*time.Hour))
	res, err := rec.Tick(ctx)
	if err != nil || res.OrphansRemoved != 1 {
		t.Fatalf("cleanup = %+v %v", res, err)
	}
	got := e.stagedFiles(false)
	a, err := postgres.NewAssetStore(e.pool).Get(ctx, accepted.Asset.ID)
	if err != nil || len(got) != 1 || got[0] != a.Content.StorageRef || got[0] == orphans[0] {
		t.Fatalf("after cleanup files %v asset %+v %v", got, a, err)
	}
}

func newReconciler(t *testing.T, e *uploadEnv, now time.Time) *cleanup.Reconciler {
	t.Helper()
	rec, err := cleanup.New(e.staging, postgres.NewStagingStore(e.pool), cleanup.Options{Interval: time.Minute,
		OrphanGrace: time.Hour, Retention: 24 * time.Hour, FailedUnsentRetention: 24 * time.Hour, BatchSize: 50, Now: func() time.Time { return now }, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestIntegrationUploadConcurrentSameKey(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	const n = 8
	for _, sameContent := range []bool{true, false} {
		key := fmt.Sprintf("race-%v", sameContent)
		codes := make([]int, n)
		ids := make([]string, n)
		var wg sync.WaitGroup
		for i := range n {
			seed := uint8(1)
			if !sameContent {
				seed = uint8(10 + i)
			}
			img := genPNG(t, 3, 3, seed)
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := e.upload(itClient, key, "image/png", img, false)
				codes[i] = r.code
				if r.code == 200 || r.code == 202 {
					ids[i] = parseUpload(t, r).ID
				}
			}()
		}
		wg.Wait()
		accepted, ok := 0, 0
		for i, c := range codes {
			switch c {
			case 202:
				accepted++
			case 200:
				ok++
			case 409:
				if sameContent {
					t.Fatalf("same content got 409")
				}
			default:
				t.Fatalf("request %d = %d", i, c)
			}
			if ids[i] != "" && ids[i] != ids[0] && ids[0] != "" {
				t.Fatalf("different job IDs %v", ids)
			}
		}
		if accepted != 1 {
			t.Fatalf("sameContent=%v: %d accepted (codes %v)", sameContent, accepted, codes)
		}
		if n := e.count("SELECT count(*) FROM jobs WHERE idempotency_key = $1", key); n != 1 {
			t.Fatalf("jobs for %s = %d", key, n)
		}
	}
	// Exactly one file and asset per accepted job; losers cleaned up.
	if got := e.stagedFiles(true); len(got) != 2 {
		t.Fatalf("files = %v", got)
	}
	if n := e.count("SELECT count(*) FROM assets"); n != 2 {
		t.Fatalf("assets = %d", n)
	}
	if u := e.staging.Usage(); u.Reserved != 0 {
		t.Fatalf("usage = %+v", u)
	}
}

// Cleanup never removes referenced or retained inputs, removes orphans,
// stale temporary files and released inputs, and never touches foreign
// entries.
func TestIntegrationStagingCleanup(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	ctx := testCtx(t)
	js := postgres.NewJobStore(e.pool)
	submit := func(key string, seed uint8) (uploadBody, string) {
		r := e.upload(itClient, key, "image/png", genPNG(t, 2, 2, seed), false)
		if r.code != 202 {
			t.Fatalf("upload %s = %d %s", key, r.code, r.body)
		}
		u := parseUpload(t, r)
		a, err := postgres.NewAssetStore(e.pool).Get(ctx, u.Asset.ID)
		if err != nil {
			t.Fatal(err)
		}
		return u, a.Content.StorageRef
	}
	pending, pendingRef := submit("c-pending", 1)  // non-terminal job
	canceled, canceledRef := submit("c-cancel", 2) // terminal, retention elapsed
	failed, failedRef := submit("c-failed", 3)     // terminal (failed), retention elapsed
	_, recentRef := submit("c-recent", 4)          // terminal, within retention
	if _, err := js.RequestCancel(ctx, canceled.ID); err != nil {
		t.Fatal(err)
	}
	// Make "c-recent" terminal too.
	var recentJob string
	if err := e.pool.QueryRow(ctx, "SELECT id::text FROM jobs WHERE idempotency_key = 'c-recent'").Scan(&recentJob); err != nil {
		t.Fatal(err)
	}
	if _, err := js.RequestCancel(ctx, recentJob); err != nil {
		t.Fatal(err)
	}
	// A failed job (retryable while its input is active).
	if _, err := e.pool.Exec(ctx, `UPDATE job_steps SET state = 'failed', attempt = 1, finished_at = now(),
		error_category = 'transient', error_code = 'input_unavailable' WHERE job_id = $1`, failed.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE jobs SET state = 'failed', finished_at = now(), updated_at = now() WHERE id = $1`, failed.ID); err != nil {
		t.Fatal(err)
	}
	// Retention is measured from the last job activity in database time:
	// age everything but "c-recent" by two days.
	for _, id := range []string{pending.ID, canceled.ID, failed.ID} {
		if _, err := e.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '2 days' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(ctx, `UPDATE asset_revisions SET created_at = now() - interval '2 days'
			WHERE asset_id = (SELECT asset_id FROM jobs WHERE id = $1)`, id); err != nil {
			t.Fatal(err)
		}
	}
	// An orphan (finalized, never registered), a stale temporary file and
	// foreign entries.
	up, err := e.staging.Begin(5)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = up.Write([]byte("hello"))
	orphanRef, err := up.Commit("png")
	if err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(e.dir, staging.TmpDir, strings.Repeat("ab", 16)+".part")
	foreign := filepath.Join(e.dir, "fixture.ppm")
	for _, p := range []string{stale, foreign} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(t.TempDir(), "outside.png")
	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(e.dir, orphanRef[:2], strings.Repeat(orphanRef[:2], 16)+".png")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}

	// Within the grace period nothing unregistered is removed, but
	// released inputs are (retention is database time).
	res, err := newReconciler(t, e, time.Now()).Tick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Released != 2 || res.ReleasedRemoved != 2 || res.OrphansRemoved != 0 || res.TempsRemoved != 0 || res.Unexpected != 2 {
		t.Fatalf("first tick = %+v", res)
	}
	exists := func(ref string) bool {
		_, err := os.Lstat(filepath.Join(e.dir, ref))
		return err == nil
	}
	for ref, want := range map[string]bool{pendingRef: true, recentRef: true, canceledRef: false, failedRef: false, orphanRef: true} {
		if exists(ref) != want {
			t.Errorf("%s exists = %v, want %v", ref, !want, want)
		}
	}
	// Released inputs are inactive: the failed job can no longer be retried,
	// and the snapshot is still readable.
	if _, err := js.Retry(ctx, failed.ID); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("retry after release = %v", err)
	}
	if r := e.do("POST", "/v1/jobs/"+failed.ID+"/retry", itClient, "", nil); r.code != 422 {
		t.Fatalf("HTTP retry after release = %d %s", r.code, r.body)
	}
	if r := e.do("GET", "/v1/jobs/"+canceled.ID, itClient, "", nil); r.code != 200 {
		t.Fatalf("snapshot after release = %d", r.code)
	}

	// After the grace period the orphan and the stale temporary file go;
	// referenced and retained inputs, foreign entries and symlink
	// targets stay.
	res, err = newReconciler(t, e, time.Now().Add(2*time.Hour)).Tick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.OrphansRemoved != 1 || res.TempsRemoved != 1 || res.Released != 0 {
		t.Fatalf("second tick = %+v", res)
	}
	if exists(orphanRef) || !exists(pendingRef) || !exists(recentRef) {
		t.Fatal("wrong files removed")
	}
	for _, p := range []string{foreign, outside, link} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("%s touched: %v", p, err)
		}
	}
	if _, err := os.Stat(stale); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("stale temporary file kept")
	}
	// The referenced input is never released, however old.
	if released, err := postgres.NewStagingStore(e.pool).ReleaseStaged(ctx, pending.Asset.ID, 1, time.Minute, time.Minute, false); err != nil || released {
		t.Fatalf("release of a referenced input = %v %v", released, err)
	}
	// Usage follows the removals (resynchronized by the scan).
	if u := e.staging.Usage(); u.Used != fileBytes(t, e, pendingRef, recentRef) {
		t.Fatalf("usage = %+v", u)
	}
}

func fileBytes(t *testing.T, e *uploadEnv, refs ...string) int64 {
	t.Helper()
	var n int64
	for _, r := range refs {
		fi, err := os.Stat(filepath.Join(e.dir, r))
		if err != nil {
			t.Fatal(err)
		}
		n += fi.Size()
	}
	return n
}

// A client that declares more bytes than it sends and then closes its side
// of the connection gets 400 body_incomplete; nothing is stored.
func TestIntegrationUploadTruncatedOverTCP(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	img := genPNG(t, 8, 8, 3)
	for _, sent := range []int{20, len(img) - 1} {
		conn, err := net.Dial("tcp", e.http.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		head := fmt.Sprintf("POST /v1/uploads HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nIdempotency-Key: trunc-%d\r\n"+
			"Content-Type: image/png\r\nContent-Length: %d\r\n\r\n", itClient, sent, len(img))
		if _, err := conn.Write(append([]byte(head), img[:sent]...)); err != nil {
			t.Fatal(err)
		}
		_ = conn.(*net.TCPConn).CloseWrite()
		_ = conn.SetReadDeadline(time.Now().Add(time.Minute))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = conn.Close()
		if resp.StatusCode != 400 || !strings.Contains(string(b), "body_incomplete") {
			t.Fatalf("sent %d of %d: %d %s", sent, len(img), resp.StatusCode, b)
		}
	}
	if got := e.stagedFiles(true); len(got) != 0 {
		t.Fatalf("files = %v", got)
	}
	if n := e.count("SELECT count(*) FROM jobs"); n != 0 {
		t.Fatalf("jobs = %d", n)
	}
	if u := e.staging.Usage(); u.Reserved != 0 || u.Used != 0 {
		t.Fatalf("usage = %+v", u)
	}
}

// POST /v1/jobs by asset_id against PostgreSQL: a staged upload is bound by
// its uploader and admins only; another client gets exactly the answer of
// an unknown asset; fixtures stay shared. The owner is recorded in
// assets.owner_principal by the upload transaction.
func TestIntegrationStagedAssetAccess(t *testing.T) {
	e := newUploadEnv(t, 1<<20)
	r := e.upload(itClient, "up-1", "image/png", genPNG(t, 4, 4, 7), false)
	if r.code != 202 {
		t.Fatalf("upload = %d %s", r.code, r.body)
	}
	u := parseUpload(t, r)
	e.asset = register(t, e.pool, "images/it.ppm", "P3\n1 1\n255\n1 2 3\n")
	if n := e.count("SELECT count(*) FROM assets WHERE id = $1 AND owner_principal = 'client'", u.Asset.ID); n != 1 {
		t.Fatalf("owner_principal not recorded (%d)", n)
	}
	byID := `{"asset_id":"` + u.Asset.ID + `","asset_revision":1}`
	post := func(token, key, body string) response {
		return e.do("POST", "/v1/jobs", token, body, map[string]string{"Idempotency-Key": key})
	}
	errBody := func(r response) string {
		var b struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		if err := json.Unmarshal(r.body, &b); err != nil {
			t.Fatalf("decode %s: %v", r.body, err)
		}
		return b.Error.Code + "|" + b.Error.Message
	}

	for _, tc := range []struct{ name, token string }{{"owner", itClient}, {"admin", itAdmin}} {
		if r := post(tc.token, "own", byID); r.code != 202 {
			t.Fatalf("%s = %d %s", tc.name, r.code, r.body)
		}
	}
	if r := post(itOther, "fixture", e.jobBody()); r.code != 202 {
		t.Fatalf("fixture by other client = %d %s", r.code, r.body)
	}
	before := e.count("SELECT count(*) FROM jobs")
	other := post(itOther, "theirs", byID)
	missing := post(itOther, "missing", `{"asset_id":"22222222-2222-4222-8222-222222222222","asset_revision":1}`)
	if other.code != 422 || other.header.Get("Location") != "" || errBody(other) != errBody(missing) || missing.code != 422 {
		t.Fatalf("other client = %d %s; unknown asset = %d %s", other.code, other.body, missing.code, missing.body)
	}
	if !strings.HasPrefix(errBody(other), "asset_not_found|") {
		t.Fatalf("other client = %s", other.body)
	}
	if n := e.count("SELECT count(*) FROM jobs"); n != before {
		t.Fatalf("rejected requests created jobs: %d -> %d", before, n)
	}
	// Released: the owner learns it is inactive, the other client still
	// gets not found.
	if _, err := e.pool.Exec(testCtx(t), `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1`, u.Asset.ID); err != nil {
		t.Fatal(err)
	}
	if r := post(itClient, "own-2", byID); r.code != 422 || !strings.HasPrefix(errBody(r), "asset_inactive|") {
		t.Fatalf("owner after release = %d %s", r.code, r.body)
	}
	if r := post(itOther, "theirs-2", byID); r.code != 422 || errBody(r) != errBody(missing) {
		t.Fatalf("other client after release = %d %s", r.code, r.body)
	}
	// Idempotency still decides first: the owner's stored job replays.
	if r := post(itClient, "own", byID); r.code != 200 || r.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("owner replay = %d %s", r.code, r.body)
	}
}

// The per-principal staging share is enforced against the real database:
// a client over its share gets 507 staging_principal_quota_exceeded and
// nothing is stored, while replays, other clients and admins proceed.
func TestIntegrationUploadPrincipalQuota(t *testing.T) {
	e := newUploadEnvWith(t, 1<<20, func(o *api.Options) { o.Uploads.MaxFilesPerPrincipal = 1 })
	img := genPNG(t, 3, 3, 7)
	if r := e.upload(itClient, "q1", "image/png", img, false); r.code != http.StatusAccepted {
		t.Fatalf("first = %d %s", r.code, r.body)
	}
	r := e.upload(itClient, "q2", "image/png", img, false)
	if r.code != http.StatusInsufficientStorage || !strings.Contains(string(r.body), "staging_principal_quota_exceeded") ||
		r.header.Get("Retry-After") == "" {
		t.Fatalf("over share = %d %s", r.code, r.body)
	}
	if got := e.stagedFiles(true); len(got) != 1 || e.count("SELECT count(*) FROM assets") != 1 {
		t.Fatalf("refused upload stored something: %v", got)
	}
	if r := e.upload(itClient, "q1", "image/png", img, false); r.code != http.StatusOK {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}
	if r := e.upload(itOther, "q1", "image/png", img, false); r.code != http.StatusAccepted {
		t.Fatalf("other client = %d %s", r.code, r.body)
	}
	for _, k := range []string{"a1", "a2"} {
		if r := e.upload(itAdmin, k, "image/png", img, false); r.code != http.StatusAccepted {
			t.Fatalf("admin %s = %d %s", k, r.code, r.body)
		}
	}
	// A released input stops counting.
	if _, err := e.pool.Exec(testCtx(t), `UPDATE assets SET lifecycle = 'deleted' WHERE owner_principal = 'client'`); err != nil {
		t.Fatal(err)
	}
	if r := e.upload(itClient, "q3", "image/png", img, false); r.code != http.StatusAccepted {
		t.Fatalf("after release = %d %s", r.code, r.body)
	}
}
