// Package s4regions holds the S4 region + ACG comparison integration
// tests: real PostgreSQL + pgvector (own schema per test, embedded
// migrations, including 0022), the real step runtime
// store (fan-out manifest, children, fenced commits), the real provider
// adapters against local mock HTTP servers, the real region crop
// derivation (imaging, in-process instead of the isolated child) and an
// in-memory budget ledger. No external call is made.
//
// Skipped unless BOOELUO_TEST_POSTGRES_DSN is set.
package s4regions

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	corecmp "github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	coreregions "github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/regions"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	t.Parallel()
	ctx := ctxT(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "s4_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		if _, err := admin.Exec(c, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(c)
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	m, err := postgres.NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

// ---- synthetic image, Booru and decoder fakes ---------------------------------

func testImage(w, h int, tint uint8) (*image.NRGBA64, []byte) {
	m := image.NewNRGBA64(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			c := color.NRGBA64{R: uint16(x * 65535 / w), G: uint16(y * 65535 / h), B: uint16(tint) << 8, A: 65535}
			if x > w/4 && x < w/2 && y > h/4 && y < h/2 {
				c = color.NRGBA64{R: 65535, G: 0, B: 0, A: 65535}
			}
			m.SetNRGBA64(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, m); err != nil {
		panic(err)
	}
	return m, buf.Bytes()
}

func toNRGBA64(src image.Image) *image.NRGBA64 {
	b := src.Bounds()
	m := image.NewNRGBA64(image.Rect(0, 0, b.Dx(), b.Dy()))
	for y := 0; y < b.Dy(); y++ {
		for x := 0; x < b.Dx(); x++ {
			m.Set(x, y, src.At(b.Min.X+x, b.Min.Y+y))
		}
	}
	return m
}

// inProcessDecoder renders derivatives with the same imaging code the
// isolated imagebox child runs (no child process in this test).
type inProcessDecoder struct{}

func (inProcessDecoder) Derive(_ context.Context, data []byte, profiles []content.PreprocessProfile, rs map[string]content.Rect) (imagebox.Response, error) {
	img, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		return imagebox.Response{}, err
	}
	m := toNRGBA64(img)
	var resp imagebox.Response
	for _, p := range profiles {
		ds, err := imaging.Derive(m, 1, imaging.DeriveRequest{Profile: p, Regions: rs})
		if err != nil {
			return imagebox.Response{}, err
		}
		for _, d := range ds {
			resp.Derivatives = append(resp.Derivatives, imagebox.Derivative{ProfileID: p.ID, RegionKey: d.RegionKey, Transform: d.Transform,
				Blob: imagebox.Blob{MediaType: d.MediaType, Width: d.Width, Height: d.Height, SHA256: d.SHA256[:], Bytes: d.Bytes}})
		}
	}
	return resp, nil
}

type fakeBooru struct {
	mu        sync.Mutex
	originals map[int64][]byte
	reads     int
}

func (b *fakeBooru) GetPosts(_ context.Context, ids []int64) ([]booru.Post, error) {
	var out []booru.Post
	for _, id := range ids {
		if data, ok := b.originals[id]; ok {
			out = append(out, booru.Post{ID: id, FileSize: int64(len(data))})
		}
	}
	return out, nil
}

func (b *fakeBooru) OpenOriginal(_ context.Context, p booru.Post) (io.ReadCloser, error) {
	b.mu.Lock()
	b.reads++
	b.mu.Unlock()
	return io.NopCloser(bytes.NewReader(b.originals[p.ID])), nil
}

// derivatives serves the whole-image derivative rows seeded per asset.
type derivatives struct {
	m map[string]providerstep.Derivative
}

func (d derivatives) WholeImage(_ context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	v, ok := d.m[ref.AssetID]
	if !ok {
		return v, jobs.ErrNotFound
	}
	return v, nil
}

// memLedger is an in-memory budget ledger.
type memLedger struct {
	mu       sync.Mutex
	n        int
	reserved []budget.ReserveRequest
}

func (l *memLedger) Reserve(_ context.Context, r budget.ReserveRequest) (budget.Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n++
	l.reserved = append(l.reserved, r)
	return budget.Reservation{ID: fmt.Sprintf("res-%016x", l.n), Attempt: 1, ReservedUSD: "0.100000"}, nil
}
func (l *memLedger) Settle(context.Context, budget.SettleRequest) error { return nil }
func (l *memLedger) Status(context.Context) (budget.Status, error)      { return budget.Status{}, nil }
func (l *memLedger) count() int                                         { l.mu.Lock(); defer l.mu.Unlock(); return len(l.reserved) }

// fakeEmbedder returns a deterministic 4-dimensional vector per image.
type fakeEmbedder struct {
	mu    sync.Mutex
	calls int
}

func (f *fakeEmbedder) Embed(_ context.Context, r provider.EmbedRequest) (provider.EmbedResult, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	var out provider.EmbedResult
	for _, it := range r.Items {
		s := it.Image.SHA256
		out.Vectors = append(out.Vectors, []float32{float32(s[0]) + 1, float32(s[1]), float32(s[2]), float32(s[3])})
	}
	out.Dimension, out.Info = 4, provider.CallInfo{RequestID: "emb-1", HTTPStatus: 200, Usage: provider.Usage{Cost: "0.00001"}}
	return out, nil
}
func (f *fakeEmbedder) Estimate([]provider.EmbedItem) string { return "0.0001" }

// chatMock is a scripted OpenAI-compatible chat endpoint.
type chatMock struct {
	mu      sync.Mutex
	content string
	calls   int
	images  int
}

func (m *chatMock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	m.mu.Lock()
	m.calls++
	if msgs, ok := body["messages"].([]any); ok && len(msgs) == 2 {
		parts, _ := msgs[1].(map[string]any)["content"].([]any)
		m.images += len(parts) - 1
	}
	c := m.content
	m.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"id": "gen-s4", "provider": "Mock", "model": "qwen/qwen4-35b-a3b",
		"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": c}}},
		"usage":   map[string]any{"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150, "cost": 0.0001}})
}

func (m *chatMock) stats() (int, int) { m.mu.Lock(); defer m.mu.Unlock(); return m.calls, m.images }

func chatConfig(t *testing.T, m *chatMock) providers.Config {
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("sk-test-not-a-real-key-0123456789\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := providers.OpenRouterDefaults(key)
	c.Connection.BaseURL = srv.URL + "/api/v1"
	c.Connection.AllowLoopbackHTTP = true
	c.Connection.RequestTimeout = 5 * time.Second
	return c
}

// ---- environment ------------------------------------------------------------------

type env struct {
	t        *testing.T
	ctx      context.Context
	pool     *pgxpool.Pool
	jobs     *postgres.JobStore
	steps    *postgres.StepStore
	sched    *postgres.SchedulerStore
	regions  *postgres.RegionStore
	cmp      *postgres.ComparisonStore
	transfer *postgres.TransferStore
	reads    *postgres.RegionReadService
	booru    *fakeBooru
	derivs   derivatives
	ledger   *memLedger
	gate     *budget.Gate
	arts     *artifactfs.Store
	space    vectors.Space
}

var (
	owner   = knowledge.Viewer{Principal: "client"}
	other   = knowledge.Viewer{Principal: "client2"}
	adminV  = knowledge.Viewer{Principal: "admin", Admin: true}
	detectP = jobs.Profile{ID: "or-qwen4-detect-v1", Capability: jobs.CapabilityDetection, Provider: "openrouter", Model: "qwen/qwen4-35b-a3b",
		ModelRevision: "unpinned", PreprocessingFingerprint: imaging.ProfileWholeJPEG1536, Connection: "openrouter",
		ContractVersion: providers.RegionDetectPromptID, Params: `{"max_regions":4}`}
	compareP = jobs.Profile{ID: "or-qwen4-compare-v2", Capability: jobs.CapabilityComparison, Provider: "openrouter", Model: "qwen/qwen4-35b-a3b",
		ModelRevision: "unpinned", PreprocessingFingerprint: imaging.ProfileWholeJPEG1536, Connection: "openrouter",
		ContractVersion: providers.ComparePromptID, Params: `{"max_tokens":640}`}
	embedP = jobs.Profile{ID: "emb-region", Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m", ModelRevision: "1",
		Dimension: 4, PreprocessingFingerprint: imaging.ProfileRegionJPEG1024}
)

func newEnv(t *testing.T) *env {
	pool := testPool(t)
	e := &env{t: t, ctx: ctxT(t), pool: pool, jobs: postgres.NewJobStore(pool), steps: postgres.NewStepStore(pool),
		sched: postgres.NewSchedulerStore(pool), regions: postgres.NewRegionStore(pool), cmp: postgres.NewComparisonStore(pool),
		transfer: postgres.NewTransferStore(pool), reads: postgres.NewRegionReadService(pool),
		booru: &fakeBooru{originals: map[int64][]byte{}}, derivs: derivatives{m: map[string]providerstep.Derivative{}}, ledger: &memLedger{}}
	var err error
	if e.gate, err = budget.NewGate(e.ledger, budget.PhaseSmoke, nil); err != nil {
		t.Fatal(err)
	}
	if e.arts, err = artifactfs.Open(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.arts.Close() })
	ps := postgres.NewProfileStore(pool)
	for _, p := range []jobs.Profile{detectP, compareP, embedP} {
		if _, err := ps.Register(e.ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	vs := postgres.NewVectorStore(pool)
	e.space = vectors.Space{ID: "s4region", Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone}
	if _, err := vs.CreateSpace(e.ctx, e.space); err != nil {
		t.Fatal(err)
	}
	if _, err := vs.AddMember(e.ctx, vectors.Member{SpaceID: e.space.ID, ProfileID: embedP.ID, Role: vectors.RoleBoth,
		Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeRegion}}); err != nil {
		t.Fatal(err)
	}
	return e
}

// seedAsset creates an active asset owned by ownerName with one stored
// revision whose bytes are a synthetic PNG, its Booru post and its whole
// derivative artifact.
func (e *env) seedAsset(ownerName string, tint uint8) content.RevisionRef {
	e.t.Helper()
	m, data := testImage(400, 300, tint)
	sum := sha256.Sum256(data)
	var ref content.RevisionRef
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO assets (source_type, source_key, owner_principal) VALUES ('staged_mock', $1, $2)
		RETURNING id::text, generation`, hex.EncodeToString(sum[:8]), ownerName).Scan(&ref.AssetID, &ref.Generation); err != nil {
		e.t.Fatal(err)
	}
	ref.Revision, ref.StoredSHA256 = 1, sum
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref) VALUES ($1, 1, $2, $3, $4)`,
		ref.AssetID, sum[:], len(data), "staged/"+ref.AssetID); err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO booru_instances (id, kind) VALUES ('test', 'moebooru') ON CONFLICT DO NOTHING`); err != nil {
		e.t.Fatal(err)
	}
	var post string
	var ext int64
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO booru_posts (booru_instance_id, external_post_id)
		VALUES ('test', (SELECT coalesce(max(external_post_id), 0) + 1 FROM booru_posts)) RETURNING id::text, external_post_id`).
		Scan(&post, &ext); err != nil {
		e.t.Fatal(err)
	}
	md := md5.Sum(data)
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO asset_storage (asset_id, asset_revision, booru_instance_id, state, booru_post_id,
		    upload_sha256, upload_size, media_type, stored_sha256, stored_size, booru_md5, transformed, provenance, verified_at)
		VALUES ($1, 1, 'test', 'stored', $2, $3, $4, 'image/png', $3, $4, $5, false, 'created', now())`,
		ref.AssetID, post, sum[:], len(data), hex.EncodeToString(md[:])); err != nil {
		e.t.Fatal(err)
	}
	e.booru.originals[ext] = data
	// Whole derivative (what the preprocessing team's artifact store
	// serves): rendered with the real profile, stored as an artifact row.
	prof := imaging.BuiltinProfiles()[imaging.ProfileWholeJPEG1536]
	ds, err := imaging.Derive(m, 1, imaging.DeriveRequest{Profile: prof})
	if err != nil {
		e.t.Fatal(err)
	}
	d := ds[0]
	fp := prof.Fingerprint()
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO preprocess_profiles (id, kind, algorithm_version, params, fingerprint)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, prof.ID, string(prof.Kind), prof.AlgorithmVersion, string(prof.Params), fp[:]); err != nil {
		e.t.Fatal(err)
	}
	sref, err := e.arts.Put(d.Bytes, d.MediaType)
	if err != nil {
		e.t.Fatal(err)
	}
	tr, _ := json.Marshal(d.Transform)
	td := d.Transform.Digest()
	var artID string
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO artifacts (asset_id, asset_revision, source_sha256, preprocess_profile_id, transform,
		    transform_digest, media_type, width, height, sha256, size_bytes, storage_ref)
		VALUES ($1, 1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING id::text`,
		ref.AssetID, sum[:], prof.ID, string(tr), td[:], d.MediaType, d.Width, d.Height, d.SHA256[:], len(d.Bytes), sref).Scan(&artID); err != nil {
		e.t.Fatal(err)
	}
	e.derivs.m[ref.AssetID] = providerstep.Derivative{Artifact: content.Artifact{ID: artID, Source: ref, PreprocessProfile: prof.ID,
		Transform: d.Transform, MediaType: d.MediaType, SHA256: d.SHA256, Size: int64(len(d.Bytes)), StorageRef: sref}, Data: d.Bytes}
	return ref
}

func (e *env) approve(ref content.RevisionRef) {
	e.t.Helper()
	if _, created, err := e.transfer.Approve(e.ctx, owner, ref.AssetID, "test approval"); err != nil || !created {
		e.t.Fatalf("approve: %v %v", created, err)
	}
}

func (e *env) guard() providerstep.Guard {
	return providerstep.Guard{Gate: e.gate, Connection: "openrouter", Dialect: "openrouter"}
}

// createJob creates a job on ref with plan p.
func (e *env) createJob(ref content.RevisionRef, p jobs.Plan, key string) jobs.Job {
	e.t.Helper()
	nj, err := p.NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: key, AssetID: ref.AssetID, AssetRevision: 1})
	if err != nil {
		e.t.Fatal(err)
	}
	j, created, err := e.jobs.Create(e.ctx, nj)
	if err != nil || !created {
		e.t.Fatalf("create job: %v %v", created, err)
	}
	return j
}

func (e *env) queueDue() {
	e.t.Helper()
	if _, err := e.sched.QueueDue(e.ctx, 100); err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.sched.SettleBlocked(e.ctx, 100); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) stepsNamed(j jobs.Job, name string) []jobs.Step {
	e.t.Helper()
	all, err := e.jobs.Steps(e.ctx, j.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []jobs.Step
	for _, s := range all {
		if s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

// run claims a queued step and executes h with the real fenced commit, or
// records the handler's failure like the worker runtime does.
func (e *env) run(j jobs.Job, st jobs.Step, h worker.Handler) error {
	e.t.Helper()
	st, err := e.steps.Get(e.ctx, st.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	if st.State != jobs.StateQueued {
		e.t.Fatalf("step %s/%s is %s, want queued", st.Name, st.BranchKey, st.State)
	}
	l, err := e.steps.Claim(e.ctx, postgres.ClaimRequest{StepID: st.ID, DispatchGeneration: st.DispatchGeneration, Owner: "w1", Lease: time.Minute})
	if err != nil {
		e.t.Fatal(err)
	}
	job, err := e.jobs.Get(e.ctx, j.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	commit, herr := h.Handle(e.ctx, worker.Task{Job: job, Step: st, Lease: l})
	if herr != nil {
		f, ok := herr.(*worker.Failure)
		if !ok {
			e.t.Fatalf("handler error is not classified: %v", herr)
		}
		if _, err := e.steps.Fail(e.ctx, l, f.Failure, 0); err != nil {
			e.t.Fatal(err)
		}
		return herr
	}
	if err := commit(e.ctx, l); err != nil {
		e.t.Fatalf("commit %s: %v", st.Name, err)
	}
	return nil
}

func (e *env) completeStatic(j jobs.Job, name string) {
	e.t.Helper()
	st := e.stepsNamed(j, name)[0]
	l, err := e.steps.Claim(e.ctx, postgres.ClaimRequest{StepID: st.ID, DispatchGeneration: st.DispatchGeneration, Owner: "w1", Lease: time.Minute})
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.steps.CompleteStep(e.ctx, l, postgres.StepResult{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.ctx, sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("count %q: %v", sql, err)
	}
	return n
}

func classOf(err error) (jobs.FailureClass, string) {
	if f, ok := err.(*worker.Failure); ok {
		return f.Class, f.Code
	}
	return "", ""
}

func plan(version string) jobs.Plan {
	steps := []jobs.StepSpec{
		{Name: "base", MaxAttempts: 3},
		// A required whole-image step that must never wait for regions.
		{Name: "whole", DependsOn: []string{"base"}, MaxAttempts: 3},
	}
	steps = append(steps, regions.Steps("base", "", detectP.ID, embedP.ID, 4)...)
	steps = append(steps, comparison.Steps("base", "", compareP.ID, 4)...)
	return jobs.Plan{Version: version, Steps: steps}
}

const detectOut = `{"regions":[{"label":"face","box":[250,250,500,500]},{"label":"character","box":[0,0,1000,1000]},{"label":"other","box":[0,0,10,10]}]}`

// compareOut repeats one evidence item three times (live models do): the
// adapter keeps it once and records two dropped duplicates.
const compareOut = `{"real_person":false,"character":{"verdict":"likely_same","confidence":0.8},"work":{"verdict":"likely_same","confidence":0.6},
 "evidence":[{"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"same red block"},
             {"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"same red block"},
             {"dimension":"work","relation":"supporting","cue":"art_style","image":"both","note":"same gradient"},
             {"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"same  red block"}]}`

func (e *env) handlers(detectMock, compareMock *chatMock, setID string) (worker.Handler, worker.Handler, worker.Handler, worker.Handler) {
	e.t.Helper()
	dc := chatConfig(e.t, detectMock)
	dcl, err := providers.NewClient(dc.Connection)
	if err != nil {
		e.t.Fatal(err)
	}
	det, err := providers.NewVLMDetector(dcl, providers.VLMDetectorConfig{ID: detectP.ID, MaxRegions: 4,
		ChatJSONConfig: providers.ChatJSONConfig{Model: dc.Vision.Model, Routing: dc.Vision.Routing, Prices: dc.Vision.Prices}})
	if err != nil {
		e.t.Fatal(err)
	}
	cc := chatConfig(e.t, compareMock)
	ccl, err := providers.NewClient(cc.Connection)
	if err != nil {
		e.t.Fatal(err)
	}
	cmpA, err := providers.NewCompare(ccl, providers.CompareConfig{ChatJSONConfig: providers.ChatJSONConfig{Model: cc.Vision.Model,
		Routing: cc.Vision.Routing, Prices: cc.Vision.Prices}})
	if err != nil {
		e.t.Fatal(err)
	}
	ps := postgres.NewProfileStore(e.pool)
	revs := postgres.NewAttributesStore(e.pool)
	dp := detectP
	dh, err := regions.NewDetectHandler(regions.DetectOptions{Mode: coreregions.ModeAlways, Policy: coreregions.Policy{MaxRegions: 4, MinSidePx: 16},
		Detector: det, Profile: &dp, Profiles: ps, Revisions: revs, Derivatives: e.derivs, Classifications: e.regions,
		Transfer: e.transfer, Guard: e.guard(), Commit: e.regions})
	if err != nil {
		e.t.Fatal(err)
	}
	ah, err := regions.NewAnalyzeHandler(regions.AnalyzeOptions{CropProfile: imaging.BuiltinProfiles()[imaging.ProfileRegionJPEG1024],
		Revisions: revs, Store: e.regions, Profiles: ps, Transfer: e.transfer,
		Cropper:   regions.StoredCropper{Posts: e.regions, Booru: e.booru, Decoder: inProcessDecoder{}, Artifacts: e.arts, MaxInputBytes: 8 << 20},
		Embedding: &regions.RegionEmbedding{Profile: embedP, Space: e.space, Embedder: &fakeEmbedder{}, Guard: e.guard()}})
	if err != nil {
		e.t.Fatal(err)
	}
	sh, err := comparison.NewSelectHandler(comparison.SelectOptions{Mode: coreregions.ModeAlways, MaxPairs: 4, Revisions: revs,
		Candidates: comparison.StoredSetSource{SetID: setID, Store: e.cmp}, Store: e.cmp})
	if err != nil {
		e.t.Fatal(err)
	}
	ph, err := comparison.NewPairHandler(comparison.PairOptions{Profile: compareP, Profiles: ps, Revisions: revs, Derivatives: e.derivs,
		Transfer: e.transfer, Comparer: cmpA, Guard: e.guard(), Store: e.cmp})
	if err != nil {
		e.t.Fatal(err)
	}
	return dh, ah, sh, ph
}

// candidateSet seeds an image-origin candidate set for origin with the
// given candidates in order (as the retrieval module would).
func (e *env) candidateSet(origin content.RevisionRef, cands ...content.RevisionRef) string {
	e.t.Helper()
	var id string
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO retrieval_candidate_sets (principal, query_kind, origin_asset_id, origin_revision, spaces,
		params, candidate_count) VALUES ('client', 'image', $1, 1, '[{"space_id":"s4region"}]', '{}', $2) RETURNING id::text`,
		origin.AssetID, len(cands)).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	for i, c := range cands {
		if _, err := e.pool.Exec(e.ctx, `INSERT INTO retrieval_candidates (set_id, ordinal, asset_id, asset_revision, components)
			VALUES ($1, $2, $3, 1, '[{"space_id":"s4region","distance":0.1}]')`, id, i, c.AssetID); err != nil {
			e.t.Fatal(err)
		}
	}
	return id
}

// ---- tests ----------------------------------------------------------------------------

func TestRegionsAndComparisonEndToEnd(t *testing.T) {
	e := newEnv(t)
	a := e.seedAsset("client", 10)
	b := e.seedAsset("client", 80)
	c := e.seedAsset("client", 160)
	d := e.seedAsset("client2", 200) // another owner's image
	e.approve(a)
	e.approve(b) // c is never approved
	if _, _, err := e.transfer.Approve(e.ctx, other, d.AssetID, ""); err != nil {
		t.Fatal(err)
	}
	setID := e.candidateSet(a, a, b, b, c, d)
	dm, cm := &chatMock{content: detectOut}, &chatMock{content: compareOut}
	dh, ah, sh, ph := e.handlers(dm, cm, setID)

	j := e.createJob(a, plan("t-s4-e2e-v1"), "e2e")
	e.queueDue()
	e.completeStatic(j, "base")
	e.queueDue()
	// The whole-image step is ready together with the optional branches
	// and completes before any region or comparison work ran.
	e.completeStatic(j, "whole")

	// ---- region detection: VLM over mock HTTP, bounded fan-out.
	if err := e.run(j, e.stepsNamed(j, regions.DetectStep)[0], dh); err != nil {
		t.Fatal(err)
	}
	if calls, images := dm.stats(); calls != 1 || images != 1 {
		t.Fatalf("detector calls %d images %d", calls, images)
	}
	sets, err := e.reads.RegionSets(e.ctx, owner, a.AssetID, 0, 10)
	if err != nil || len(sets) != 1 {
		t.Fatalf("sets %v %v", sets, err)
	}
	set := sets[0]
	if set.Outcome != jobs.BranchExpanded || set.Synthetic || !set.Detected || len(set.Regions) != 2 || set.Filtered != 1 ||
		set.InputArtifactID == "" || set.RequestRef == "" {
		t.Fatalf("set %+v", set)
	}
	// Boxes are in oriented source coordinates (400x300 source).
	if got := set.Regions[0].Detection.Box; got != (content.Rect{X: 100, Y: 75, W: 100, H: 75}) {
		t.Fatalf("box %+v", got)
	}
	children := e.stepsNamed(j, regions.AnalyzeStep)
	if len(children) != 2 {
		t.Fatalf("children %d", len(children))
	}
	e.queueDue()
	for _, ch := range children {
		if !ch.Optional || !ch.IsChild() {
			t.Fatalf("child %+v must be an optional child", ch)
		}
		if err := e.run(j, ch, ah); err != nil {
			t.Fatal(err)
		}
	}
	if n := e.count(`SELECT count(*) FROM region_outputs WHERE embedding_status = 'stored' AND vector_id IS NOT NULL`); n != 2 {
		t.Fatalf("region outputs with vectors: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM embedding_vectors WHERE input_scope = 'region' AND asset_id = $1 AND artifact_id IS NOT NULL`, a.AssetID); n != 2 {
		t.Fatalf("region vectors: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM artifacts a JOIN region_outputs o ON o.artifact_id = a.id
		WHERE a.preprocess_profile_id = 'region-jpeg-1024.v1' AND NOT a.synthetic AND a.transform->'Crop' IS NOT NULL`); n != 2 {
		t.Fatalf("crop artifacts: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM observations WHERE kind = 'region' AND asset_id = $1 AND artifact_id IS NOT NULL
		AND (value->>'detected')::boolean AND NOT (value->>'synthetic')::boolean`, a.AssetID); n != 2 {
		t.Fatalf("region observations: %d", n)
	}

	// ---- comparison: candidate set -> bounded pairs (self, duplicate
	// skipped; max 4) -> approval gate -> mock HTTP comparer.
	if err := e.run(j, e.stepsNamed(j, comparison.SelectStep)[0], sh); err != nil {
		t.Fatal(err)
	}
	pairs := e.stepsNamed(j, comparison.PairStep)
	if len(pairs) != 3 {
		t.Fatalf("pair children %d", len(pairs))
	}
	e.queueDue()
	var refused []string
	for _, p := range pairs {
		err := e.run(j, p, ph)
		if err != nil {
			cls, code := classOf(err)
			if cls != jobs.ClassBlockedAuthPaymentConfig || code != comparison.CodeTransferNotApproved {
				t.Fatalf("pair %s: %v", p.BranchKey, err)
			}
			refused = append(refused, p.BranchKey)
		}
	}
	// c is not approved; d is approved by its own owner (comparison is a
	// pipeline step, visibility is enforced at read time).
	if len(refused) != 1 {
		t.Fatalf("refused %v", refused)
	}
	if calls, images := cm.stats(); calls != 2 || images != 4 {
		t.Fatalf("comparison calls %d images %d (refused pairs must send nothing)", calls, images)
	}
	runs, hidden, err := e.reads.ComparisonRuns(e.ctx, owner, a.AssetID, 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs %v %v", runs, err)
	}
	if hidden != 1 || len(runs[0].Pairs) != 2 || runs[0].Skipped != 2 {
		t.Fatalf("hidden %d pairs %d skipped %d", hidden, len(runs[0].Pairs), runs[0].Skipped)
	}
	var judged, refusedPair corecmp.PairView
	for _, p := range runs[0].Pairs {
		switch p.B.AssetID {
		case b.AssetID:
			judged = p
		case c.AssetID:
			refusedPair = p
		}
	}
	// The unapproved pair has no result and reaches a terminal, explicit
	// state with its reason (it used to stay pending forever).
	if refusedPair.State != corecmp.StateRefused || refusedPair.Reason != corecmp.ReasonTransferNotApproved ||
		len(refusedPair.Judgments) != 0 || len(refusedPair.Evidence) != 0 || refusedPair.Dropped != (corecmp.EvidenceDrop{}) {
		t.Fatalf("refused pair %+v", refusedPair)
	}
	if n := e.count(`SELECT count(*) FROM comparison_results WHERE pair_id = $1`, refusedPair.ID); n != 0 {
		t.Fatal("a refused pair has no result")
	}
	if pv, err := e.reads.ComparisonPair(e.ctx, owner, refusedPair.ID); err != nil || pv.State != corecmp.StateRefused ||
		pv.Reason != corecmp.ReasonTransferNotApproved {
		t.Fatalf("pair view %+v %v", pv, err)
	}
	if judged.State != "judged" || len(judged.Judgments) != 2 || len(judged.Evidence) != 2 {
		t.Fatalf("judged %+v", judged)
	}
	// Evidence normalization: exact repeats (after note cleaning) are
	// kept once; the dropped count is provenance on the result, the
	// observations and the step output.
	if judged.Dropped != (corecmp.EvidenceDrop{Duplicates: 2}) {
		t.Fatalf("dropped %+v", judged.Dropped)
	}
	if n := e.count(`SELECT count(*) FROM comparison_results WHERE pair_id = $1 AND evidence_duplicates_dropped = 2
		AND evidence_over_cap_dropped = 0`, judged.ID); n != 1 {
		t.Fatal("result row must record the dropped duplicates")
	}
	if n := e.count(`SELECT count(*) FROM observations WHERE kind = 'comparison' AND asset_id = $1
		AND (value->'evidence_dropped'->>'duplicates')::int = 2 AND value->>'evidence_normalization' = 'acg-evidence-norm.v1'`, a.AssetID); n != 4 {
		// Two judged pairs (b and d), two observations each.
		t.Fatalf("observations with normalization provenance: %d", n)
	}
	// Policy: hair supports the character; art style alone does not make
	// the same work.
	if judged.Judgments[0].Verdict != corecmp.LikelySame || judged.Judgments[1].Verdict != corecmp.Inconclusive ||
		judged.Judgments[1].ModelVerdict != corecmp.LikelySame || judged.Judgments[1].Adjustment != "no_work_specific_support" {
		t.Fatalf("judgments %+v", judged.Judgments)
	}
	if n := e.count(`SELECT count(*) FROM observations WHERE kind = 'comparison' AND asset_id = $1
		AND value->'a'->>'namespace' = 'booeluo.depicted' AND score_kind = 'model_confidence_uncalibrated'`, a.AssetID); n != 4 {
		t.Fatalf("comparison observations %d", n)
	}
	// Nothing was merged.
	if n := e.count(`SELECT count(*) FROM graph_nodes WHERE merged_into IS NOT NULL`); n != 0 {
		t.Fatal("no entity may be merged by a comparison")
	}

	// ---- the job ends succeeded: only optional children failed.
	e.queueDue()
	job, err := e.jobs.Get(e.ctx, j.ID)
	if err != nil || job.State != jobs.StateSucceeded {
		t.Fatalf("job %s %v", job.State, err)
	}
	// Budget: one detection, two embeddings, two comparisons.
	if n := e.ledger.count(); n != 5 {
		t.Fatalf("reservations %d", n)
	}

	// ---- read visibility.
	if _, err := e.reads.RegionSets(e.ctx, other, a.AssetID, 0, 10); err == nil {
		t.Fatal("another principal must not see region sets")
	}
	if _, err := e.reads.RegionView(e.ctx, other, set.Regions[0].ID); err == nil {
		t.Fatal("another principal must not see a region")
	}
	if _, err := e.reads.ComparisonPair(e.ctx, owner, judged.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.reads.ComparisonRuns(e.ctx, adminV, a.AssetID, 10); err != nil {
		t.Fatal(err)
	}
	r, err := e.reads.RegionView(e.ctx, owner, set.Regions[1].ID)
	if err != nil || r.Regions[0].Output == nil || r.Regions[0].Output.EmbeddingStatus != coreregions.EmbeddingStored {
		t.Fatalf("region view %+v %v", r, err)
	}
	ap, err := e.reads.TransferApproval(e.ctx, owner, a.AssetID)
	if err != nil || !ap.Active() {
		t.Fatalf("approval %+v %v", ap, err)
	}
	if _, err := e.reads.TransferApproval(e.ctx, owner, c.AssetID); err == nil {
		t.Fatal("c was never approved")
	}

	// ---- quarantine (S5 integrity status changed) denies the region and
	// comparison reads to owners and administrators alike.
	quarantine := func(assetID string) {
		t.Helper()
		if _, err := e.pool.Exec(e.ctx, `INSERT INTO booru_instances (id, kind) VALUES ('qtest', 'moebooru') ON CONFLICT DO NOTHING`); err != nil {
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(e.ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status, quarantined)
			VALUES ($1, 1, 'qtest', 999999, 'changed', true)`, assetID); err != nil {
			t.Fatal(err)
		}
	}
	// The candidate side of the judged pair is quarantined: the pair is
	// denied, the origin's regions stay readable.
	quarantine(b.AssetID)
	for _, v := range []knowledge.Viewer{owner, adminV} {
		if _, err := e.reads.ComparisonPair(e.ctx, v, judged.ID); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s comparison pair with a quarantined side: %v", v.Principal, err)
		}
		if _, err := e.reads.RegionView(e.ctx, v, set.Regions[1].ID); err != nil {
			t.Fatalf("%s region of an unquarantined asset: %v", v.Principal, err)
		}
	}
	// The origin is quarantined: its regions and comparisons are denied.
	quarantine(a.AssetID)
	for _, v := range []knowledge.Viewer{owner, adminV} {
		if _, err := e.reads.RegionView(e.ctx, v, set.Regions[1].ID); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s region of a quarantined asset: %v", v.Principal, err)
		}
		if _, err := e.reads.RegionSets(e.ctx, v, a.AssetID, 0, 10); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s region sets of a quarantined asset: %v", v.Principal, err)
		}
		if _, _, err := e.reads.ComparisonRuns(e.ctx, v, a.AssetID, 10); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s comparisons of a quarantined asset: %v", v.Principal, err)
		}
	}
}

func TestRegionsWithoutApprovalSendNothingAndSyntheticIsLabeled(t *testing.T) {
	e := newEnv(t)
	a := e.seedAsset("client", 30)
	setID := e.candidateSet(a)
	dm, cm := &chatMock{content: detectOut}, &chatMock{content: compareOut}
	dh, _, sh, _ := e.handlers(dm, cm, setID)

	j := e.createJob(a, plan("t-s4-noapproval-v1"), "noapproval")
	e.queueDue()
	e.completeStatic(j, "base")
	e.queueDue()
	err := e.run(j, e.stepsNamed(j, regions.DetectStep)[0], dh)
	if cls, code := classOf(err); cls != jobs.ClassBlockedAuthPaymentConfig || code != regions.CodeTransferNotApproved {
		t.Fatalf("got %v", err)
	}
	if calls, _ := dm.stats(); calls != 0 || e.ledger.count() != 0 {
		t.Fatal("nothing may be sent or reserved without approval")
	}
	// Empty candidate set: the comparison branch records empty, no pairs.
	if err := e.run(j, e.stepsNamed(j, comparison.SelectStep)[0], sh); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM comparison_runs WHERE outcome = 'empty' AND pair_count = 0`); n != 1 {
		t.Fatal("empty run")
	}
	e.completeStatic(j, "whole")
	e.queueDue()
	job, _ := e.jobs.Get(e.ctx, j.ID)
	if job.State != jobs.StateSucceeded {
		t.Fatalf("job %s: an optional region failure must not fail the job", job.State)
	}

	// Synthetic detector, local: no approval needed for crops; embedding
	// skipped because the asset is not approved.
	syn, err := regions.NewDetectHandler(regions.DetectOptions{Mode: coreregions.ModeAlways, Policy: coreregions.DefaultPolicy(),
		Detector: regions.SyntheticDetector{}, Revisions: postgres.NewAttributesStore(e.pool), Derivatives: e.derivs, Commit: e.regions})
	if err != nil {
		t.Fatal(err)
	}
	ps := postgres.NewProfileStore(e.pool)
	an, err := regions.NewAnalyzeHandler(regions.AnalyzeOptions{CropProfile: imaging.BuiltinProfiles()[imaging.ProfileRegionJPEG1024],
		Revisions: postgres.NewAttributesStore(e.pool), Store: e.regions, Profiles: ps, Transfer: e.transfer,
		Cropper:   regions.StoredCropper{Posts: e.regions, Booru: e.booru, Decoder: inProcessDecoder{}, Artifacts: e.arts, MaxInputBytes: 8 << 20},
		Embedding: &regions.RegionEmbedding{Profile: embedP, Space: e.space, Embedder: &fakeEmbedder{}, Guard: e.guard()}})
	if err != nil {
		t.Fatal(err)
	}
	sp := jobs.Plan{Version: "t-s4-synthetic-v1", Steps: append([]jobs.StepSpec{{Name: "base", MaxAttempts: 3}},
		regions.Steps("base", "", "", embedP.ID, 4)...)}
	j2 := e.createJob(a, sp, "synthetic")
	e.queueDue()
	e.completeStatic(j2, "base")
	e.queueDue()
	if err := e.run(j2, e.stepsNamed(j2, regions.DetectStep)[0], syn); err != nil {
		t.Fatal(err)
	}
	e.queueDue()
	for _, ch := range e.stepsNamed(j2, regions.AnalyzeStep) {
		if err := e.run(j2, ch, an); err != nil {
			t.Fatal(err)
		}
	}
	sets, err := e.reads.RegionSets(e.ctx, owner, a.AssetID, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	var synth *coreregions.Set
	for i := range sets {
		if sets[i].Synthetic {
			synth = &sets[i]
		}
	}
	if synth == nil || synth.Detected || synth.Reason != "synthetic_fixed" || len(synth.Regions) != 2 {
		t.Fatalf("synthetic set %+v", synth)
	}
	for _, r := range synth.Regions {
		if !r.Synthetic || r.Output == nil || r.Output.EmbeddingStatus != coreregions.EmbeddingNotApproved || r.Output.VectorID != "" {
			t.Fatalf("synthetic region %+v", r)
		}
	}
	if n := e.count(`SELECT count(*) FROM artifacts WHERE synthetic AND preprocess_profile_id = 'region-jpeg-1024.v1'`); n != 2 {
		t.Fatalf("synthetic crops %d", n)
	}
	if n := e.count(`SELECT count(*) FROM observations WHERE kind = 'region' AND source_kind = 'computed'
		AND (value->>'synthetic')::boolean AND NOT (value->>'detected')::boolean`); n != 2 {
		t.Fatalf("synthetic observations %d", n)
	}
	if e.ledger.count() != 0 {
		t.Fatal("no paid call may happen without approval")
	}
}

func TestSchemaGuards(t *testing.T) {
	e := newEnv(t)
	a := e.seedAsset("client", 1)
	e.approve(a)
	if _, err := e.transfer.Revoke(e.ctx, owner, a.AssetID); err != nil {
		t.Fatal(err)
	}
	if ok, _ := e.transfer.ExternalTransferApproved(e.ctx, a.AssetID); ok {
		t.Fatal("revoked approval must deny")
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE asset_transfer_approvals SET revoked_at = NULL, revoked_by = NULL WHERE asset_id = $1`, a.AssetID); err == nil {
		t.Fatal("a revocation is final")
	}
	if _, _, err := e.transfer.Approve(e.ctx, other, a.AssetID, ""); err == nil {
		t.Fatal("only the owner (or an admin) may approve")
	}
	// A new grant after revocation is a new row.
	if _, created, err := e.transfer.Approve(e.ctx, owner, a.AssetID, "again"); err != nil || !created {
		t.Fatalf("re-approve %v %v", created, err)
	}
	if ok, _ := e.transfer.ExternalTransferApproved(e.ctx, a.AssetID); !ok {
		t.Fatal("re-approved")
	}
	// Deleted assets are never transferable.
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET lifecycle = 'deleted' WHERE id = $1`, a.AssetID); err != nil {
		t.Skipf("cannot mark asset deleted in this schema: %v", err)
	}
	if ok, _ := e.transfer.ExternalTransferApproved(e.ctx, a.AssetID); ok {
		t.Fatal("deleted asset must deny")
	}
}
