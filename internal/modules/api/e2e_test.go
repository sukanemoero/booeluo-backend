package api_test

// End-to-end core milestone over real PostgreSQL and NATS JetStream, with
// every role's module running in this process: HTTP POST -> coordinator ->
// outbox relay -> JetStream -> embedding worker -> PostgreSQL -> HTTP GET
// and SSE. Gated by BOOELUO_TEST_E2E=1 in addition to the PostgreSQL and
// NATS variables of `make test-integration`, because it deletes and
// recreates the IMAGEGRAPH_* streams and must not run concurrently with the
// natsjs package tests (`make test-e2e` runs it on its own).

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/staging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/coordinator"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/outbox"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func TestE2EFixtureJobOverHTTP(t *testing.T) {
	if os.Getenv("BOOELUO_TEST_E2E") != "1" || os.Getenv("BOOELUO_TEST_NATS_URL") == "" {
		t.Skip("BOOELUO_TEST_E2E=1 and BOOELUO_TEST_NATS_* are required; skipping end-to-end test")
	}
	pool, _ := schemaPool(t)
	ctx := testCtx(t)
	migrate(t, pool)
	if _, err := postgres.NewProfileStore(pool).Register(ctx, mock.Profile()); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "images"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "images", "e2e.ppm"), []byte("P3\n1 1\n255\n4 5 6\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root, err := fixturefs.Open(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	content, err := root.Inspect("images/e2e.ppm")
	_ = root.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := postgres.NewAssetStore(pool).Register(ctx, content); err != nil {
		t.Fatal(err)
	}

	inputs, err := fixturefs.OpenInputs(dir, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inputs.Close() })
	startPipeline(t, pool, inputs)

	e := &env{t: t, pool: pool}
	_, e.http = newServer(t, pool, nil)

	// Submit through HTTP by fixture key.
	r := e.do("POST", "/v1/jobs", itClient, `{"source_key":"images/e2e.ppm"}`, map[string]string{"Idempotency-Key": "e2e-1"})
	if r.code != 202 {
		t.Fatalf("submit = %d %s", r.code, r.body)
	}
	id := parse(t, r).ID

	// Follow the job over SSE from the beginning until it ends.
	resp := e.stream(ctx, "/v1/jobs/"+id+"/events", "")
	evs := readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.event == "end" })
	resp.Body.Close()
	var types []string
	for i, ev := range evs {
		types = append(types, ev.event)
		if ev.event != "end" && ev.id != int64(i+1) {
			t.Fatalf("event %d has id %d", i, ev.id)
		}
	}
	joined := strings.Join(types, " ")
	for _, want := range []string{"job.accepted", "step.queued", "step.running", "step.succeeded", "end"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("events %v lack %s", types, want)
		}
	}
	if types[0] != "job.accepted" || types[len(types)-1] != "end" || !strings.Contains(evs[len(evs)-1].data, `"state":"succeeded"`) {
		t.Fatalf("events = %v (%s)", types, evs[len(evs)-1].data)
	}

	// Snapshot: succeeded with the result available.
	snap := parse(t, e.do("GET", "/v1/jobs/"+id, itClient, "", nil))
	if snap.State != "succeeded" || len(snap.Steps) != 1 || snap.Steps[0].State != "succeeded" || snap.Steps[0].Attempt != 1 ||
		!snap.Result.Available || len(snap.Result.Embeddings) != 1 || snap.Result.Embeddings[0].Dimension != mock.Dimension ||
		!snap.Result.Embeddings[0].ProducedByThisJob {
		t.Fatalf("snapshot = %+v", snap)
	}
	if n := e.count("SELECT count(*) FROM embeddings"); n != 1 {
		t.Fatalf("embeddings = %d", n)
	}
	// A replay of the request returns the same, succeeded job.
	r = e.do("POST", "/v1/jobs", itClient, `{"source_key":"images/e2e.ppm"}`, map[string]string{"Idempotency-Key": "e2e-1"})
	if r.code != 200 || parse(t, r).ID != id || parse(t, r).State != "succeeded" {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}
	// A second job for the same revision reuses the effective result.
	r = e.do("POST", "/v1/jobs", itClient, `{"source_key":"images/e2e.ppm"}`, map[string]string{"Idempotency-Key": "e2e-2"})
	id2 := parse(t, r).ID
	deadline := time.Now().Add(60 * time.Second)
	for {
		s := parse(t, e.do("GET", "/v1/jobs/"+id2, itClient, "", nil))
		if s.State == "succeeded" {
			if !s.Result.Available || s.Result.Embeddings[0].ProducedByThisJob {
				t.Fatalf("reused snapshot = %+v", s)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("second job stuck in %s", s.State)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if r := e.do("GET", "/metrics", itAdmin, "", nil); !strings.Contains(string(r.body), `booeluo_jobs{state="succeeded"} 2`) {
		t.Fatalf("metrics:\n%s", r.body)
	}
}

// startPipeline resets and provisions the broker topology and runs the
// coordinator, outbox relay and embedding worker (reading inputs) until the
// test ends.
func startPipeline(t *testing.T, pool *pgxpool.Pool, inputs *fixturefs.Inputs) {
	t.Helper()
	ctx := testCtx(t)
	// Broker: clean, provisioned topology.
	conn, err := natsjs.Connect(ctx, config.NATSConfig{URL: os.Getenv("BOOELUO_TEST_NATS_URL"), User: os.Getenv("BOOELUO_TEST_NATS_USER"),
		Password: config.NewSecret(os.Getenv("BOOELUO_TEST_NATS_PASSWORD")), ConnectTimeout: 5 * time.Second,
		ReconnectWait: time.Second, MaxReconnects: 5}, "e2e-test", quietLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	for _, s := range []string{natsjs.JobsStream, natsjs.EventsStream} {
		if err := conn.JetStream().DeleteStream(ctx, s); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	if err := natsjs.NewProvisioner(conn.JetStream(), quietLog()).Provision(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}

	// Roles.
	coord, err := coordinator.New(postgres.NewSchedulerStore(pool), coordinator.Options{PollInterval: 100 * time.Millisecond,
		BatchSize: 10, ReclaimBatchSize: 10, Redispatch: jobs.RedispatchPolicy{StaleAfter: 15 * time.Minute, MaxRedispatches: 3},
		Retry: jobs.RetryPolicy{Base: time.Second, Max: time.Second}, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.New(postgres.NewOutboxStore(pool), natsjs.NewPublisher(conn.JetStream()), outbox.Options{Owner: "e2e-relay",
		BatchSize: 10, PollInterval: 100 * time.Millisecond, ClaimTTL: 30 * time.Second, PublishTimeout: 5 * time.Second,
		MaxAttempts: 5, Backoff: outbox.Backoff{Base: time.Second, Max: 5 * time.Second}, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	emb, err := mock.New(mock.Profile())
	if err != nil {
		t.Fatal(err)
	}
	h, err := embedding.New(postgres.NewAssetStore(pool), postgres.NewProfileStore(pool), postgres.NewStepStore(pool), inputs, emb, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	src, err := natsjs.NewPullConsumer(ctx, conn.JetStream(), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		t.Fatal(err)
	}
	wrk, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), h, worker.Options{
		Owner: "e2e-worker", Concurrency: 1, LeaseDuration: 10 * time.Second, RenewInterval: time.Second,
		HandlerTimeout: 30 * time.Second, StoreTimeout: 2 * time.Second, FetchMaxWait: time.Second, NakDelay: time.Second,
		DrainDeadline: e2eDrainDeadline, Retry: jobs.RetryPolicy{Base: time.Second, Max: time.Second}, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 3)
	for _, run := range []func(context.Context) error{coord.Run, relay.Run, wrk.Run} {
		go func() { done <- run(runCtx) }()
	}
	t.Cleanup(func() {
		stop()
		for range 3 {
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Error("a role did not stop")
			}
		}
	})

}

// Full P0 staged path: a generated PNG uploaded over HTTP is staged by the
// API (read-write), then the worker reads it from the same directory (made
// read-only before the pipeline runs), verifies size and hash and commits
// the deterministic mock embedding of exactly those bytes. The roles idle
// for longer than the worker's drain deadline before the upload, so a drain
// timer started at startup (an earlier bug) would make the job fail.
func TestE2EStagedUploadOverHTTP(t *testing.T) {
	if os.Getenv("BOOELUO_TEST_E2E") != "1" || os.Getenv("BOOELUO_TEST_NATS_URL") == "" {
		t.Skip("BOOELUO_TEST_E2E=1 and BOOELUO_TEST_NATS_* are required; skipping end-to-end test")
	}
	pool, _ := schemaPool(t)
	ctx := testCtx(t)
	migrate(t, pool)
	if _, err := postgres.NewProfileStore(pool).Register(ctx, mock.Profile()); err != nil {
		t.Fatal(err)
	}
	stagingDir := t.TempDir()
	st, err := staging.Open(stagingDir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	e := &env{t: t, pool: pool}
	_, e.http = newServerWith(t, pool, func(s *api.Stores) { s.Uploads, s.Staging = postgres.NewJobStore(pool), st }, func(o *api.Options) {
		o.Uploads = api.UploadOptions{Enabled: true, MaxBytes: 1 << 20, MaxPixels: 1 << 20, AllowedFormats: []media.Format{media.PNG}}
	})
	inputs, err := fixturefs.OpenInputs(t.TempDir(), stagingDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inputs.Close() })
	startPipeline(t, pool, inputs)
	time.Sleep(e2eDrainDeadline + time.Second) // idle beyond the drain deadline

	img := genPNG(t, 8, 8, 42)
	ue := &uploadEnv{env: e, dir: stagingDir, staging: st}
	r := ue.upload(itClient, "e2e-up-1", "image/png", img, false)
	if r.code != 202 {
		t.Fatalf("upload = %d %s", r.code, r.body)
	}
	u := parseUpload(t, r)
	// The worker never needs write access: make the staged tree read-only.
	readOnly(t, stagingDir)

	resp := e.stream(ctx, "/v1/jobs/"+u.ID+"/events", "")
	evs := readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.event == "end" })
	resp.Body.Close()
	if last := evs[len(evs)-1]; !strings.Contains(last.data, `"state":"succeeded"`) {
		t.Fatalf("job ended %s", last.data)
	}
	snap := parse(t, e.do("GET", "/v1/jobs/"+u.ID, itClient, "", nil))
	if snap.State != "succeeded" || !snap.Result.Available || snap.Steps[0].Attempt != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
	// The stored vector is the mock embedding of the uploaded bytes.
	var text string
	if err := pool.QueryRow(ctx, `SELECT embedding::text FROM embeddings WHERE asset_id = $1 AND asset_revision = 1`, u.Asset.ID).Scan(&text); err != nil {
		t.Fatal(err)
	}
	emb, err := mock.New(mock.Profile())
	if err != nil {
		t.Fatal(err)
	}
	want, err := emb.Embed(ctx, img)
	if err != nil {
		t.Fatal(err)
	}
	got := parseVector(t, text)
	if len(got) != len(want) {
		t.Fatalf("dimension %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("component %d = %v, want %v", i, got[i], want[i])
		}
	}
	// Replay returns the succeeded job.
	if r := ue.upload(itClient, "e2e-up-1", "image/png", img, false); r.code != 200 || parseUpload(t, r).State != "succeeded" {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}
}

// e2eDrainDeadline is the worker drain deadline used by startPipeline.
const e2eDrainDeadline = 5 * time.Second

func parseVector(t *testing.T, s string) []float32 {
	t.Helper()
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	var out []float32
	for _, p := range strings.Split(s, ",") {
		f, err := strconv.ParseFloat(p, 32)
		if err != nil {
			t.Fatalf("vector component %q: %v", p, err)
		}
		out = append(out, float32(f))
	}
	return out
}

// readOnly removes write permission from the tree (restored at cleanup so
// the temporary directory can be removed).
func readOnly(t *testing.T, dir string) {
	t.Helper()
	var dirs []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, p)
			return os.Chmod(p, 0o555)
		}
		return os.Chmod(p, 0o444)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, d := range dirs {
			_ = os.Chmod(d, 0o755)
		}
	})
}
