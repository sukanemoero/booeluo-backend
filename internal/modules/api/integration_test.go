package api_test

// Integration tests of the API module against a real PostgreSQL with
// pgvector, skipped unless BOOELUO_TEST_POSTGRES_DSN is set (see `make
// test-integration`). Each test uses its own schema.

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
)

const (
	itAdmin  = "it-admin-token-0123456789abcdefghijklmnop"
	itClient = "it-client-token-0123456789abcdefghijklmno"
	itOther  = "it-other-token-0123456789abcdefghijklmnop"
)

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// schemaPool returns a pool bound to a fresh, empty schema.
func schemaPool(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	ctx := testCtx(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "ita_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	// Small pools: tests of several packages share one server (max_connections).
	pc.MaxConns = 4
	pool, err := postgres.Connect(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	testSchemas.Store(pool, schema)
	t.Cleanup(func() { testSchemas.Delete(pool) })
	return pool, schema
}

// testSchemas maps each schemaPool pool to the schema its search_path
// selects, so migrators and checks get the real per-test schema.
var testSchemas sync.Map

// poolSchema returns the schema schemaPool bound pool to.
func poolSchema(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	v, ok := testSchemas.Load(pool)
	if !ok {
		t.Fatal("pool was not created by schemaPool")
	}
	return v.(string)
}

func migrate(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	m, err := postgres.NewMigrator(pool, poolSchema(t, pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// readiness builds the api's required checks like cmd/api does.
func readiness(t *testing.T, pool *pgxpool.Pool) api.Readiness {
	t.Helper()
	schema, err := postgres.NewSchemaCheck(pool, poolSchema(t, pool))
	if err != nil {
		t.Fatal(err)
	}
	return health.MustAggregator(health.AggregatorOptions{CacheTTL: -1, Logger: quietLog()},
		health.Registration{Checker: postgres.NewDatabaseCheck(pool), Required: true},
		health.Registration{Checker: schema, Required: true})
}

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	srv   *api.Server
	http  *httptest.Server
	asset jobs.Asset
}

func register(t *testing.T, pool *pgxpool.Pool, ref, data string) jobs.Asset {
	t.Helper()
	a, _, err := postgres.NewAssetStore(pool).Register(testCtx(t), jobs.AssetContent{SourceType: jobs.SourceFixture,
		StorageRef: ref, Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func newServer(t *testing.T, pool *pgxpool.Pool, mut func(*api.Options)) (*api.Server, *httptest.Server) {
	t.Helper()
	return newServerWith(t, pool, nil, mut)
}

// newServerWith is newServer with a hook to add stores (e.g. uploads).
func newServerWith(t *testing.T, pool *pgxpool.Pool, stores func(*api.Stores), mut func(*api.Options)) (*api.Server, *httptest.Server) {
	t.Helper()
	opts := api.Options{
		Principals: []api.PrincipalConfig{{Name: "admin", Admin: true, Token: itAdmin}, {Name: "client", Token: itClient},
			{Name: "other", Token: itOther}},
		MaxBodyBytes: 16 << 10, RequestTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
		DefaultPageSize: 20, MaxPageSize: 100,
		SSE: api.SSEOptions{PollInterval: 50 * time.Millisecond, KeepaliveInterval: 15 * time.Second,
			MaxDuration: 10 * time.Minute, MaxConnections: 16, BatchSize: 7},
		Logger: quietLog(),
	}
	if mut != nil {
		mut(&opts)
	}
	st := api.Stores{Jobs: postgres.NewJobStore(pool), Assets: postgres.NewAssetStore(pool),
		Results: postgres.NewResultStore(pool), Status: postgres.NewStatusStore(pool), Readiness: readiness(t, pool),
		Heartbeats: postgres.NewHeartbeatStore(pool)}
	if stores != nil {
		stores(&st)
	}
	srv, err := api.New(st, opts)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		srv.CloseStreams()
		ts.Close()
	})
	return srv, ts
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool, _ := schemaPool(t)
	t.Parallel()
	migrate(t, pool)
	if _, err := postgres.NewProfileStore(pool).Register(testCtx(t), mock.Profile()); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, pool: pool, asset: register(t, pool, "images/it.ppm", "P3\n1 1\n255\n1 2 3\n")}
	e.srv, e.http = newServer(t, pool, nil)
	return e
}

type response struct {
	code   int
	header http.Header
	body   []byte
}

func (e *env) do(method, path, token, body string, hdr map[string]string) response {
	e.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(testCtx(e.t), method, e.http.URL+path, rd)
	if err != nil {
		e.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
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

func (e *env) jobBody() string {
	return `{"asset_id":"` + e.asset.ID + `","asset_revision":1}`
}

type summary struct {
	ID                string  `json:"id"`
	State             string  `json:"state"`
	RetryCount        int     `json:"retry_count"`
	LastEventSeq      int64   `json:"last_event_seq"`
	CancelRequestedAt *string `json:"cancel_requested_at"`
	Steps             []struct {
		Name    string `json:"name"`
		State   string `json:"state"`
		Attempt int    `json:"attempt"`
		Error   *struct {
			Code string `json:"code"`
		} `json:"error"`
	} `json:"steps"`
	Result struct {
		Available  bool `json:"available"`
		Embeddings []struct {
			Dimension         int  `json:"dimension"`
			ProducedByThisJob bool `json:"produced_by_this_job"`
		} `json:"embeddings"`
	} `json:"result"`
}

func parse(t *testing.T, r response) summary {
	t.Helper()
	var s summary
	if err := json.Unmarshal(r.body, &s); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
	return s
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(testCtx(e.t), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// A failure before commit never yields 202: a trigger makes the accepting
// transaction fail at its last write (the job.accepted event). Nothing is
// persisted; once the fault is gone the same key creates the job.
func TestIntegrationAcceptOnlyAfterCommit(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	if _, err := e.pool.Exec(ctx, `
		CREATE FUNCTION fail_accept() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected failure before commit'; END; $$;
		CREATE TRIGGER fail_accept BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION fail_accept();`); err != nil {
		t.Fatal(err)
	}
	key := map[string]string{"Idempotency-Key": "commit-1"}
	r := e.do("POST", "/v1/jobs", itClient, e.jobBody(), key)
	if r.code == 202 || r.code == 200 || r.header.Get("Location") != "" || strings.Contains(string(r.body), "injected") {
		t.Fatalf("failed commit answered %d %s", r.code, r.body)
	}
	if n := e.count("SELECT count(*) FROM jobs"); n != 0 {
		t.Fatalf("jobs after failed commit = %d", n)
	}
	if _, err := e.pool.Exec(ctx, `DROP TRIGGER fail_accept ON job_events`); err != nil {
		t.Fatal(err)
	}
	r = e.do("POST", "/v1/jobs", itClient, e.jobBody(), key)
	s := parse(t, r)
	if r.code != 202 || r.header.Get("Location") != "/v1/jobs/"+s.ID || s.State != "pending" || s.LastEventSeq != 1 {
		t.Fatalf("retry after fault = %d %s", r.code, r.body)
	}
	if n := e.count("SELECT count(*) FROM jobs WHERE id = $1 AND principal = 'client' AND scope = $2", s.ID, api.ScopeCreateJob); n != 1 {
		t.Fatalf("job not durable: %d", n)
	}
}

func TestIntegrationIdempotency(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	key := map[string]string{"Idempotency-Key": "idem-1"}
	first := e.do("POST", "/v1/jobs", itClient, e.jobBody(), key)
	if first.code != 202 {
		t.Fatalf("create = %d %s", first.code, first.body)
	}
	id := parse(t, first).ID
	// Replay, also through the source_key form (same resolved content).
	for _, body := range []string{e.jobBody(), `{"source_key":"images/it.ppm"}`} {
		r := e.do("POST", "/v1/jobs", itClient, body, key)
		if r.code != 200 || parse(t, r).ID != id || r.header.Get("Idempotent-Replayed") != "true" {
			t.Fatalf("replay = %d %s", r.code, r.body)
		}
	}
	// Different content under the same key.
	other := register(t, e.pool, "images/other.ppm", "P3\n1 1\n255\n9 9 9\n")
	r := e.do("POST", "/v1/jobs", itClient, `{"asset_id":"`+other.ID+`","asset_revision":1}`, key)
	if r.code != 409 || !strings.Contains(string(r.body), "idempotency_conflict") {
		t.Fatalf("conflict = %d %s", r.code, r.body)
	}
	// Committed before a lost response: the replay returns the same job.
	nj, err := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "client", Scope: api.ScopeCreateJob,
		IdempotencyKey: "lost-response", AssetID: e.asset.ID, AssetRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	committed, _, err := postgres.NewJobStore(e.pool).Create(ctx, nj)
	if err != nil {
		t.Fatal(err)
	}
	r = e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "lost-response"})
	if r.code != 200 || parse(t, r).ID != committed.ID {
		t.Fatalf("replay after lost response = %d %s", r.code, r.body)
	}
	// Another principal with the same key gets its own job.
	r = e.do("POST", "/v1/jobs", itOther, e.jobBody(), key)
	if r.code != 202 || parse(t, r).ID == id {
		t.Fatalf("other principal = %d %s", r.code, r.body)
	}
	// Invalidated revision: no new job.
	if err := postgres.NewAssetStore(e.pool).InvalidateRevision(ctx, other.ID, 1); err != nil {
		t.Fatal(err)
	}
	r = e.do("POST", "/v1/jobs", itClient, `{"asset_id":"`+other.ID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": "inv"})
	if r.code != 422 || !strings.Contains(string(r.body), "asset_inactive") {
		t.Fatalf("invalidated = %d %s", r.code, r.body)
	}
	r = e.do("POST", "/v1/jobs", itClient, `{"asset_id":"`+e.asset.ID+`","asset_revision":7}`, map[string]string{"Idempotency-Key": "nf"})
	if r.code != 422 || !strings.Contains(string(r.body), "asset_not_found") {
		t.Fatalf("unknown revision = %d %s", r.code, r.body)
	}
}

// Concurrent requests with the same key create exactly one job.
func TestIntegrationConcurrentSameKey(t *testing.T) {
	e := newEnv(t)
	const n = 16
	var wg sync.WaitGroup
	codes := make([]int, n)
	ids := make([]string, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "race"})
			codes[i] = r.code
			if r.code == 200 || r.code == 202 {
				var s summary
				_ = json.Unmarshal(r.body, &s)
				ids[i] = s.ID
			}
		}()
	}
	wg.Wait()
	created := 0
	for i, c := range codes {
		switch c {
		case 202:
			created++
		case 200:
		default:
			t.Fatalf("request %d = %d", i, c)
		}
		if ids[i] != ids[0] || ids[i] == "" {
			t.Fatalf("different jobs returned: %v", ids)
		}
	}
	if created != 1 {
		t.Fatalf("created %d times, want once (%v)", created, codes)
	}
	if c := e.count("SELECT count(*) FROM jobs"); c != 1 {
		t.Fatalf("jobs = %d", c)
	}
	if c := e.count("SELECT count(*) FROM job_steps"); c != 1 {
		t.Fatalf("steps = %d", c)
	}
}

func TestIntegrationAuthAndVisibility(t *testing.T) {
	e := newEnv(t)
	r := e.do("POST", "/v1/jobs", "", e.jobBody(), map[string]string{"Idempotency-Key": "a"})
	if r.code != 401 {
		t.Fatalf("unauthenticated = %d", r.code)
	}
	r = e.do("POST", "/v1/jobs", "wrong-token-0123456789abcdefghijklmnopq", e.jobBody(), map[string]string{"Idempotency-Key": "a"})
	if r.code != 401 || e.count("SELECT count(*) FROM jobs") != 0 {
		t.Fatalf("bad token = %d", r.code)
	}
	id := parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "a"})).ID
	if r := e.do("GET", "/v1/jobs/"+id, itOther, "", nil); r.code != 404 {
		t.Fatalf("other principal = %d", r.code)
	}
	if r := e.do("GET", "/v1/jobs/"+id, itAdmin, "", nil); r.code != 200 {
		t.Fatalf("admin = %d", r.code)
	}
	if r := e.do("GET", "/v1/workers", itClient, "", nil); r.code != 403 {
		t.Fatalf("client workers = %d", r.code)
	}
	if r := e.do("GET", "/v1/workers", itAdmin, "", nil); r.code != 200 || !strings.Contains(string(r.body), `"ready":true`) {
		t.Fatalf("admin workers = %d %s", r.code, r.body)
	}
	var l struct {
		Items []summary `json:"items"`
	}
	r = e.do("GET", "/v1/jobs", itOther, "", nil)
	if err := json.Unmarshal(r.body, &l); err != nil || len(l.Items) != 0 {
		t.Fatalf("other listing = %s", r.body)
	}
	r = e.do("GET", "/v1/jobs", itClient, "", nil)
	if err := json.Unmarshal(r.body, &l); err != nil || len(l.Items) != 1 || l.Items[0].ID != id {
		t.Fatalf("client listing = %s", r.body)
	}
	r = e.do("GET", "/metrics", itAdmin, "", nil)
	if r.code != 200 || !strings.Contains(string(r.body), `booeluo_jobs{state="pending"} 1`) ||
		!strings.Contains(string(r.body), "booeluo_api_database_stats_up 1") || strings.Contains(string(r.body), id) {
		t.Fatalf("metrics = %d\n%s", r.code, r.body)
	}
}

func TestIntegrationCancelRetry(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	id := parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "c"})).ID
	if r := e.do("POST", "/v1/jobs/"+id+"/cancel", itOther, "", nil); r.code != 404 {
		t.Fatalf("foreign cancel = %d", r.code)
	}
	r := e.do("POST", "/v1/jobs/"+id+"/cancel", itClient, "", nil)
	s := parse(t, r)
	if r.code != 202 || s.State != "canceled" || s.CancelRequestedAt == nil {
		t.Fatalf("cancel = %d %s", r.code, r.body)
	}
	if r := e.do("POST", "/v1/jobs/"+id+"/cancel", itClient, "", nil); r.code != 202 {
		t.Fatalf("repeat cancel = %d", r.code)
	}
	r = e.do("POST", "/v1/jobs/"+id+"/retry", itClient, "", nil)
	if r.code != 409 || !strings.Contains(string(r.body), "job_canceled") {
		t.Fatalf("retry canceled = %d %s", r.code, r.body)
	}
	if n := e.count("SELECT count(*) FROM assets"); n != 1 {
		t.Fatal("cancel touched the asset")
	}

	// A permanently failed job can be retried once explicitly.
	id = parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "f"})).ID
	r = e.do("POST", "/v1/jobs/"+id+"/retry", itClient, "", nil)
	if r.code != 409 || !strings.Contains(string(r.body), "job_not_retryable") {
		t.Fatalf("retry pending = %d %s", r.code, r.body)
	}
	steps := postgres.NewStepStore(e.pool)
	st, err := postgres.NewJobStore(e.pool).Steps(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	d, err := steps.Queue(ctx, st[0].ID, postgres.DispatchMessage(""))
	if err != nil {
		t.Fatal(err)
	}
	l, err := steps.Claim(ctx, postgres.ClaimRequest{StepID: d.StepID, DispatchGeneration: d.DispatchGeneration, Owner: "w", Lease: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryPermanent, Code: "input_hash_mismatch", Message: "x"}, 0); err != nil {
		t.Fatal(err)
	}
	snap := parse(t, e.do("GET", "/v1/jobs/"+id, itClient, "", nil))
	if snap.State != "failed" || snap.Steps[0].Error == nil || snap.Steps[0].Error.Code != "input_hash_mismatch" || snap.Result.Available {
		t.Fatalf("failed snapshot = %+v", snap)
	}
	r = e.do("POST", "/v1/jobs/"+id+"/retry", itAdmin, "", nil)
	s = parse(t, r)
	if r.code != 202 || s.RetryCount != 1 || s.State != "pending" {
		t.Fatalf("retry = %d %s", r.code, r.body)
	}
	r = e.do("POST", "/v1/jobs/"+id+"/cancel", itClient, "", nil)
	if r.code != 202 {
		t.Fatalf("cancel after retry = %d", r.code)
	}
}

// sseEvent is one parsed frame.
type sseEvent struct {
	id    int64
	event string
	data  string
}

// readEvents reads frames from an open stream until stop returns true or
// the stream ends.
func readEvents(t *testing.T, body io.Reader, stop func(sseEvent) bool) []sseEvent {
	t.Helper()
	br := bufio.NewReader(body)
	var out []sseEvent
	var cur sseEvent
	hasID := false
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return out
		}
		line = strings.TrimSuffix(line, "\n")
		if line == "" {
			if hasID {
				out = append(out, cur)
				if stop(cur) {
					return out
				}
			}
			cur, hasID = sseEvent{}, false
			continue
		}
		k, v, _ := strings.Cut(line, ": ")
		switch k {
		case "id":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatalf("bad id %q", v)
			}
			cur.id, hasID = n, true
		case "event":
			cur.event = v
		case "data":
			cur.data = v
		}
	}
}

func (e *env) stream(ctx context.Context, path, lastID string) *http.Response {
	e.t.Helper()
	req, _ := http.NewRequestWithContext(ctx, "GET", e.http.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+itClient)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := e.http.Client().Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		e.t.Fatalf("stream = %d", resp.StatusCode)
	}
	return resp
}

// Events committed concurrently with repeated disconnects and Last-Event-ID
// reconnects are received exactly once, in order, without gaps.
func TestIntegrationSSEResumeUnderConcurrentCommits(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	id := parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "sse"})).ID
	store := postgres.NewJobStore(e.pool)
	const extra = 150
	writerDone := make(chan error, 1)
	go func() {
		for i := range extra {
			if _, err := store.AppendEvent(ctx, id, "test.tick", map[string]any{"i": i}); err != nil {
				writerDone <- err
				return
			}
		}
		writerDone <- nil
	}()

	var got []int64
	last := int64(0)
	for round := 0; last < extra+1; round++ {
		if round > 1000 {
			t.Fatal("too many rounds")
		}
		sctx, cancel := context.WithCancel(ctx)
		lastID := ""
		if round > 0 {
			lastID = strconv.FormatInt(last, 10)
		}
		resp := e.stream(sctx, "/v1/jobs/"+id+"/events", lastID)
		n := 0
		evs := readEvents(t, resp.Body, func(ev sseEvent) bool {
			n++
			return n >= 13 || ev.id >= extra+1 // disconnect mid-stream
		})
		cancel()
		resp.Body.Close()
		for _, ev := range evs {
			if ev.event == "reset" {
				t.Fatalf("unexpected reset: %+v", ev)
			}
			got = append(got, ev.id)
			last = ev.id
		}
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	for i, seq := range got {
		if seq != int64(i+1) {
			t.Fatalf("event %d has seq %d (skipped or duplicated): %v", i, seq, got)
		}
	}
	if len(got) != extra+1 {
		t.Fatalf("received %d events, want %d", len(got), extra+1)
	}
}

func TestIntegrationSSEResetAndEnd(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	id := parse(t, e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "r"})).ID
	resp := e.stream(ctx, "/v1/jobs/"+id+"/events", "9999")
	evs := readEvents(t, resp.Body, func(ev sseEvent) bool { return ev.event == "job.accepted" })
	resp.Body.Close()
	if len(evs) != 2 || evs[0].event != "reset" || evs[0].id != 0 || !strings.Contains(evs[0].data, `"reason":"cursor_ahead"`) ||
		evs[1].id != 1 {
		t.Fatalf("reset = %+v", evs)
	}
	// Cancel makes the job terminal: the stream replays everything, ends
	// with an end event and closes.
	if r := e.do("POST", "/v1/jobs/"+id+"/cancel", itClient, "", nil); r.code != 202 {
		t.Fatalf("cancel = %d", r.code)
	}
	resp = e.stream(ctx, "/v1/jobs/"+id+"/events", "")
	evs = readEvents(t, resp.Body, func(sseEvent) bool { return false })
	resp.Body.Close()
	if len(evs) < 3 || evs[len(evs)-1].event != "end" || !strings.Contains(evs[len(evs)-1].data, `"state":"canceled"`) {
		t.Fatalf("terminal stream = %+v", evs)
	}
	types := []string{}
	for _, ev := range evs {
		types = append(types, ev.event)
	}
	if fmt.Sprint(types) != "[job.accepted job.cancel_requested step.canceled job.state_changed end]" {
		t.Fatalf("events = %v", types)
	}
}

// Readiness fails before migration and passes after; liveness is
// independent.
func TestIntegrationReadiness(t *testing.T) {
	pool, _ := schemaPool(t)
	t.Parallel()
	_, ts := newServer(t, pool, nil)
	get := func(path string) (int, string) {
		resp, err := ts.Client().Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := get("/health/ready"); code != 503 || !strings.Contains(body, `"failing":["schema"]`) {
		t.Fatalf("before migration = %d %s", code, body)
	}
	if code, _ := get("/health/live"); code != 200 {
		t.Fatalf("live = %d", code)
	}
	migrate(t, pool)
	if code, body := get("/health/ready"); code != 200 {
		t.Fatalf("after migration = %d %s", code, body)
	}
}

// The stored job decides replays before the fixture is resolved again: a
// replay of the original source_key request still returns the job after a
// new revision was registered and after deactivation; a different body
// under the key (even a nonexistent source_key) is 409.
func TestIntegrationIdempotencyBeforeResolution(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	body := `{"source_key":"images/it.ppm"}`
	key := map[string]string{"Idempotency-Key": "src-1"}
	r := e.do("POST", "/v1/jobs", itClient, body, key)
	if r.code != 202 {
		t.Fatalf("create = %d %s", r.code, r.body)
	}
	id := parse(t, r).ID
	replay := func(what string) {
		t.Helper()
		r := e.do("POST", "/v1/jobs", itClient, body, key)
		if r.code != 200 || parse(t, r).ID != id || r.header.Get("Idempotent-Replayed") != "true" {
			t.Fatalf("replay %s = %d %s", what, r.code, r.body)
		}
	}
	// A new revision becomes current (written as a future revision
	// primitive would; P0 has none).
	for _, sql := range []string{
		`INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref)
		 VALUES ($1, 2, decode(repeat('ab', 32), 'hex'), 5, 'images/it.ppm')`,
		`UPDATE assets SET current_revision = 2 WHERE id = $1`,
	} {
		if _, err := e.pool.Exec(ctx, sql, e.asset.ID); err != nil {
			t.Fatal(err)
		}
	}
	replay("after a new revision")
	// A new key with the same body binds the new revision.
	r = e.do("POST", "/v1/jobs", itClient, body, map[string]string{"Idempotency-Key": "src-2"})
	var rev2 struct {
		Asset struct {
			Revision int `json:"revision"`
		} `json:"asset"`
	}
	if err := json.Unmarshal(r.body, &rev2); err != nil || r.code != 202 || rev2.Asset.Revision != 2 {
		t.Fatalf("new key = %d %s", r.code, r.body)
	}
	// Deactivation.
	if err := postgres.NewAssetStore(e.pool).InvalidateRevision(ctx, e.asset.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE assets SET lifecycle = 'deleted' WHERE id = $1`, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	replay("after deactivation")
	// Different bodies under the key: 409, not 422.
	for _, b := range []string{`{"source_key":"images/none.ppm"}`, `{"asset_id":"` + e.asset.ID + `","asset_revision":2}`} {
		r := e.do("POST", "/v1/jobs", itClient, b, key)
		if r.code != 409 || !strings.Contains(string(r.body), "idempotency_conflict") {
			t.Fatalf("%s = %d %s", b, r.code, r.body)
		}
	}
	if n := e.count("SELECT count(*) FROM jobs"); n != 2 {
		t.Fatalf("jobs = %d", n)
	}
}
