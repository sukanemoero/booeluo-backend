package acceptance

// Compose stack end-to-end check, run by tests/acceptance/stack.sh against a
// started acceptance project (normal or isolated mode). Gated by
// BOOELUO_ACC_STACK=1; every other input comes from the runner:
//
//	BOOELUO_ACC_API_URL            e.g. http://127.0.0.1:18090
//	BOOELUO_ACC_SECRETS_DIR        api_client_token, api_admin_token, postgres_password
//	BOOELUO_ACC_POSTGRES_DSN       DSN of the project's PostgreSQL (loopback port)
//	BOOELUO_ACC_FIXTURE_DIR        fixture root registered by migrate
//	BOOELUO_ACC_FIXTURE_REF        fixture reference (default images/gradient-4x4.ppm)
//	BOOELUO_ACC_IDLE               idle time before the first submission (default 20s,
//	                               above the Compose worker.drain_deadline of 15s)
//	BOOELUO_ACC_MIN_PRIOR_JOBS     optional: succeeded jobs that must already exist
//	                               (state kept across a restart)

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
)

func readSecret(t *testing.T, dir, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func TestStackEndToEnd(t *testing.T) {
	if os.Getenv("BOOELUO_ACC_STACK") != "1" {
		t.Skip("BOOELUO_ACC_STACK=1 is required (run through tests/acceptance/stack.sh)")
	}
	base, secrets, dsn := os.Getenv("BOOELUO_ACC_API_URL"), os.Getenv("BOOELUO_ACC_SECRETS_DIR"), os.Getenv("BOOELUO_ACC_POSTGRES_DSN")
	fixtureDir := os.Getenv("BOOELUO_ACC_FIXTURE_DIR")
	if base == "" || secrets == "" || dsn == "" || fixtureDir == "" {
		t.Fatal("BOOELUO_ACC_API_URL, BOOELUO_ACC_SECRETS_DIR, BOOELUO_ACC_POSTGRES_DSN and BOOELUO_ACC_FIXTURE_DIR are required")
	}
	ref := os.Getenv("BOOELUO_ACC_FIXTURE_REF")
	if ref == "" {
		ref = "images/gradient-4x4.ppm"
	}
	idle := 20 * time.Second
	if v := os.Getenv("BOOELUO_ACC_IDLE"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		idle = d
	}
	fixture, err := os.ReadFile(filepath.Join(fixtureDir, ref))
	if err != nil {
		t.Fatal(err)
	}
	c := newAPIClient(t, base, readSecret(t, secrets, "api_client_token"), readSecret(t, secrets, "api_admin_token"))
	pool, err := newAccPool(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// Durable state of an earlier run survives restarts and a repeated
	// migrate (stack.sh run sets the expected minimum).
	if v := os.Getenv("BOOELUO_ACC_MIN_PRIOR_JOBS"); v != "" {
		var min, n int
		if _, err := fmt.Sscan(v, &min); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(context.Background(),
			"SELECT count(*) FROM jobs WHERE state = 'succeeded'").Scan(&n); err != nil || n < min {
			t.Fatalf("succeeded jobs from earlier runs = %d (%v), want at least %d", n, err, min)
		}
	}

	// Readiness and auth.
	if r := c.do("GET", "/health/ready", "", nil, nil); r.code != 200 {
		t.Fatalf("ready = %d %s", r.code, r.body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if r, err := c.try(ctx, "GET", "/v1/jobs", "", "", nil, nil); err != nil || r.code != 401 {
		t.Fatalf("unauthenticated list = %d %v", r.code, err)
	}
	cancel()
	// System health view: every role has a fresh ready instance (earlier
	// instances of a restart are listed as stopped).
	c.waitSystem("all roles ready", 90*time.Second, systemView.allReady)

	// The roles idle longer than the worker drain deadline before work
	// arrives (regression guard: work must still be processed).
	t.Logf("idling %s before submitting", idle)
	time.Sleep(idle)

	run := time.Now().UTC().Format("20060102T150405.000")
	// Fixture job: 202, SSE to the end, snapshot, vector.
	r := c.submitFixture("acc-fixture-"+run, ref)
	if r.code != 202 && r.code != 200 {
		t.Fatalf("submit fixture = %d %s", r.code, r.body)
	}
	job := parseJob(t, r)
	evs := c.followSSE(job.ID, 0, 2*time.Minute)
	types := make([]string, len(evs))
	for i, ev := range evs {
		types[i] = ev.event
	}
	t.Logf("fixture job %s events: %v", job.ID, types)
	if types[0] != "job.accepted" || !strings.Contains(strings.Join(types, " "), "step.succeeded") {
		t.Fatalf("events = %v", types)
	}
	// Resume from the middle: the replay matches the first read exactly.
	mid := evs[len(evs)/2].id
	rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
	resp, err := c.openSSE(rctx, job.ID, mid)
	if err != nil {
		t.Fatal(err)
	}
	replay := readSSE(resp.Body, func(ev sseEvent) bool { return ev.event == "end" })
	resp.Body.Close()
	rcancel()
	if len(replay) != len(evs)-int(mid)+1 { // + end
		t.Fatalf("resume after %d returned %d events, want %d + end", mid, len(replay), len(evs)-int(mid))
	}
	for i, ev := range replay[:len(replay)-1] {
		want := evs[int(mid)+i]
		if ev.id != want.id || ev.event != want.event || ev.data != want.data {
			t.Fatalf("replayed event %+v, want %+v", ev, want)
		}
	}
	snap := c.job(job.ID)
	if snap.State != "succeeded" || !snap.Result.Available || len(snap.Result.Embeddings) != 1 ||
		snap.Result.Embeddings[0].Dimension != mock.Dimension || snap.Result.Embeddings[0].ProfileID != mock.ProfileID {
		t.Fatalf("snapshot = %+v", snap)
	}
	assertVector(t, pool, snap.Asset.ID, fixture)
	// Replay of the request returns the same job.
	if r := c.submitFixture("acc-fixture-"+run, ref); r.code != 200 || parseJob(t, r).ID != job.ID {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}

	// Staged mock upload: 202, succeeded, vector of the uploaded bytes.
	img := pngImage(t, int(time.Now().UnixNano()%251))
	r = c.upload("acc-upload-"+run, "image/png", img)
	if r.code != 202 {
		t.Fatalf("upload = %d %s", r.code, r.body)
	}
	up := parseJob(t, r)
	if j := c.waitJob(up.ID, 2*time.Minute); j.State != "succeeded" || !j.Result.Available {
		t.Fatalf("upload job = %+v", j)
	}
	assertVector(t, pool, up.Asset.ID, img)
	// Same key, same content: same job; different content: conflict.
	if r := c.upload("acc-upload-"+run, "image/png", img); r.code != 200 || parseJob(t, r).ID != up.ID {
		t.Fatalf("upload replay = %d %s", r.code, r.body)
	}
	if r := c.upload("acc-upload-"+run, "image/png", pngImage(t, 7)); r.code != 409 {
		t.Fatalf("upload conflict = %d %s", r.code, r.body)
	}

	// Metrics and worker status (admin).
	mctx, mcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer mcancel()
	m, err := c.try(mctx, "GET", "/metrics", c.admin, "", nil, nil)
	if err != nil || m.code != 200 || !strings.Contains(string(m.body), `booeluo_jobs{state="succeeded"}`) {
		t.Fatalf("metrics = %d %v", m.code, err)
	}
	fmt.Fprintf(os.Stderr, "stack e2e: fixture job %s and upload job %s succeeded\n", job.ID, up.ID)
}
