package acceptance

// Storage fault matrix (P1 B5, plan p1-storage-v1): real role processes,
// real Moebooru (pinned image) behind the Booru fault proxy, real process
// and container termination. Map of section 10/11 scenarios to tests:
// tests/acceptance/STORAGE.md. Run with tests/acceptance/storage.sh.
//
// What these tests can and cannot show: DB fencing (lease + fencing token)
// rejects stale local commits; it does not control the external HTTP side
// effect. An upload that may have reached Moebooru is never assumed not to
// have happened: it is reconciled by evidence (lookup by MD5, Moebooru's
// unique MD5 index on a tagless re-send) or left unresolved for an
// operator. No test claims exactly-once external upload execution; they
// check "no blind duplicate" (at most one post per stored MD5, re-sends
// only after the visibility window) and the durable local invariants.

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
)

func stored(j storageJob) bool { return j.State == "succeeded" && j.storageState() == "stored" }

// waitStored waits for a stored, succeeded job.
func (s *sstack) waitStored(id string, timeout time.Duration) storageJob {
	s.t.Helper()
	j := s.admin.waitTerminal(id, timeout)
	if !stored(j) {
		s.t.Fatalf("job %s = %s, want succeeded + stored (events %v)", id, j, s.eventTypes(id))
	}
	return j
}

// --- baseline ----------------------------------------------------------------

// Baseline: PNG upload stored and verified byte-identically, staging
// released only after verified storage and the retention period.
func TestAccStorageHappyPathAndRelease(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 32, 32)
	j := s.client.mustUpload("happy", img)
	if j.Input == nil || j.Input.SourceType != "staged_upload" || j.Input.Permanent || j.PlanVersion != storagePlan {
		t.Fatalf("acceptance = %s", j)
	}
	j = s.waitStored(j.ID, 2*time.Minute)
	row := s.assertStored(j, img)
	if row.provenance != "created" || *row.transformed {
		t.Fatalf("row %+v, want created and not transformed (PNG)", row)
	}
	if op, _ := s.opRowOf(j.ID); op.sendCount != 1 || op.state != "verified" {
		t.Fatalf("operation %+v", op)
	}
	if _, fwd := s.px.count(classUpload); fwd != 1 {
		t.Fatalf("uploads forwarded = %d", fwd)
	}
	// The upload was cleared by the real clamd before the send: one passed
	// verdict naming the engine and its signature version.
	if n := s.count(`SELECT count(*) FROM upload_security_verdicts v JOIN jobs j ON j.asset_id = v.asset_id
		WHERE j.id = $1 AND v.state = 'passed' AND v.engine LIKE 'ClamAV%' AND v.signature_version >= 1`, j.ID); n != 1 {
		t.Fatalf("passed clamd verdicts = %d", n)
	}
	if !s.stagedPresent(j.ID) {
		t.Fatal("staged original removed before the retention period")
	}
	waitFor(t, "staging released after retention", 3*time.Minute, func() bool {
		r, _ := s.storageRowOf(j.ID)
		return r.released && !s.stagedPresent(j.ID)
	})
	if v := s.client.storageJob(j.ID); v.Storage.Staging != "released" {
		t.Fatalf("view after release %s", v)
	}
	s.assertNoBooruWrites()
}

// --- acceptance crashes -----------------------------------------------------

// Fault: api killed inside the acceptance transaction of a storage upload.
// Invariant: no 202, no committed job/asset/storage row referencing the
// input; a replay with the same key is accepted exactly once and stored.
func TestAccStorageAPICrashBeforeAcceptance(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 24, 24)
	g := s.installGate("acc_gate_jobs", "jobs", "BEFORE INSERT", "true", "booeluo-api")
	type res struct {
		r   response
		err error
	}
	done := make(chan res, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r, err := s.client.try(ctx, "POST", "/v1/uploads?plan="+storagePlan, s.tokens[0], "image/png", img,
			map[string]string{"Idempotency-Key": "crash-before"})
		done <- res{r, err}
	}()
	g.waitBlocked(20 * time.Second)
	s.crash("api")
	if out := <-done; out.err == nil {
		t.Fatalf("client received %d %s from a crashed api", out.r.code, out.r.body)
	}
	for q, want := range map[string]int{"SELECT count(*) FROM jobs": 0, "SELECT count(*) FROM assets WHERE source_type = 'staged_upload'": 0,
		"SELECT count(*) FROM asset_storage": 0, "SELECT count(*) FROM outbox": 0} {
		if n := s.count(q); n != want {
			t.Fatalf("%s = %d after a crash before commit", q, n)
		}
	}
	files, _ := s.stagedFiles()
	t.Logf("staged files after the crash (unregistered orphans, removed by cleanup after orphan_grace): %d", len(files))
	g.release()
	s.start("api")
	s.waitReady("api")
	j := s.client.mustUpload("crash-before", img)
	s.waitStored(j.ID, 2*time.Minute)
	s.assertStored(j, img)
	if n := s.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Fatalf("jobs = %d", n)
	}
}

// Fault: the acceptance commits, the response is lost and the api is
// killed. Invariant: the replay returns the existing job (200, replayed);
// one job, one post.
func TestAccStorageAPICrashAfterAcceptance(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 24, 24)
	p := newProxy(t, s.apiAddr)
	p.setMode(proxyDropResponses)
	pc := newAPIClient(t, "http://"+p.addr(), s.tokens[0], s.tokens[1])
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		r, err := pc.try(ctx, "POST", "/v1/uploads?plan="+storagePlan, s.tokens[0], "image/png", img,
			map[string]string{"Idempotency-Key": "crash-after"})
		if err == nil {
			done <- fmt.Errorf("unexpected response %d", r.code)
			return
		}
		done <- nil
	}()
	waitFor(t, "accepted job committed", 20*time.Second, func() bool { return s.count("SELECT count(*) FROM jobs") == 1 })
	s.kill("api")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var committed string
	s.queryRow("SELECT id::text FROM jobs", nil, &committed)
	s.start("api")
	s.waitReady("api")
	r := s.client.uploadStorage("crash-after", img)
	if r.code != 200 || parseStorageJob(t, r).ID != committed {
		t.Fatalf("replay = %d %s, want 200 with job %s", r.code, r.body, committed)
	}
	j := s.waitStored(committed, 2*time.Minute)
	s.assertStored(j, img)
	if n := s.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Fatalf("jobs = %d", n)
	}
}

// --- idempotency and concurrency -------------------------------------------

// Duplicate submission: a replay returns the same job; the same bytes under
// a new key are a new revision bound to the same post (no second post, one
// storage record per revision, one booru_posts row).
func TestAccStorageDuplicateSubmission(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 24, 24)
	j1 := s.client.mustUpload("dup-a", img)
	r := s.client.uploadStorage("dup-a", img)
	if r.code != 200 || parseStorageJob(t, r).ID != j1.ID {
		t.Fatalf("replay = %d %s", r.code, r.body)
	}
	s.waitStored(j1.ID, 2*time.Minute)
	j2 := s.client.mustUpload("dup-b", img)
	if j2.ID == j1.ID || j2.Asset.ID == j1.Asset.ID {
		t.Fatalf("new key returned job %s asset %s", j2.ID, j2.Asset.ID)
	}
	s.waitStored(j2.ID, 2*time.Minute)
	r1, r2 := s.assertStored(j1, img), s.assertStored(j2, img)
	if r1.postID != r2.postID || r2.provenance == "created" {
		t.Fatalf("bindings %+v / %+v: want the same post, second not created", r1, r2)
	}
	if n := s.count(`SELECT count(*) FROM booru_posts WHERE external_post_id = $1`, r1.postID); n != 1 {
		t.Fatalf("booru_posts rows for post %d = %d", r1.postID, n)
	}
	if n := s.count(`SELECT count(*) FROM asset_storage`); n != 2 {
		t.Fatalf("asset_storage rows = %d, want 2 (one per revision)", n)
	}
	if ps := s.postsFor(img); len(ps) != 1 {
		t.Fatalf("posts with the bytes = %d", len(ps))
	}
	// The owner of the second upload does not learn the existing post.
	if v := s.client.storageJob(j2.ID); v.Storage.PostID != nil || v.Storage.Provenance != nil {
		t.Fatalf("client view of a duplicate binding exposes the post: %s", v)
	}
}

// Conflicting idempotency key: same key with other bytes or another plan
// is rejected (409) and leaves nothing behind; another principal's key
// space is separate.
func TestAccStorageConflictingIdempotencyKey(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	a, b := uniquePNG(t, 16, 16), uniquePNG(t, 16, 16)
	j := s.client.mustUpload("conflict", a)
	if r := s.client.uploadStorage("conflict", b); r.code != 409 || !strings.Contains(string(r.body), "idempotency_conflict") {
		t.Fatalf("same key, other bytes = %d %s", r.code, r.body)
	}
	if r := s.client.upload("conflict", "image/png", a); r.code != 409 {
		t.Fatalf("same key, other plan = %d %s", r.code, r.body)
	}
	if n := s.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Fatalf("jobs = %d", n)
	}
	j2 := s.client2.mustUpload("conflict", b)
	if j2.ID == j.ID {
		t.Fatal("another principal's key replayed the first principal's job")
	}
	s.waitStored(j.ID, 2*time.Minute)
	s.waitStored(j2.ID, 2*time.Minute)
	waitFor(t, "discarded conflict files gone", 10*time.Second, func() bool {
		files, temps := s.stagedFiles()
		return len(files) == 2 && len(temps) == 0
	})
}

// Concurrent uploads from two principals (two ingestion workers), with one
// image uploaded by both at once. Invariant: every job stored, owner and
// identity correct, one post per distinct content, no cross-principal
// visibility.
func TestAccStorageConcurrentUploads(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	s.startNamed(ingestionRole, "worker-ingestion-b", nil)
	s.waitReadyNamed("worker-ingestion-b")
	shared := uniquePNG(t, 20, 20)
	type up struct {
		c     *apiClient
		owner string
		img   []byte
		key   string
	}
	var ups []up
	for i := 0; i < 4; i++ {
		ups = append(ups, up{s.client, "client", uniquePNG(t, 20, 20), fmt.Sprintf("c1-%d", i)},
			up{s.client2, "client2", uniquePNG(t, 20, 20), fmt.Sprintf("c2-%d", i)})
	}
	ups = append(ups, up{s.client, "client", shared, "shared"}, up{s.client2, "client2", shared, "shared"})
	ids := make([]string, len(ups))
	var wg sync.WaitGroup
	errs := make(chan error, len(ups))
	for i, u := range ups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			r, err := u.c.try(ctx, "POST", "/v1/uploads?plan="+storagePlan, u.c.token, "image/png", u.img, map[string]string{"Idempotency-Key": u.key})
			if err != nil || r.code != 202 {
				errs <- fmt.Errorf("%s %s: %d %s %v", u.owner, u.key, r.code, r.body, err)
				return
			}
			ids[i] = parseStorageJob(t, r).ID
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i, u := range ups {
		j := s.waitStored(ids[i], 4*time.Minute)
		row := s.assertStored(j, u.img)
		var principal, owner string
		s.queryRow(`SELECT j.principal, a.owner_principal FROM jobs j JOIN assets a ON a.id = j.asset_id WHERE j.id = $1`, []any{ids[i]}, &principal, &owner)
		if principal != u.owner || owner != u.owner {
			t.Fatalf("job %s principal %s owner %s, want %s", ids[i], principal, owner, u.owner)
		}
		other := s.client2
		if u.owner == "client2" {
			other = s.client
		}
		if r := other.do("GET", "/v1/jobs/"+ids[i], "", nil, nil); r.code != 404 {
			t.Fatalf("other principal GET %s = %d", ids[i], r.code)
		}
		_ = row
	}
	if ps := s.postsFor(shared); len(ps) != 1 {
		t.Fatalf("posts of the shared image = %d", len(ps))
	}
	if n := s.count(`SELECT count(DISTINCT booru_post_id) FROM asset_storage`); n != len(ups)-1 {
		t.Fatalf("distinct posts bound = %d, want %d", n, len(ups)-1)
	}
	if n := s.count(`SELECT count(*) FROM (SELECT external_post_id FROM booru_posts GROUP BY 1 HAVING count(*) > 1) d`); n != 0 {
		t.Fatalf("%d posts recorded twice", n)
	}
}

// --- broker ------------------------------------------------------------------

// Fault: NATS stopped (container) while storage uploads are accepted.
// Invariant: accepted (202) and durable; outbox pending with attempts;
// staging retained; after NATS returns the job is stored, no role restart.
func TestAccStorageNATSUnavailable(t *testing.T) {
	c := containerControl(t, "nats")
	s := newStorageStack(t, storageOptions{})
	s.up()
	c.stop(t, c.nats)
	stopped := true
	t.Cleanup(func() {
		if stopped {
			c.start(t, c.nats)
		}
	})
	img := uniquePNG(t, 20, 20)
	j := s.client.mustUpload("nats-down", img)
	waitFor(t, "failed publish attempts recorded", 60*time.Second, func() bool {
		return s.count(`SELECT count(*) FROM outbox WHERE job_id = $1 AND status = 'pending' AND attempts >= 2 AND last_error IS NOT NULL`, j.ID) == 1
	})
	if !s.stagedPresent(j.ID) {
		t.Fatal("staged input missing during the broker outage")
	}
	if v := s.client.storageJob(j.ID); v.State == "failed" || v.State == "canceled" {
		t.Fatalf("job during outage %s", v)
	}
	c.start(t, c.nats)
	stopped = false
	j = s.waitStored(j.ID, 3*time.Minute)
	s.assertStored(j, img)
	s.alive("api", "coordinator", "outbox", ingestionRole)
}

// ingestionCommitGate holds the ingestion worker's result commit (the step
// update to succeeded) open.
func (s *sstack) ingestionCommitGate() *gate {
	return s.installGate("acc_gate_ingest_commit", "job_steps", "BEFORE UPDATE", "NEW.state = 'succeeded'", ingestionApp)
}

// Fault: the ingestion worker commits, its ACK is lost, it is killed; the
// broker redelivers the dispatch. Invariant: the redelivery is claimed
// safely (no new attempt, no second upload) and acknowledged.
func TestAccStorageDuplicateJetStreamDelivery(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	natsAddr := strings.TrimPrefix(os.Getenv("BOOELUO_ACC_NATS_URL"), "nats://")
	p := newProxy(t, natsAddr)
	s.extraEnv[ingestionRole] = []string{"BOOELUO_NATS_URL=nats://" + p.addr()}
	s.up()
	g := s.ingestionCommitGate()
	img := uniquePNG(t, 20, 20)
	j := s.client.mustUpload("dup-delivery", img)
	g.waitBlocked(60 * time.Second)
	p.setMode(proxyBlackhole)
	g.release()
	waitFor(t, "result committed", 30*time.Second, func() bool { st, _, _ := s.stepRow(j.ID); return st == "succeeded" })
	s.kill(ingestionRole)
	p.dropAll()
	if ci := s.ingestionConsumer(); ci.NumAckPending != 1 {
		t.Fatalf("ack pending = %d, want 1 (the ACK must not have reached the broker)", ci.NumAckPending)
	}
	s.start(ingestionRole)
	s.waitReady(ingestionRole)
	waitFor(t, "redelivery acknowledged", 3*time.Minute, func() bool {
		ci := s.ingestionConsumer()
		return ci.NumAckPending == 0 && ci.NumRedelivered == 0 && ci.Delivered.Consumer >= 2
	})
	st, attempt, _ := s.stepRow(j.ID)
	if st != "succeeded" || attempt != 1 {
		t.Fatalf("step %s attempt %d after the redelivery", st, attempt)
	}
	if _, fwd := s.px.count(classUpload); fwd != 1 {
		t.Fatalf("uploads forwarded = %d", fwd)
	}
	if op, _ := s.opRowOf(j.ID); op.sendCount != 1 {
		t.Fatalf("send_count %d", op.sendCount)
	}
	if ev := s.eventTypes(j.ID); countOf(ev, "step.succeeded") != 1 {
		t.Fatalf("events %v", ev)
	}
	s.assertStored(s.client.storageJob(j.ID), img)
}

// Fault: the worker cannot reach PostgreSQL, so every delivery of the
// dispatch is NAKed until the consumer's MaxDeliver (10) is exhausted.
// Invariant: the broker gives up, the durable step is not lost: the
// coordinator redispatches it (stale_dispatch_after) and it is stored
// once the worker recovers.
func TestAccStorageMaxDeliverExhaustion(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	pg := newTCPSwitch(t, net.JoinHostPort(s.pgHost, s.pgPort))
	host, port, _ := net.SplitHostPort(pg.addr())
	s.extraEnv[ingestionRole] = []string{"BOOELUO_POSTGRES_HOST=" + host, "BOOELUO_POSTGRES_PORT=" + port}
	s.up()
	pg.setRefuse(true)
	img := uniquePNG(t, 20, 20)
	j := s.client.mustUpload("maxdeliver", img)
	maxDeliver := natsjs.IngestionConsumerConfig().MaxDeliver
	waitFor(t, "deliveries exhausted", 25*time.Second, func() bool {
		ci := s.ingestionConsumer()
		return ci.Delivered.Consumer >= uint64(maxDeliver) && ci.NumAckPending == 0 && ci.NumPending == 0
	})
	si := s.streamInfo()
	t.Logf("exhausted: stream msgs %d; consumer %+v", si.State.Msgs, s.ingestionConsumer().Delivered)
	var gen int
	s.queryRow("SELECT dispatch_generation FROM job_steps WHERE job_id = $1", []any{j.ID}, &gen)
	if gen != 1 {
		t.Fatalf("dispatch generation %d before recovery (redispatched too early for this check)", gen)
	}
	pg.setRefuse(false)
	j = s.waitStored(j.ID, 3*time.Minute)
	s.queryRow("SELECT dispatch_generation FROM job_steps WHERE job_id = $1", []any{j.ID}, &gen)
	if gen < 2 {
		t.Fatalf("dispatch generation %d: stored without a redispatch?", gen)
	}
	s.assertStored(j, img)
	if _, fwd := s.px.count(classUpload); fwd != 1 {
		t.Fatalf("uploads forwarded = %d", fwd)
	}
}

// Fault: the jobs stream loses the dispatch: purged (retention loss) or
// deleted and re-provisioned by migrate. Invariant: PostgreSQL stays the
// source of truth; the coordinator redispatches and the job is stored.
func TestAccStorageStreamLossRecovery(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	for _, mode := range []string{"purged", "deleted"} {
		t.Run(mode, func(t *testing.T) {
			code, _ := s.term(ingestionRole, 30*time.Second)
			if code != 0 {
				t.Fatalf("worker exit %d", code)
			}
			img := uniquePNG(t, 20, 20)
			j := s.client.mustUpload("stream-"+mode, img)
			waitFor(t, "dispatch published", 30*time.Second, func() bool {
				return s.count(`SELECT count(*) FROM outbox WHERE job_id = $1 AND status = 'published'`, j.ID) == 1
			})
			nc := s.natsConn()
			js, err := jetstream.New(nc)
			must(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if mode == "purged" {
				st, err := js.Stream(ctx, natsjs.JobsStream)
				must(t, err)
				must(t, st.Purge(ctx))
			} else {
				must(t, js.DeleteStream(ctx, natsjs.JobsStream))
			}
			cancel()
			nc.Close()
			if mode == "deleted" {
				if s.jobsStreamExists() {
					t.Fatal("stream still exists")
				}
				s.migrate() // re-provision (migrate -provision-nats)
			}
			if si := s.streamInfo(); si.State.Msgs != 0 {
				t.Fatalf("stream holds %d messages after the loss", si.State.Msgs)
			}
			s.start(ingestionRole)
			s.waitReady(ingestionRole)
			j = s.waitStored(j.ID, 3*time.Minute)
			var gen int
			s.queryRow("SELECT dispatch_generation FROM job_steps WHERE job_id = $1", []any{j.ID}, &gen)
			if gen < 2 {
				t.Fatalf("dispatch generation %d", gen)
			}
			s.assertStored(j, img)
		})
	}
}

// --- worker stalls, crashes and leases -------------------------------------

// Fault: the worker uploading is stalled (SIGSTOP) while Moebooru already
// created the post; a second worker takes over after the lease expired.
// Invariant: the new attempt reconciles by lookup (no re-send); when the
// stalled worker resumes and receives the response, its stale observation
// and commit are fenced; one post, one binding.
func TestAccStorageStalledWorkerRecovery(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 20, 20)
	s.px.set(classUpload, actHold, true)
	j := s.client.mustUpload("stalled", img)
	h := s.px.waitHeld(classUpload, time.Minute)
	_, _, oldToken := s.stepRow(j.ID)
	s.signal(ingestionRole, syscall.SIGSTOP)
	stopped := true
	t.Cleanup(func() {
		if stopped {
			s.signal(ingestionRole, syscall.SIGCONT)
		}
	})
	s.startNamed(ingestionRole, "worker-ingestion-b", nil)
	s.waitReadyNamed("worker-ingestion-b")
	j = s.waitStored(j.ID, 3*time.Minute)
	row := s.assertStored(j, img)
	_, attempt, newToken := s.stepRow(j.ID)
	if attempt < 2 || newToken == oldToken || row.fencing != newToken || row.provenance != "reconciled" {
		t.Fatalf("attempt %d token %d (old %d), row %+v: want a later fenced attempt that reconciled", attempt, newToken, oldToken, row)
	}
	s.signal(ingestionRole, syscall.SIGCONT)
	stopped = false
	h.release <- true // the stale attempt now gets the 200
	time.Sleep(8 * time.Second)
	after, _ := s.storageRowOf(j.ID)
	if !after.same(row) {
		t.Fatalf("stale attempt changed the binding: %+v -> %+v", row, after)
	}
	if _, fwd := s.px.count(classUpload); fwd != 1 {
		t.Fatalf("uploads forwarded = %d (blind re-send)", fwd)
	}
	if ps := s.postsFor(img); len(ps) != 1 {
		t.Fatalf("posts = %d", len(ps))
	}
	s.alive(ingestionRole)
}

// Fault: worker SIGKILLed during the external upload, (a) after Moebooru
// processed it (response held then dropped), (b) before the request
// reached Moebooru (request held then dropped). Invariant: (a) the next
// attempt finds the post by lookup, no re-send; (b) the re-send happens
// only after upload_timeout + visibility_window since the recorded send.
func TestAccStorageWorkerCrashDuringUpload(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	t.Run("after-remote-processing", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		_, fwd0 := s.px.count(classUpload)
		s.px.set(classUpload, actHold, true)
		j := s.client.mustUpload("crash-up-a", img)
		h := s.px.waitHeld(classUpload, time.Minute)
		s.crash(ingestionRole)
		h.release <- false
		s.start(ingestionRole)
		j = s.waitStored(j.ID, 3*time.Minute)
		row := s.assertStored(j, img)
		if _, fwd := s.px.count(classUpload); fwd-fwd0 != 1 || row.provenance != "reconciled" {
			t.Fatalf("uploads forwarded %d, provenance %s: want 1 and reconciled", fwd-fwd0, row.provenance)
		}
	})
	t.Run("before-remote", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		seen0, fwd0 := s.px.count(classUpload)
		s.px.set(classUpload, actHoldRequest, true)
		j := s.client.mustUpload("crash-up-b", img)
		h := s.px.waitHeld(classUpload, time.Minute)
		var sendAt time.Time
		s.queryRow(`SELECT o.last_send_at FROM booru_upload_operations o JOIN jobs j ON j.asset_id = o.asset_id WHERE j.id = $1`, []any{j.ID}, &sendAt)
		s.crash(ingestionRole)
		h.release <- false
		s.start(ingestionRole)
		j = s.waitStored(j.ID, 3*time.Minute)
		row := s.assertStored(j, img)
		seen, fwd := s.px.count(classUpload)
		if seen-seen0 != 2 || fwd-fwd0 != 1 {
			t.Fatalf("uploads seen %d forwarded %d, want 2 and 1", seen-seen0, fwd-fwd0)
		}
		var resendAt time.Time
		s.queryRow(`SELECT o.last_send_at FROM booru_upload_operations o JOIN jobs j ON j.asset_id = o.asset_id WHERE j.id = $1`, []any{j.ID}, &resendAt)
		if gap := resendAt.Sub(sendAt); gap < 8*time.Second {
			t.Fatalf("re-send %s after the first send, before upload_timeout + visibility_window (8s)", gap)
		}
		if op, _ := s.opRowOf(j.ID); op.sendCount != 2 {
			t.Fatalf("send_count %d", op.sendCount)
		}
		t.Logf("provenance %s", row.provenance)
	})
}

// Fault: worker SIGKILLed after Moebooru confirmed the upload, inside the
// result commit. Invariant: the next attempt verifies the recorded post
// and commits; no second upload.
func TestAccStorageWorkerCrashAfterRemoteSuccess(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	g := s.ingestionCommitGate()
	img := uniquePNG(t, 20, 20)
	j := s.client.mustUpload("crash-after-remote", img)
	g.waitBlocked(time.Minute)
	if op, _ := s.opRowOf(j.ID); op.externalPostID == 0 || op.sendCount != 1 {
		t.Fatalf("operation before the crash %+v: want the confirmed post recorded", op)
	}
	s.crash(ingestionRole)
	g.release()
	s.start(ingestionRole)
	j = s.waitStored(j.ID, 3*time.Minute)
	row := s.assertStored(j, img)
	_, attempt, _ := s.stepRow(j.ID)
	if _, fwd := s.px.count(classUpload); fwd != 1 || attempt < 2 || row.provenance != "created" {
		t.Fatalf("uploads forwarded %d attempt %d provenance %s", fwd, attempt, row.provenance)
	}
}

// Fault: PostgreSQL (container) stopped while the worker verifies the
// stored original (read-back held), then restarted. Invariant: the
// accepted image is not lost: stored after recovery, one post, no re-send.
func TestAccStoragePostgresFailureDuringCommit(t *testing.T) {
	c := containerControl(t, "pg")
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 20, 20)
	s.px.set(classOriginal, actHold, true)
	j := s.client.mustUpload("pg-commit", img)
	h := s.px.waitHeld(classOriginal, time.Minute)
	c.stop(t, c.pg)
	stopped := true
	t.Cleanup(func() {
		if stopped {
			c.start(t, c.pg)
			s.waitPostgres(2 * time.Minute)
		}
	})
	h.release <- true
	time.Sleep(10 * time.Second)
	c.start(t, c.pg)
	stopped = false
	s.waitPostgres(2 * time.Minute)
	j = s.waitStored(j.ID, 4*time.Minute)
	s.assertStored(j, img)
	if _, fwd := s.px.count(classUpload); fwd != 1 {
		t.Fatalf("uploads forwarded = %d", fwd)
	}
}

// Fault: the uploading worker loses PostgreSQL (lease renewals fail) while
// its external upload is in flight; its lease expires and another worker
// completes the step. Invariant: the stale worker's later observation and
// commit are rejected by fencing; the binding stays the new attempt's.
func TestAccStorageLeaseExpiryDuringExternalOp(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	pg := newTCPSwitch(t, net.JoinHostPort(s.pgHost, s.pgPort))
	host, port, _ := net.SplitHostPort(pg.addr())
	s.extraEnv[ingestionRole] = []string{"BOOELUO_POSTGRES_HOST=" + host, "BOOELUO_POSTGRES_PORT=" + port}
	s.up()
	img := uniquePNG(t, 20, 20)
	s.px.set(classUpload, actHold, true)
	j := s.client.mustUpload("lease", img)
	h := s.px.waitHeld(classUpload, time.Minute)
	_, _, oldToken := s.stepRow(j.ID)
	pg.setMode(proxyBlackhole)
	s.startNamed(ingestionRole, "worker-ingestion-b", []string{"BOOELUO_POSTGRES_HOST=" + s.pgHost, "BOOELUO_POSTGRES_PORT=" + s.pgPort})
	s.waitReadyNamed("worker-ingestion-b")
	j = s.waitStored(j.ID, 3*time.Minute)
	row := s.assertStored(j, img)
	_, _, newToken := s.stepRow(j.ID)
	if newToken == oldToken || row.fencing != newToken {
		t.Fatalf("token %d (old %d), row %+v", newToken, oldToken, row)
	}
	pg.dropAll() // back to pass; the stale worker reconnects
	h.release <- true
	time.Sleep(10 * time.Second)
	after, _ := s.storageRowOf(j.ID)
	if !after.same(row) {
		t.Fatalf("stale worker changed the binding: %+v -> %+v", row, after)
	}
	// last_fencing_token is the token of the last recorded send (the stale
	// attempt's: the new attempt reconciled by lookup without sending).
	if op, _ := s.opRowOf(j.ID); op.fencing != oldToken || op.sendCount != 1 || op.externalPostID != row.postID || op.state != "verified" {
		t.Fatalf("operation %+v, want the single send of token %d verified for post %d", op, oldToken, row.postID)
	}
	if ps := s.postsFor(img); len(ps) != 1 {
		t.Fatalf("posts = %d", len(ps))
	}
	t.Logf("stale worker log mentions fencing: %v", s.logContains(ingestionRole, "fenc"))
}

// --- cancel race -------------------------------------------------------------

// Fault: the client cancels while the external upload is in flight.
// Invariant: truthful state: a confirmed post is still recorded (the step
// ends canceled with the binding), an unconfirmed one stays uncertain or
// unresolved with the staging retained; nothing is deleted from the Booru
// (cancellation is not external rollback); a canceled job is not revived
// by reconcile.
func TestAccStorageCancelRace(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	cancelJob := func(id string) {
		r := s.client.post("/v1/jobs/"+id+"/cancel", nil)
		if r.code != 202 && r.code != 200 {
			t.Fatalf("cancel = %d %s", r.code, r.body)
		}
	}
	t.Run("response-delivered", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		s.px.set(classUpload, actHold, true)
		j := s.client.mustUpload("cancel-a", img)
		h := s.px.waitHeld(classUpload, time.Minute)
		cancelJob(j.ID)
		h.release <- true
		j = s.admin.waitTerminal(j.ID, 2*time.Minute)
		if j.State != "canceled" {
			t.Logf("job state %s (cancel lost the race to the commit)", j.State)
		}
		row, _ := s.storageRowOf(j.ID)
		if row.state != "stored" {
			t.Fatalf("storage %+v: a confirmed upload must be recorded", row)
		}
		s.assertStored(j, img)
	})
	t.Run("response-lost", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		s.px.set(classUpload, actHold, true)
		j := s.client.mustUpload("cancel-b", img)
		h := s.px.waitHeld(classUpload, time.Minute)
		cancelJob(j.ID)
		h.release <- false
		j = s.admin.waitTerminal(j.ID, 2*time.Minute)
		if j.State != "canceled" {
			t.Fatalf("job %s", j)
		}
		if st := j.storageState(); st != "uncertain" && st != "unresolved" {
			t.Fatalf("storage of a canceled job with a lost response = %s, want uncertain/unresolved", st)
		}
		if !s.stagedPresent(j.ID) {
			t.Fatal("staging released for an uncertain upload")
		}
		if ps := s.postsFor(img); len(ps) != 1 || ps[0].Status != "active" {
			t.Fatalf("posts %+v: the post created upstream must still exist", ps)
		}
		if r := s.reconcile(j.ID); r.code != 409 || !strings.Contains(string(r.body), "job_canceled") {
			t.Fatalf("reconcile of a canceled job = %d %s", r.code, r.body)
		}
	})
	s.assertNoBooruWrites()
}

// --- Booru availability and lost responses ---------------------------------

// Fault: Moebooru unavailable before the upload: (a) answering 503
// (simulated at the proxy), (b) container stopped (real; the proxy answers
// 502 for refused connections). Invariant: bounded retries, staging
// retained, no false stored state; stored after recovery (b: via the
// client retry once the step's attempts are spent). The retention is long:
// a job that failed without any send would otherwise be discarded after
// it (P1 B5) while Moebooru is restarting.
func TestAccStorageBooruUnavailableBeforeUpload(t *testing.T) {
	s := newStorageStack(t, storageOptions{retention: 30 * time.Minute})
	s.up()
	t.Run("503", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		s.px.set(classUpload, actUnavailable, false)
		s.px.set(classLookup, actUnavailable, false)
		j := s.client.mustUpload("unavail-503", img)
		j = s.admin.waitStorageJob(j.ID, "failed attempts", time.Minute, func(j storageJob) bool {
			return len(j.Steps) > 0 && j.Steps[0].Attempt >= 2
		})
		if st := j.storageState(); st == "stored" || !s.stagedPresent(j.ID) {
			t.Fatalf("during the outage: %s", j)
		}
		t.Logf("during the outage: %s", j)
		s.px.passAll()
		j = s.admin.waitTerminal(j.ID, 2*time.Minute)
		if j.State == "failed" {
			if r := s.client.post("/v1/jobs/"+j.ID+"/retry", nil); r.code != 202 && r.code != 200 {
				t.Fatalf("retry = %d %s", r.code, r.body)
			}
		}
		j = s.waitStored(j.ID, 2*time.Minute)
		s.assertStored(j, img)
	})
	t.Run("container-stopped", func(t *testing.T) {
		c, name := booruContainer(t)
		img := uniquePNG(t, 20, 20)
		c.stop(t, name)
		stopped := true
		t.Cleanup(func() {
			if stopped {
				c.start(t, name)
				waitBooruUp(t, 5*time.Minute)
			}
		})
		j := s.client.mustUpload("unavail-stop", img)
		j = s.admin.waitTerminal(j.ID, 3*time.Minute)
		if j.State != "failed" || j.Steps[0].Attempt > ingestionMaxAtt || j.storageState() == "stored" {
			t.Fatalf("after the bounded retries: %s", j)
		}
		t.Logf("after the bounded retries: step %s, storage %s", j.stepCode(), j.storageState())
		c.start(t, name)
		stopped = false
		waitBooruUp(t, 5*time.Minute)
		if !s.stagedPresent(j.ID) {
			t.Fatal("staging not retained for a failed storage job")
		}
		r := s.client.post("/v1/jobs/"+j.ID+"/retry", nil)
		if r.code == 409 && strings.Contains(string(r.body), "reconcile_required") {
			r = s.reconcile(j.ID)
		}
		if r.code != 202 && r.code != 200 {
			t.Fatalf("recovery = %d %s", r.code, r.body)
		}
		j = s.waitStored(j.ID, 3*time.Minute)
		s.assertStored(j, img)
	})
}

// Fault: Moebooru accepts the upload but the response is lost. Invariant:
// (a) PNG: reconciled by lookup (evidence), one send, one post; (b) a
// transformed JPEG whose every upload response is lost: the lookup by the
// submitted MD5 cannot find it, re-sends are bounded by max_sends, the
// storage ends unresolved (staging retained) and an admin reconcile
// completes it without a second post.
func TestAccStorageAcceptedButResponseLost(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	t.Run("lookup-reconciles", func(t *testing.T) {
		img := uniquePNG(t, 20, 20)
		_, fwd0 := s.px.count(classUpload)
		s.px.set(classUpload, actDropResponse, true)
		j := s.client.mustUpload("lost-a", img)
		j = s.waitStored(j.ID, 2*time.Minute)
		row := s.assertStored(j, img)
		op, _ := s.opRowOf(j.ID)
		if _, fwd := s.px.count(classUpload); fwd-fwd0 != 1 || op.sendCount != 1 || row.provenance != "reconciled" {
			t.Fatalf("forwarded %d send_count %d provenance %s", fwd-fwd0, op.sendCount, row.provenance)
		}
	})
	t.Run("unresolved-then-reconcile", func(t *testing.T) {
		img := uniqueJPEGWithMetadata(t)
		s.px.set(classUpload, actDropResponse, false)
		j := s.client.mustUpload("lost-b", img)
		j = s.admin.waitTerminal(j.ID, 4*time.Minute)
		if j.State != "failed" || j.storageState() != "unresolved" || j.stepCode() != "upload_unresolved" {
			t.Fatalf("all responses lost: %s", j)
		}
		// Bounded: at most max_sends sends. With this suite's short retry
		// backoff the step's 8 attempts may be spent waiting out the
		// visibility window before max_sends is reached (attempts_exhausted
		// instead of booru_send_limit); both end unresolved.
		op, _ := s.opRowOf(j.ID)
		if op.sendCount < 1 || op.sendCount > s.o.maxSends {
			t.Fatalf("send_count %d, max_sends %d", op.sendCount, s.o.maxSends)
		}
		if seen, _ := s.px.count(classUpload); seen > s.o.maxSends+1 { // +1: the lookup-reconciles subtest
			t.Fatalf("%d uploads reached the proxy", seen)
		}
		t.Logf("unresolved after %d sends: %s", op.sendCount, j)
		if !s.stagedPresent(j.ID) {
			t.Fatal("staging released for an unresolved upload")
		}
		if r := s.client.post("/v1/jobs/"+j.ID+"/retry", nil); r.code != 409 {
			t.Fatalf("client retry of an unresolved storage = %d %s, want 409", r.code, r.body)
		}
		s.px.passAll()
		if r := s.admin.post("/v1/jobs/"+j.ID+"/storage/reconcile", []byte(`{"acknowledge_duplicate_risk": false}`)); r.code != 400 {
			t.Fatalf("reconcile without acknowledgement = %d", r.code)
		}
		if r := s.reconcile(j.ID); r.code != 202 && r.code != 200 {
			t.Fatalf("reconcile = %d %s", r.code, r.body)
		}
		j = s.waitStored(j.ID, 3*time.Minute)
		row := s.assertStored(j, img) // exactly one post for the stored MD5
		if !*row.transformed {
			t.Fatalf("JPEG with metadata not transformed: %+v", row)
		}
	})
	s.assertNoBooruWrites()
}

// --- retention and inputs ---------------------------------------------------

// Transformed JPEG (Moebooru strips metadata segments): separate upload and
// stored hashes, booru_md5 of the served bytes, and the submitted original
// retained past the retention period (release_transformed false), while a
// PNG uploaded alongside is released.
func TestAccStorageTransformedJPEGRetention(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	jpg, pngb := uniqueJPEGWithMetadata(t), uniquePNG(t, 20, 20)
	jj := s.client.mustUpload("jpeg", jpg)
	jp := s.client.mustUpload("png", pngb)
	jj, jp = s.waitStored(jj.ID, 2*time.Minute), s.waitStored(jp.ID, 2*time.Minute)
	row := s.assertStored(jj, jpg)
	if !*row.transformed || row.uploadSHA == row.storedSHA || row.booruMD5 == md5Hex(jpg) {
		t.Fatalf("JPEG row %+v: want transformed with separate hashes", row)
	}
	if *jj.Storage.UploadSHA256 != sha256Hex(jpg) || *jj.Storage.StoredSHA256 != row.storedSHA {
		t.Fatalf("view %s", jj)
	}
	waitFor(t, "PNG released", 3*time.Minute, func() bool { r, _ := s.storageRowOf(jp.ID); return r.released })
	time.Sleep(3 * time.Second) // more cleanup ticks
	r, _ := s.storageRowOf(jj.ID)
	if r.released || !s.stagedPresent(jj.ID) || s.client.storageJob(jj.ID).Storage.Staging != "retained" {
		t.Fatalf("transformed original released: %+v", r)
	}
}

// Fault: the staged input is corrupted or missing before the worker reads
// it. Invariant: safe failure, nothing sent to the Booru, no stored state.
func TestAccStorageMissingOrCorruptedStagedInput(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	if code, _ := s.term(ingestionRole, 30*time.Second); code != 0 {
		t.Fatalf("worker exit %d", code)
	}
	a, b := uniquePNG(t, 20, 20), uniquePNG(t, 20, 20)
	ja, jb := s.client.mustUpload("corrupt", a), s.client.mustUpload("missing", b)
	pa, pb := filepath.Join(s.staging, s.stagedRef(ja.ID)), filepath.Join(s.staging, s.stagedRef(jb.ID))
	bad := append([]byte{}, a...)
	bad[len(bad)/2] ^= 0xFF
	must(t, os.Chmod(pa, 0o600))
	must(t, os.WriteFile(pa, bad, 0o600))
	must(t, os.Remove(pb))
	s.start(ingestionRole)
	ja = s.admin.waitTerminal(ja.ID, 2*time.Minute)
	if ja.State != "failed" || ja.stepCode() != "input_content_mismatch" || ja.Steps[0].Error.Category != "permanent" {
		t.Fatalf("corrupted input: %s", ja)
	}
	jb = s.admin.waitTerminal(jb.ID, 3*time.Minute)
	if jb.State != "failed" || (jb.stepCode() != "input_unavailable" && jb.stepCode() != "input_not_found") {
		t.Fatalf("missing input: %s", jb)
	}
	for _, j := range []storageJob{ja, jb} {
		if st := j.storageState(); st == "stored" {
			t.Fatalf("false stored status: %s", j)
		}
	}
	if seen, _ := s.px.count(classUpload); seen != 0 {
		t.Fatalf("%d uploads sent for invalid inputs", seen)
	}
	if len(s.postsFor(a))+len(s.postsFor(bad))+len(s.postsFor(b)) != 0 {
		t.Fatal("a post exists for an invalid input")
	}
}

// Fault: staging quota exhausted (api.uploads.quota_bytes). Invariant: new
// input rejected with 507 and nothing behind; accepted inputs are never
// evicted: they are stored, and only their verified release frees quota.
func TestAccStorageStagingQuotaExhausted(t *testing.T) {
	img := func(t *testing.T) []byte { return uniquePNG(t, 64, 64) } // ~16 KiB of noise
	probe := len(uniquePNG(t, 64, 64))
	s := newStorageStack(t, storageOptions{uploadsMax: int64(probe) * 2, uploadsQuota: int64(probe)*3 + int64(probe)/2})
	s.up()
	if code, _ := s.term(ingestionRole, 30*time.Second); code != 0 {
		t.Fatalf("worker exit %d", code)
	}
	var accepted []storageJob
	var imgs [][]byte
	rejected := 0
	for i := 0; i < 8 && rejected == 0; i++ {
		b := img(t)
		r := s.client.uploadStorage(fmt.Sprintf("quota-%d", i), b)
		switch r.code {
		case 202:
			accepted = append(accepted, parseStorageJob(t, r))
			imgs = append(imgs, b)
		case 507:
			// One client fills the staging quota; with max_bytes_per_principal
			// equal to quota_bytes (the harness) its own share is reached at
			// the same point and checked first, so either code is the
			// expected refusal.
			if b := string(r.body); !strings.Contains(b, `"staging_quota_exceeded"`) &&
				!strings.Contains(b, `"staging_principal_quota_exceeded"`) {
				t.Fatalf("507 body %s", r.body)
			}
			rejected++
		default:
			t.Fatalf("upload %d = %d %s", i, r.code, r.body)
		}
	}
	if len(accepted) == 0 || rejected == 0 {
		t.Fatalf("accepted %d rejected %d", len(accepted), rejected)
	}
	if n := s.count("SELECT count(*) FROM jobs"); n != len(accepted) {
		t.Fatalf("jobs = %d", n)
	}
	files, temps := s.stagedFiles()
	if len(files) != len(accepted) || len(temps) != 0 {
		t.Fatalf("files %d temps %v, accepted %d", len(files), temps, len(accepted))
	}
	s.start(ingestionRole)
	for i, j := range accepted {
		s.assertStored(s.waitStored(j.ID, 2*time.Minute), imgs[i])
		if !s.stagedPresent(j.ID) {
			t.Fatal("accepted input removed before its retention period")
		}
	}
	if r := s.client.uploadStorage("quota-full-again", img(t)); r.code != 507 {
		t.Fatalf("upload while the quota is held by stored-but-unreleased inputs = %d (accepted inputs evicted?)", r.code)
	}
	waitFor(t, "verified inputs released", 3*time.Minute, func() bool {
		return s.count(`SELECT count(*) FROM asset_storage WHERE staging_released`) == len(accepted)
	})
	b := img(t)
	waitFor(t, "quota freed", 30*time.Second, func() bool { return s.client.uploadStorage("quota-after", b).code == 202 })
}

// Fault: the staging FILESYSTEM is full (a real 192 KiB tmpfs; quota much
// larger). Invariant: rejected with 507 insufficient_storage, no job, no
// partial file; accepted inputs are intact and stored.
func TestAccStorageStagingFilesystemFull(t *testing.T) {
	s := newStorageStack(t, storageOptions{stagingTmpfs: 192 << 10, uploadsMax: 128 << 10})
	s.up()
	if code, _ := s.term(ingestionRole, 30*time.Second); code != 0 {
		t.Fatalf("worker exit %d", code)
	}
	var accepted []storageJob
	var imgs [][]byte
	var last response
	for i := 0; i < 12; i++ {
		b := uniquePNG(t, 100, 100) // ~40 KiB of noise
		r := s.client.uploadStorage(fmt.Sprintf("fs-%d", i), b)
		if r.code != 202 {
			last = r
			break
		}
		accepted = append(accepted, parseStorageJob(t, r))
		imgs = append(imgs, b)
	}
	t.Logf("accepted %d, then %d %s", len(accepted), last.code, last.body)
	if last.code != 507 || !strings.Contains(string(last.body), "insufficient_storage") || len(accepted) == 0 {
		t.Fatalf("filesystem full: %d %s after %d accepted", last.code, last.body, len(accepted))
	}
	if n := s.count("SELECT count(*) FROM jobs"); n != len(accepted) {
		t.Fatalf("jobs = %d, accepted %d", n, len(accepted))
	}
	files, temps := s.stagedFiles()
	if len(files) != len(accepted) || len(temps) != 0 {
		t.Fatalf("files %v temps %v", files, temps)
	}
	s.waitReady("api")
	s.startRole(ingestionRole)
	for i, j := range accepted {
		s.assertStored(s.waitStored(j.ID, 2*time.Minute), imgs[i])
	}
}

// Fault: the Booru reports no post (lookup answers nothing) or no original
// (404) during verification. Invariant: never inferred as deleted or "not
// stored": the storage is not stored, staging retained, the post still
// exists upstream, nothing is deleted; reconcile completes it once the
// evidence is available.
func TestAccStorageMissingRemotePostOrOriginal(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	for _, tc := range []struct {
		name  string
		class booruClass
	}{{"original-404", classOriginal}, {"post-missing", classLookup}} {
		t.Run(tc.name, func(t *testing.T) {
			img := uniquePNG(t, 20, 20)
			s.px.set(tc.class, actNotFound, false)
			j := s.client.mustUpload("missing-"+tc.name, img)
			j = s.admin.waitStorageJob(j.ID, "verification failed", 4*time.Minute, func(j storageJob) bool {
				return j.State == "failed" || j.State == "succeeded"
			})
			if stored(j) {
				t.Fatalf("stored without verification evidence: %s", j)
			}
			t.Logf("outcome: %s", j)
			ps := s.postsFor(img)
			if len(ps) != 1 || ps[0].Status != "active" || sha256Hex(s.bd.original(ps[0])) != sha256Hex(img) {
				t.Fatalf("posts %+v: the post must still exist and serve the image", ps)
			}
			if !s.stagedPresent(j.ID) {
				t.Fatal("staging released without verified storage")
			}
			s.px.passAll()
			r := s.reconcile(j.ID)
			if r.code == 409 {
				r = s.client.post("/v1/jobs/"+j.ID+"/retry", nil)
			}
			if r.code != 202 && r.code != 200 {
				t.Fatalf("recovery = %d %s", r.code, r.body)
			}
			s.assertStored(s.waitStored(j.ID, 3*time.Minute), img)
		})
	}
	s.assertNoBooruWrites()
}

// Metadata acquisition fails after verified storage (B4):
// TestAccStorageMetadataFailureKeepsStorage in storage_metadata_test.go.

// Two principals upload identical bytes. Invariant: one post; each sees
// only its own job; the second principal does not learn the post ID or
// that the image existed (no post_id/provenance in its snapshot, list or
// events); administrators see the binding.
func TestAccStorageTwoPrincipalsIdenticalBytes(t *testing.T) {
	s := newStorageStack(t, storageOptions{})
	s.up()
	img := uniquePNG(t, 20, 20)
	j1 := s.waitStored(s.client.mustUpload("same-1", img).ID, 2*time.Minute)
	j2 := s.waitStored(s.client2.mustUpload("same-2", img).ID, 2*time.Minute)
	r1, r2 := s.assertStored(j1, img), s.assertStored(j2, img)
	if r1.postID != r2.postID || len(s.postsFor(img)) != 1 {
		t.Fatalf("bindings %+v %+v", r1, r2)
	}
	if v := s.client2.storageJob(j2.ID); v.Storage.PostID != nil || v.Storage.Provenance != nil || v.Storage.State != "stored" {
		t.Fatalf("second principal's view leaks: %s", v)
	}
	if v := s.admin.storageJob(j2.ID); v.Storage.PostID == nil || *v.Storage.PostID != r1.postID {
		t.Fatalf("admin view %s", v)
	}
	for _, c := range []struct {
		cl *apiClient
		id string
	}{{s.client2, j1.ID}, {s.client, j2.ID}} {
		if r := c.cl.do("GET", "/v1/jobs/"+c.id, "", nil, nil); r.code != 404 {
			t.Fatalf("cross-principal GET = %d", r.code)
		}
		if r := c.cl.post("/v1/jobs/"+c.id+"/cancel", nil); r.code != 404 {
			t.Fatalf("cross-principal cancel = %d", r.code)
		}
	}
	if r := s.client2.do("GET", "/v1/jobs?limit=100", "", nil, nil); strings.Contains(string(r.body), j1.ID) ||
		strings.Contains(string(r.body), fmt.Sprintf(`"post_id":%d`, r1.postID)) {
		t.Fatalf("client2 list leaks: %s", r.body)
	}
	for _, ev := range s.client2.followSSE(j2.ID, 0, 30*time.Second) {
		if strings.Contains(ev.data, fmt.Sprintf("%d", r1.postID)) && strings.Contains(ev.data, "post_id") {
			t.Fatalf("client2 event %s leaks the post: %s", ev.event, ev.data)
		}
	}
}

// Restart: all roles stopped gracefully (exit 0), PostgreSQL, NATS and
// Moebooru containers restarted. Invariant: storage records, bindings and
// originals unchanged; an accepted-but-unprocessed job survives and is
// stored afterwards; new uploads work.
func TestAccStorageRestartPersistence(t *testing.T) {
	c := containerControl(t, "pg", "nats")
	bc, bname := booruContainer(t)
	s := newStorageStack(t, storageOptions{})
	s.up()
	imgs := [][]byte{uniquePNG(t, 20, 20), uniqueJPEGWithMetadata(t)}
	var jobs []storageJob
	for i, b := range imgs {
		jobs = append(jobs, s.waitStored(s.client.mustUpload(fmt.Sprintf("persist-%d", i), b).ID, 2*time.Minute))
	}
	before := map[string]storageRow{}
	for _, j := range jobs {
		before[j.ID] = s.assertStored(j, imgsFor(jobs, imgs, j.ID))
	}
	if code, _ := s.term(ingestionRole, 30*time.Second); code != 0 {
		t.Fatalf("worker exit %d", code)
	}
	pending := uniquePNG(t, 20, 20)
	jp := s.client.mustUpload("persist-pending", pending)
	for _, r := range []string{"api", "coordinator", "outbox"} {
		if code, d := s.term(r, 30*time.Second); code != 0 {
			t.Fatalf("%s exit %d after %s", r, code, d)
		}
	}
	for _, n := range []string{c.pg, c.nats} {
		c.stop(t, n)
		c.start(t, n)
	}
	bc.stop(t, bname)
	bc.start(t, bname)
	waitBooruUp(t, 5*time.Minute)
	s.waitPostgres(2 * time.Minute)
	for _, r := range []string{"api", "coordinator", "outbox", ingestionRole} {
		s.start(r)
	}
	for _, r := range []string{"api", "coordinator", "outbox", ingestionRole} {
		s.waitReady(r)
	}
	for _, j := range jobs {
		after := s.assertStored(s.client.storageJob(j.ID), imgsFor(jobs, imgs, j.ID))
		if !after.same(before[j.ID]) {
			t.Fatalf("storage of %s changed across restart: %+v -> %+v", j.ID, before[j.ID], after)
		}
	}
	s.assertStored(s.waitStored(jp.ID, 3*time.Minute), pending)
	n := uniquePNG(t, 20, 20)
	s.assertStored(s.waitStored(s.client.mustUpload("persist-new", n).ID, 2*time.Minute), n)
}

func imgsFor(jobs []storageJob, imgs [][]byte, id string) []byte {
	for i, j := range jobs {
		if j.ID == id {
			return imgs[i]
		}
	}
	return nil
}

// Staging cleanup races (section 11): with a 1m retention, the cleanup loop
// runs while inputs are (a) being uploaded (response held), (b) being
// verified (original read-back held), (c) bound to a failed job that never
// sent anything, (d) about to be re-bound by a new job (duplicate bytes,
// new key) and (e) unresolved awaiting reconcile. Invariant: none of (a),
// (b), (e) is released or removed before verified storage, whatever (d)
// does; (c) is kept for the retention (it could be retried) and then
// discarded (P1 B5: staging discarded, file removed, retry 422
// input_invalidated); after completing each (deliver, reconcile) every
// input is released only after its verified storage.
//
// The long upload/request timeouts (to hold (a) and (b) past the retention)
// also lengthen the re-send window to 152s, so (e) is built to recover
// without a re-send: (c) fails on an unreadable staged file
// (input_unavailable, before any send), (e) has its only send's response
// lost while lookups find nothing (unresolved), and is reconciled by lookup
// once lookups work.
func TestAccStorageCleanupRaces(t *testing.T) {
	// The handler timeout covers upload + request + the security gate
	// budget of the scenario configuration (24s).
	s := newStorageStack(t, storageOptions{concurrency: 3, uploadTimeout: 150 * time.Second,
		requestTimeout: 150 * time.Second, handlerTimeout: 330 * time.Second, maxSends: 1})
	s.up()
	// (c) failed: the staged file is unreadable until the attempts are spent.
	if code, _ := s.term(ingestionRole, 30*time.Second); code != 0 {
		t.Fatalf("worker exit %d", code)
	}
	imgC := uniquePNG(t, 20, 20)
	jc := s.client.mustUpload("race-failed", imgC)
	pc := filepath.Join(s.staging, s.stagedRef(jc.ID))
	must(t, os.Chmod(pc, 0))
	t.Cleanup(func() { _ = os.Chmod(pc, 0o444) })
	s.start(ingestionRole)
	s.waitReady(ingestionRole)
	jc = s.admin.waitTerminal(jc.ID, 3*time.Minute)
	if jc.State != "failed" || jc.storageState() == "stored" {
		t.Fatalf("(c) %s", jc)
	}
	failedC := time.Now()
	t.Logf("(c) failed: %s / storage %s", jc.stepCode(), jc.storageState())
	// (e) unresolved: the only allowed send's response lost (max_sends 1)
	// and lookups answering nothing.
	imgE := uniquePNG(t, 20, 20)
	s.px.set(classUpload, actDropResponse, true)
	s.px.set(classLookup, actNotFound, false)
	je := s.client.mustUpload("race-unresolved", imgE)
	je = s.admin.waitTerminal(je.ID, 4*time.Minute)
	if je.storageState() != "unresolved" {
		t.Fatalf("(e) %s", je)
	}
	s.px.passAll()
	// (a) upload in flight, (b) verification in flight.
	imgA, imgB := uniquePNG(t, 20, 20), uniquePNG(t, 20, 20)
	s.px.set(classUpload, actHold, true)
	ja := s.client.mustUpload("race-upload", imgA)
	ha := s.px.waitHeld(classUpload, time.Minute)
	s.px.set(classOriginal, actHold, true)
	jb := s.client.mustUpload("race-verify", imgB)
	hb := s.px.waitHeld(classOriginal, time.Minute)
	t0 := time.Now()
	// (d) same bytes as (a), new key: its own revision and file. It may
	// complete (bound to the post (a)'s held send created) and be released
	// on its own schedule; that must never touch (a)'s file.
	jd := s.client.mustUpload("race-rebind", imgA)
	protected := []storageJob{ja, jb, je}
	for time.Since(t0) < 75*time.Second {
		for _, j := range protected {
			if r, _ := s.storageRowOf(j.ID); r.released || !s.stagedPresent(j.ID) {
				t.Fatalf("input of %s released/removed while not verified: %+v", j.ID, r)
			}
		}
		// (c) stays retryable for the retention (minus the cleanup tick
		// and clock margin).
		if time.Since(failedC) < 50*time.Second && !s.stagedPresent(jc.ID) {
			t.Fatalf("(c) input removed within the retention")
		}
		time.Sleep(2 * time.Second)
	}
	ha.release <- true
	hb.release <- true
	// (c) never sent anything: discarded after the retention, then
	// refused on retry.
	waitFor(t, "(c) discarded", 2*time.Minute, func() bool {
		return s.client.storageJob(jc.ID).Storage.Staging == "discarded" && !s.stagedPresent(jc.ID)
	})
	if r := s.client.post("/v1/jobs/"+jc.ID+"/retry", nil); r.code != 422 || !strings.Contains(string(r.body), "input_invalidated") {
		t.Fatalf("(c) retry after discard = %d %s", r.code, r.body)
	}
	if !slices.Contains(s.eventTypes(jc.ID), "staging.discarded") {
		t.Fatalf("(c) events %v", s.eventTypes(jc.ID))
	}
	if len(s.postsFor(imgC)) != 0 {
		t.Fatal("(c) a post exists for a never-sent upload")
	}
	if r := s.reconcile(je.ID); r.code != 202 && r.code != 200 {
		t.Fatalf("(e) reconcile = %d %s", r.code, r.body)
	}
	pairs := map[string][]byte{ja.ID: imgA, jb.ID: imgB, jd.ID: imgA, je.ID: imgE}
	for id, b := range pairs {
		s.assertStored(s.waitStored(id, 4*time.Minute), b)
	}
	waitFor(t, "verified inputs released", 3*time.Minute, func() bool {
		for id := range pairs {
			if r, _ := s.storageRowOf(id); !r.released || s.stagedPresent(id) {
				return false
			}
		}
		return true
	})
	if !slices.Contains(s.eventTypes(je.ID), "storage.reconcile_requested") {
		t.Fatalf("(e) events %v", s.eventTypes(je.ID))
	}
}
