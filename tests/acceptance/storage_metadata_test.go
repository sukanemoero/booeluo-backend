package acceptance

// Source metadata (P1 B4) and Booru authentication/TLS failure scenarios of
// the storage acceptance (STORAGE.md). Same gate and runner as
// storage_faults_test.go; worker-metadata runs with storageOptions.metadata
// and a short retry backoff (500ms..2s instead of the shipped 30s..5m).

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
)

// metaSnapshot is the part of the metadata snapshot the tests check.
type metaSnapshot struct {
	Tags     []string `json:"tags"`
	Status   string   `json:"status"`
	Width    int      `json:"width"`
	Height   int      `json:"height"`
	FileSize int64    `json:"file_size"`
	BooruMD5 string   `json:"booru_md5"`
}

func (j storageJob) snapshot(t *testing.T) metaSnapshot {
	t.Helper()
	var m metaSnapshot
	if j.Metadata == nil || len(j.Metadata.Snapshot) == 0 || string(j.Metadata.Snapshot) == "null" {
		t.Fatalf("job %s has no metadata snapshot: %s", j.ID, j)
	}
	must(t, json.Unmarshal(j.Metadata.Snapshot, &m))
	return m
}

// metaRow is the asset_metadata row of a job's asset revision.
type metaRow struct {
	state, errorCode, conflictMD5 string
	version                       int
}

func (s *sstack) metaRowOf(jobID string) (metaRow, bool) {
	s.t.Helper()
	if s.count(`SELECT count(*) FROM asset_metadata m JOIN jobs j ON j.asset_id = m.asset_id AND j.asset_revision = m.asset_revision
	  WHERE j.id = $1`, jobID) == 0 {
		return metaRow{}, false
	}
	var r metaRow
	var code, conflict *string
	var version *int
	s.queryRow(`SELECT m.state, m.error_code, m.conflict_md5, m.metadata_version FROM asset_metadata m
	  JOIN jobs j ON j.asset_id = m.asset_id AND j.asset_revision = m.asset_revision WHERE j.id = $1`, []any{jobID},
		&r.state, &code, &conflict, &version)
	if code != nil {
		r.errorCode = *code
	}
	if conflict != nil {
		r.conflictMD5 = *conflict
	}
	if version != nil {
		r.version = *version
	}
	return r, true
}

// waitRefreshed requests a metadata refresh of job id and waits for the
// refresh job to end; it returns the refresh job.
func (s *sstack) waitRefreshed(c *apiClient, id, key string) storageJob {
	s.t.Helper()
	r := c.refreshMetadata(id, key)
	if r.code != 202 {
		s.t.Fatalf("metadata refresh of %s = %d %s", id, r.code, r.body)
	}
	rj := parseStorageJob(s.t, r)
	rj = s.admin.waitTerminal(rj.ID, 2*time.Minute)
	if rj.PlanVersion != refreshPlan {
		s.t.Fatalf("refresh job plan %q, want %s", rj.PlanVersion, refreshPlan)
	}
	return rj
}

// readyRaw returns the HTTP status and body of a role's /health/ready.
func (s *sstack) readyRaw(name string) (int, string) {
	s.t.Helper()
	resp, err := http.Get("http://" + s.health[name] + "/health/ready")
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	var b bytes.Buffer
	_, _ = b.ReadFrom(resp.Body)
	return resp.StatusCode, b.String()
}

// assertNoSecrets fails when any role log, the job snapshots or the job
// events of ids contain one of the secrets.
func (s *sstack) assertNoSecrets(secrets []string, ids ...string) {
	s.t.Helper()
	logs, _ := filepath.Glob(filepath.Join(s.dir, "*.log"))
	for _, l := range logs {
		b, err := os.ReadFile(l)
		must(s.t, err)
		for _, sec := range secrets {
			if sec != "" && bytes.Contains(b, []byte(sec)) {
				s.t.Fatalf("log %s contains a secret", filepath.Base(l))
			}
		}
	}
	for _, id := range ids {
		var payloads string
		s.queryRow(`SELECT coalesce(string_agg(payload::text, ' '), '') FROM job_events WHERE job_id = $1`, []any{id}, &payloads)
		views := []string{payloads, string(s.admin.do("GET", "/v1/jobs/"+id, "", nil, nil).body)}
		for _, v := range views {
			for _, sec := range secrets {
				if sec != "" && strings.Contains(v, sec) {
					s.t.Fatalf("job %s (snapshot or events) contains a secret", id)
				}
			}
		}
	}
	s.t.Logf("no secret in %d role logs, snapshots or events of %d jobs", len(logs), len(ids))
}

// --- p1-storage-v2 happy path -------------------------------------------------

// Baseline of the metadata plan: a p1-storage-v2 upload is stored and
// verified first, then its source metadata is read (read-only) and recorded
// as version 1 (available, snapshot MD5 = the verified stored MD5). A
// repeated refresh observes the same snapshot (no new version). A
// p1-storage-v1 upload on the same stack has no metadata step or object.
func TestAccStorageV2HappyPath(t *testing.T) {
	s := newStorageStack(t, storageOptions{metadata: true})
	s.up()
	img := uniquePNG(t, 34, 30)
	j := s.client.mustUploadV2("v2-happy", img)
	j = s.waitStored(j.ID, 2*time.Minute)
	row := s.assertStored(j, img)
	if row.provenance != "created" {
		t.Fatalf("row %+v, want created", row)
	}
	if st, att, _ := j.step("ingestion"); st != "succeeded" || att != 1 {
		t.Fatalf("ingestion step %s/%d", st, att)
	}
	if st, att, _ := j.step("metadata"); st != "succeeded" || att != 1 {
		t.Fatalf("metadata step %s/%d: %s", st, att, j)
	}
	// Order: storage verified before the metadata read.
	evs := s.eventTypes(j.ID)
	iStored, iMeta := -1, -1
	for i, e := range evs {
		switch e {
		case "storage.stored":
			iStored = i
		case "metadata.acquired":
			iMeta = i
		}
	}
	if iStored < 0 || iMeta < 0 || iStored > iMeta {
		t.Fatalf("events %v: want storage.stored before metadata.acquired", evs)
	}
	v := s.client.storageJob(j.ID)
	if v.metadataState() != "available" || v.Metadata.Version == nil || *v.Metadata.Version != 1 || v.Metadata.ErrorCode != nil {
		t.Fatalf("owner metadata view %s", v)
	}
	snap := v.snapshot(t)
	if snap.BooruMD5 != row.booruMD5 || snap.Width != 34 || snap.Height != 30 || snap.FileSize != int64(len(img)) || snap.Status != "active" {
		t.Fatalf("snapshot %+v, storage %+v", snap, row)
	}
	t.Logf("snapshot tags %v (uploaded without tags)", snap.Tags)
	if m, _ := s.metaRowOf(j.ID); m.state != "available" || m.version != 1 {
		t.Fatalf("asset_metadata %+v", m)
	}
	_, metaFwd := s.px.count(classMetadata)
	if metaFwd != 1 {
		t.Fatalf("metadata reads forwarded = %d, want 1", metaFwd)
	}
	// Idempotent refresh: same snapshot, no new version.
	rj := s.waitRefreshed(s.client, j.ID, "v2-happy-refresh")
	if rj.State != "succeeded" || rj.Asset.ID != j.Asset.ID {
		t.Fatalf("refresh job %s", rj)
	}
	if ev := s.eventTypes(rj.ID); countOf(ev, "metadata.unchanged") != 1 || countOf(ev, "metadata.acquired") != 0 {
		t.Fatalf("refresh events %v", ev)
	}
	if v := s.client.storageJob(j.ID); v.Metadata.Version == nil || *v.Metadata.Version != 1 || v.metadataState() != "available" {
		t.Fatalf("after refresh %s", v)
	}
	if n := s.count(`SELECT count(*) FROM booru_post_metadata`); n != 1 {
		t.Fatalf("metadata versions = %d, want 1", n)
	}
	// Storage-only plan beside it: no metadata step, no metadata object, no read.
	img1 := uniquePNG(t, 18, 18)
	j1 := s.waitStored(s.client.mustUpload("v1-beside-v2", img1).ID, 2*time.Minute)
	s.assertStored(j1, img1)
	if j1.Metadata != nil || len(j1.Steps) != 1 {
		t.Fatalf("p1-storage-v1 job has metadata: %s", j1)
	}
	if _, f := s.px.count(classMetadata); f != 2 {
		t.Fatalf("metadata reads forwarded = %d, want 2 (v2 job + refresh)", f)
	}
	s.assertNoBooruWrites()
}

// --- metadata failure keeps storage -----------------------------------------

// Fault: the Booru metadata read fails after verified storage.
// Invariant: the storage stays stored and verified (row unchanged, post and
// original intact), the staged original follows the storage retention rule
// (kept until retention after verification, then released), the job fails
// only in its metadata step, the metadata state is failed (or
// content_conflict), no Booru write; after recovery an explicit refresh
// makes the metadata available.
func TestAccStorageMetadataFailureKeepsStorage(t *testing.T) {
	s := newStorageStack(t, storageOptions{metadata: true})
	s.up()

	// Every metadata attempt is answered 503 (transient: all 6 attempts,
	// the last one records the failure).
	t.Run("booru-unavailable", func(t *testing.T) {
		s.px.set(classMetadata, actUnavailable, false)
		img := uniquePNG(t, 26, 22)
		j := s.client.mustUploadV2("meta-503", img)
		j = s.admin.waitTerminal(j.ID, 3*time.Minute)
		if j.State != "failed" || j.storageState() != "stored" {
			t.Fatalf("job %s, want failed with storage stored", j)
		}
		if st, _, _ := j.step("ingestion"); st != "succeeded" {
			t.Fatalf("ingestion step %s", st)
		}
		st, att, code := j.step("metadata")
		if st != "failed" || att != metadataMaxAtt || code != "metadata_booru_unavailable" {
			t.Fatalf("metadata step %s attempt %d code %s, want failed/%d/metadata_booru_unavailable", st, att, code, metadataMaxAtt)
		}
		before := s.assertStored(j, img)
		if seen, fwd := s.px.count(classMetadata); seen != metadataMaxAtt || fwd != 0 {
			t.Fatalf("metadata reads seen %d forwarded %d, want %d/0", seen, fwd, metadataMaxAtt)
		}
		v := s.client.storageJob(j.ID)
		if v.metadataState() != "failed" || v.Metadata.ErrorCode == nil || *v.Metadata.ErrorCode != "metadata_booru_unavailable" ||
			v.Metadata.Version != nil || v.storageState() != "stored" {
			t.Fatalf("owner view %s", v)
		}
		if m, _ := s.metaRowOf(j.ID); m.state != "failed" || m.errorCode != "metadata_booru_unavailable" {
			t.Fatalf("asset_metadata %+v", m)
		}
		if !s.stagedPresent(j.ID) || before.released {
			t.Fatal("staged original released right after the metadata failure (before retention)")
		}
		ev := s.eventTypes(j.ID)
		if countOf(ev, "storage.stored") != 1 || countOf(ev, "metadata.failed") != 1 {
			t.Fatalf("events %v", ev)
		}
		// Retry of the failed job is not how metadata is re-read; a refresh
		// after recovery is.
		s.px.passAll()
		rj := s.waitRefreshed(s.client, j.ID, "meta-503-refresh")
		if rj.State != "succeeded" {
			t.Fatalf("refresh job %s (events %v)", rj, s.eventTypes(rj.ID))
		}
		v = s.client.storageJob(j.ID)
		if v.metadataState() != "available" || v.Metadata.Version == nil || *v.Metadata.Version != 1 || v.snapshot(t).BooruMD5 != before.booruMD5 {
			t.Fatalf("after refresh %s", v)
		}
		if after, _ := s.storageRowOf(j.ID); !after.same(before) {
			t.Fatalf("storage row changed by metadata work: %+v -> %+v", before, after)
		}
		// Retention: released after verified storage + retention although
		// the job failed (its metadata step), never before.
		waitFor(t, "staging released after retention", 3*time.Minute, func() bool {
			r, _ := s.storageRowOf(j.ID)
			return r.released && !s.stagedPresent(j.ID)
		})
		after, _ := s.storageRowOf(j.ID)
		if after.state != "stored" || after.postID != before.postID || after.booruMD5 != before.booruMD5 {
			t.Fatalf("storage after release %+v", after)
		}
		s.assertStored(j, img)
		s.assertNoBooruWrites()
	})

	// The metadata read reports a different MD5 for the stored post (the
	// proxy rewrites "md5" in the 200 answer; Moebooru is untouched).
	t.Run("content-conflict", func(t *testing.T) {
		s.px.passAll()
		seen0, _ := s.px.count(classMetadata)
		s.px.set(classMetadata, actRewriteMD5, false)
		img := uniquePNG(t, 27, 23)
		j := s.client.mustUploadV2("meta-conflict", img)
		j = s.admin.waitTerminal(j.ID, 3*time.Minute)
		if j.State != "failed" || j.storageState() != "stored" {
			t.Fatalf("job %s, want failed with storage stored", j)
		}
		st, att, code := j.step("metadata")
		if st != "failed" || att != 1 || code != "metadata_content_conflict" {
			t.Fatalf("metadata step %s attempt %d code %s, want failed/1/metadata_content_conflict (permanent)", st, att, code)
		}
		if seen, _ := s.px.count(classMetadata); seen-seen0 != 1 {
			t.Fatalf("metadata reads %d, want 1", seen-seen0)
		}
		before := s.assertStored(j, img)
		v := s.client.storageJob(j.ID)
		if v.metadataState() != "content_conflict" || v.Metadata.ConflictBooruMD5 == nil || *v.Metadata.ConflictBooruMD5 != rewrittenMD5 ||
			v.Metadata.Version != nil || v.storageState() != "stored" {
			t.Fatalf("owner view %s", v)
		}
		if m, _ := s.metaRowOf(j.ID); m.state != "content_conflict" || m.conflictMD5 != rewrittenMD5 {
			t.Fatalf("asset_metadata %+v", m)
		}
		if n := s.count(`SELECT count(*) FROM booru_post_metadata pm JOIN booru_posts p ON p.id = pm.booru_post_id
		  WHERE p.external_post_id = $1`, before.postID); n != 0 {
			t.Fatalf("%d metadata versions recorded for a conflicting post", n)
		}
		if ev := s.eventTypes(j.ID); countOf(ev, "metadata.content_conflict") != 1 {
			t.Fatalf("events %v", ev)
		}
		if !s.stagedPresent(j.ID) {
			t.Fatal("staged original released right after the conflict")
		}
		// Content replacement is deferred (docs/booru.md): only record what
		// a refresh does once the Booru reports the verified MD5 again.
		s.px.passAll()
		rj := s.waitRefreshed(s.client, j.ID, "meta-conflict-refresh")
		v = s.client.storageJob(j.ID)
		ver := 0
		if v.Metadata.Version != nil {
			ver = *v.Metadata.Version
		}
		t.Logf("refresh after the conflict ended: job %s state %s; revision metadata %s version %d",
			rj.ID, rj.State, v.metadataState(), ver)
		if after, _ := s.storageRowOf(j.ID); after.state != "stored" || after.postID != before.postID || after.booruMD5 != before.booruMD5 {
			t.Fatalf("storage after the conflict %+v", after)
		}
		s.assertStored(j, img)
		s.assertNoBooruWrites()
	})
}

// --- Booru authentication and TLS failures -----------------------------------

// Fault: an invalid Booru API key (ingestion, then metadata) and a Booru TLS
// endpoint whose certificate the roles do not trust.
// Invariant: the roles start (the Booru check is not required for
// readiness) but report it degraded with a clear code; nothing is stored or
// recorded on the strength of a failed request; the job fails safely
// (permanently for a rejected key; a TLS failure is never downgraded to
// plaintext); no API key appears in any log, job snapshot or event.
func TestAccStorageBooruAuthAndTLSFailure(t *testing.T) {
	goodKey, err := os.ReadFile(os.Getenv("BOOELUO_ACC_BOORU_API_KEY_FILE"))
	if err != nil {
		requireStorage(t)
		t.Fatal(err)
	}
	keyB := make([]byte, 22)
	_, _ = rand.Read(keyB)
	badKey := hex.EncodeToString(keyB)[:43]
	secrets := []string{strings.TrimSpace(string(goodKey)), badKey}

	t.Run("invalid-api-key", func(t *testing.T) {
		s := newStorageStack(t, storageOptions{metadata: true})
		badFile := filepath.Join(s.dir, "secrets", "booru-bad-key")
		must(t, os.WriteFile(badFile, []byte(badKey+"\n"), 0o600))
		bad := []string{"BOOELUO_BOORU_AUTH_API_KEY_FILE=" + badFile}
		s.extraEnv[ingestionRole] = bad
		s.extraEnv[metadataRole] = bad
		s.up()
		for _, r := range []string{ingestionRole, metadataRole} {
			// Ready (the Booru check is optional), with the Booru check
			// reported degraded in the role's log.
			waitFor(t, r+" ready with the booru check degraded (booru_unauthorized)", 20*time.Second, func() bool {
				code, _ := s.readyRaw(r)
				return code == 200 && s.logContains(r, `"check":"booru","required":false,"status":"degraded","code":"booru_unauthorized"`)
			})
			code, body := s.readyRaw(r)
			t.Logf("%s /health/ready = %d %s", r, code, strings.TrimSpace(body))
		}
		// Ingestion with the rejected key: permanent failure, nothing stored.
		img := uniquePNG(t, 21, 25)
		j := s.admin.waitTerminal(s.client.mustUploadV2("bad-key-ingest", img).ID, 2*time.Minute)
		st, att, code := j.step("ingestion")
		if j.State != "failed" || st != "failed" || att != 1 || code != "booru_unauthorized" || j.storageState() == "stored" {
			t.Fatalf("job %s: want failed at attempt 1 with booru_unauthorized and not stored", j)
		}
		if mst, _, _ := j.step("metadata"); mst == "succeeded" || mst == "running" {
			t.Fatalf("metadata step %s after a failed ingestion", mst)
		}
		if posts := s.postsFor(img); len(posts) != 0 {
			t.Fatalf("posts created with a rejected key: %+v", posts)
		}
		if !s.stagedPresent(j.ID) {
			t.Fatal("staged original removed after a failed ingestion")
		}
		t.Logf("ingestion with a rejected key: storage %q, step %s/%d %s", j.storageState(), st, att, code)

		// Metadata with the rejected key (ingestion back on the right key):
		// stored, then a permanent metadata failure; the storage is intact.
		s.kill(ingestionRole)
		s.extraEnv[ingestionRole] = nil
		s.startRole(ingestionRole)
		s.waitReady(ingestionRole)
		img2 := uniquePNG(t, 22, 25)
		j2 := s.admin.waitTerminal(s.client.mustUploadV2("bad-key-meta", img2).ID, 2*time.Minute)
		mst, matt, mcode := j2.step("metadata")
		if j2.State != "failed" || j2.storageState() != "stored" || mst != "failed" || matt != 1 || mcode != "metadata_booru_unauthorized" {
			t.Fatalf("job %s: want stored and metadata failed at attempt 1 with metadata_booru_unauthorized", j2)
		}
		before := s.assertStored(j2, img2)
		if m, _ := s.metaRowOf(j2.ID); m.state != "failed" || m.errorCode != "metadata_booru_unauthorized" {
			t.Fatalf("asset_metadata %+v", m)
		}
		// Recovery: the right key, then a refresh.
		s.kill(metadataRole)
		s.extraEnv[metadataRole] = nil
		s.startRole(metadataRole)
		s.waitReady(metadataRole)
		if rj := s.waitRefreshed(s.client, j2.ID, "bad-key-meta-refresh"); rj.State != "succeeded" {
			t.Fatalf("refresh %s", rj)
		}
		if v := s.client.storageJob(j2.ID); v.metadataState() != "available" {
			t.Fatalf("after refresh %s", v)
		}
		if after, _ := s.storageRowOf(j2.ID); !after.same(before) {
			t.Fatalf("storage row changed: %+v -> %+v", before, after)
		}
		s.assertNoSecrets(secrets, j.ID, j2.ID)
		s.assertNoBooruWrites()
	})

	t.Run("untrusted-tls", func(t *testing.T) {
		s := newStorageStack(t, storageOptions{metadata: true})
		dir := t.TempDir()
		serverCA := newTestCA(t, "acc-booru-server-ca")
		otherCA := newTestCA(t, "acc-untrusted-ca")
		otherCAFile := filepath.Join(dir, "other-ca.pem")
		must(t, os.WriteFile(otherCAFile, otherCA.pem, 0o600))
		front := newTLSFront(t, s.px, serverCA.issue(t, "127.0.0.1"))
		// Control: the TLS front works for a client that trusts its CA.
		probe := func(ca []byte) error {
			c, err := moebooru.New(config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: accBooruInst,
				Endpoint: front.endpoint(),
				Auth:     config.BooruAuthConfig{Username: os.Getenv("BOOELUO_ACC_BOORU_USER"), APIKey: config.NewSecret(secrets[0])},
				TLS:      config.BooruTLSConfig{CA: config.NewSecret(string(ca))},
				HTTP: config.BooruHTTPConfig{ConnectTimeout: 5 * time.Second, RequestTimeout: 10 * time.Second, UploadTimeout: time.Minute,
					MaxUploadBytes: 64 << 20, MaxOriginalBytes: 64 << 20, MaxResponseBytes: 4 << 20}})
			must(t, err)
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			return c.Probe(ctx)
		}
		if err := probe(serverCA.pem); err != nil {
			t.Fatalf("control probe with the server's CA: %v", err)
		}
		err := probe(otherCA.pem)
		if err == nil || !errors.Is(err, booru.ErrUnavailable) {
			t.Fatalf("probe with an untrusted CA = %v, want ErrUnavailable", err)
		}
		t.Logf("probe with an untrusted CA: %v", err)
		seenControl, _ := s.px.count(classLookup)

		env := []string{"BOOELUO_BOORU_ENDPOINT=" + front.endpoint(), "BOOELUO_BOORU_TLS_CA_FILE=" + otherCAFile}
		s.extraEnv[ingestionRole] = env
		s.extraEnv[metadataRole] = env
		s.up()
		for _, r := range []string{ingestionRole, metadataRole} {
			// Ready (the Booru check is optional), with the Booru check
			// reported degraded in the role's log.
			waitFor(t, r+" ready with the booru check degraded (booru_unavailable)", 20*time.Second, func() bool {
				code, _ := s.readyRaw(r)
				return code == 200 && s.logContains(r, `"check":"booru","required":false,"status":"degraded","code":"booru_unavailable"`)
			})
			code, body := s.readyRaw(r)
			t.Logf("%s /health/ready = %d %s", r, code, strings.TrimSpace(body))
		}
		img := uniquePNG(t, 23, 25)
		j := s.admin.waitTerminal(s.client.mustUploadV2("untrusted-tls", img).ID, 3*time.Minute)
		st, att, code := j.step("ingestion")
		if j.State != "failed" || j.storageState() == "stored" || st != "failed" {
			t.Fatalf("job %s: want failed and not stored", j)
		}
		t.Logf("ingestion against an untrusted certificate: storage %q, step %s/%d %s", j.storageState(), st, att, code)
		if posts := s.postsFor(img); len(posts) != 0 {
			t.Fatalf("posts created through an untrusted TLS endpoint: %+v", posts)
		}
		if !s.stagedPresent(j.ID) {
			t.Fatal("staged original removed")
		}
		// Nothing reached the proxy behind the TLS front after the control
		// (every handshake was refused by the roles), and no role fell back
		// to plaintext HTTP on the TLS port.
		for _, c := range []booruClass{classUpload, classLookup, classOriginal, classMetadata, classOther} {
			seen, _ := s.px.count(c)
			if c == classLookup {
				seen -= seenControl
			}
			if seen != 0 {
				t.Fatalf("%d %s requests passed the TLS front with an untrusted certificate", seen, c)
			}
		}
		hs, plain := front.errors()
		if hs == 0 || plain != 0 {
			t.Fatalf("TLS front: %d handshake errors, %d plaintext requests; want > 0 and 0", hs, plain)
		}
		t.Logf("TLS front: %d refused handshakes, no plaintext request", hs)
		for _, r := range []string{ingestionRole, metadataRole} {
			if !s.logContains(r, "x509: certificate signed by unknown authority") {
				t.Fatalf("%s log does not name the certificate verification failure", r)
			}
		}
		s.assertNoSecrets(secrets, j.ID)
	})
}

// --- disposable TLS material ---------------------------------------------------

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, cn string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	must(t, err)
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	return &testCA{cert: cert, key: key, pem: pemBlock("CERTIFICATE", der)}
}

// issue returns a server certificate for the IP host signed by the CA.
func (ca *testCA) issue(t *testing.T, host string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: host},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP(host)}}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, &key.PublicKey, ca.key)
	must(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func pemBlock(typ string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
}

// tlsFront serves the Booru fault proxy over TLS on a loopback port and
// counts refused handshakes and plaintext requests (server error log).
type tlsFront struct {
	ln  net.Listener
	srv *http.Server
	mu  sync.Mutex
	buf bytes.Buffer
}

func newTLSFront(t *testing.T, p *booruProxy, cert tls.Certificate) *tlsFront {
	t.Helper()
	f := &tlsFront{}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}})
	must(t, err)
	f.ln = ln
	f.srv = &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second, ErrorLog: log.New(f, "", 0)}
	go func() { _ = f.srv.Serve(ln) }()
	t.Cleanup(func() { _ = f.srv.Close() })
	return f
}

func (f *tlsFront) Write(b []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.buf.Write(b)
}

func (f *tlsFront) endpoint() string { return "https://" + f.ln.Addr().String() }

// errors returns the number of failed TLS handshakes and of plaintext HTTP
// requests sent to the TLS port.
func (f *tlsFront) errors() (handshake, plaintext int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, l := range strings.Split(f.buf.String(), "\n") {
		switch {
		case strings.Contains(l, "client sent an HTTP request to an HTTPS server") || strings.Contains(l, "first record does not look like a TLS handshake"):
			plaintext++
		case strings.Contains(l, "TLS handshake error"):
			handshake++
		}
	}
	return handshake, plaintext
}
