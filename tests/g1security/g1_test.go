// Package g1security is the combined G1 integration test of the S2
// security-image work (docs/06 group 1): staged upload -> security gate
// (real clamd, isolated decoder child) -> real Moebooru ingestion and
// stored readback -> objective attributes of the verified stored revision,
// against real PostgreSQL. Only synthetic images and the harmless EICAR
// test string are used.
//
// Environment (skipped unless all are set):
//
//	BOOELUO_TEST_POSTGRES_DSN          a database where schemas may be created/dropped
//	BOOELUO_TEST_MOEBOORU_URL/_USER/_API_KEY(_FILE)   disposable Moebooru
//	BOOELUO_TEST_CLAMAV_ADDR           clamd host:port
//	BOOELUO_TEST_MOEBOORU_FILE_PORT    optional: the port Moebooru's file URLs name
//	                                   (url_base); a loopback forwarder to the
//	                                   Moebooru endpoint is opened on it.
package g1security_test

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"image"
	"image/color"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/clamav"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/modules/ingestion"
	"github.com/sukanemoero/booeluo-backend/internal/modules/pipeline"
	"github.com/sukanemoero/booeluo-backend/internal/modules/security"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type env struct {
	t        *testing.T
	pool     *pgxpool.Pool
	jobs     *postgres.JobStore
	steps    *postgres.StepStore
	sec      *postgres.SecurityStore
	attrs    *postgres.AttributesStore
	client   *moebooru.Client
	staging  string
	inputs   *fixturefs.Inputs
	box      *imagebox.Runner
	scanner  *clamav.Client
	artRoot  string
	arts     *artifactfs.Store
	ingestor func(gate ingestion.Gate) *ingestion.Handler
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	return c
}

func newEnv(t *testing.T) *env {
	t.Helper()
	dsn, clam := os.Getenv("BOOELUO_TEST_POSTGRES_DSN"), os.Getenv("BOOELUO_TEST_CLAMAV_ADDR")
	endpoint, user := os.Getenv("BOOELUO_TEST_MOEBOORU_URL"), os.Getenv("BOOELUO_TEST_MOEBOORU_USER")
	key := os.Getenv("BOOELUO_TEST_MOEBOORU_API_KEY")
	if f := os.Getenv("BOOELUO_TEST_MOEBOORU_API_KEY_FILE"); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read api key file: %v", err)
		}
		key = strings.TrimSpace(string(b))
	}
	if dsn == "" || clam == "" || endpoint == "" || user == "" || key == "" {
		t.Skip("set BOOELUO_TEST_POSTGRES_DSN, BOOELUO_TEST_CLAMAV_ADDR and BOOELUO_TEST_MOEBOORU_*")
	}
	c := ctx(t)
	e := &env{t: t}

	// Fresh schema, migrated.
	var rb [6]byte
	_, _ = rand.Read(rb[:])
	schema := "g1_" + hex.EncodeToString(rb[:])
	admin, err := pgx.Connect(c, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(c, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if os.Getenv("G1_KEEP_SCHEMA") == "" {
			_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		} else {
			t.Logf("kept schema %s", schema)
		}
		_ = admin.Close(context.Background())
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 6
	e.pool, err = postgres.Connect(c, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.pool.Close)
	m, err := postgres.NewMigrator(e.pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(c); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	e.jobs, e.steps, e.sec, e.attrs = postgres.NewJobStore(e.pool), postgres.NewStepStore(e.pool), postgres.NewSecurityStore(e.pool), postgres.NewAttributesStore(e.pool)

	// Moebooru: file URLs name url_base's port; forward it to the endpoint.
	if fp := os.Getenv("BOOELUO_TEST_MOEBOORU_FILE_PORT"); fp != "" {
		u, err := url.Parse(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:"+fp)
		if err != nil {
			t.Skipf("file port %s is busy (a storage scenario may be running): %v", fp, err)
		}
		t.Cleanup(func() { ln.Close() })
		go forward(ln, u.Host)
		endpoint = "http://127.0.0.1:" + fp
	}
	e.client, err = moebooru.New(config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "g1-moebooru",
		Endpoint: endpoint, Auth: config.BooruAuthConfig{Username: user, APIKey: config.NewSecret(key)},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: 5 * time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: 2 * time.Minute,
			MaxUploadBytes: 64 << 20, MaxOriginalBytes: 64 << 20, MaxResponseBytes: 4 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.client.Close)

	e.staging = t.TempDir()
	e.inputs, err = fixturefs.OpenInputs(e.staging, e.staging, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.inputs.Close() })
	e.box, err = imagebox.NewRunner(imagebox.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	e.scanner, err = clamav.New(clamav.Options{Network: "tcp", Address: clam, ConnectTimeout: 3 * time.Second,
		ScanTimeout: time.Minute, MaxBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	e.artRoot = t.TempDir()
	e.arts, err = artifactfs.Open(e.artRoot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.arts.Close() })
	e.ingestor = func(gate ingestion.Gate) *ingestion.Handler {
		h, err := ingestion.New(postgres.NewAssetStore(e.pool), e.inputs, postgres.NewStorageStore(e.pool), e.client,
			ingestion.Options{VisibilityWindow: time.Second, MaxSends: 3, UploadTimeout: 2 * time.Minute, Gate: gate, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	return e
}

func forward(ln net.Listener, target string) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			u, err := net.Dial("tcp", target)
			if err != nil {
				return
			}
			defer u.Close()
			go func() { _, _ = io.Copy(u, c) }()
			_, _ = io.Copy(c, u)
		}()
	}
}

func (e *env) gate(sc malware.Scanner, mod func(*security.Policy), now func() time.Time) *security.Gate {
	e.t.Helper()
	p := security.DefaultPolicy()
	if mod != nil {
		mod(&p)
	}
	g, err := security.New(sc, e.box, e.sec, security.Options{Policy: p, Now: now, Logger: quiet})
	if err != nil {
		e.t.Fatal(err)
	}
	return g
}

// stage writes data as a staged upload and accepts a
// p2-semantic-v1 job for it.
func (e *env) stage(key string, data []byte, ext string) jobs.Job {
	e.t.Helper()
	sum := sha256.Sum256(data)
	h := hex.EncodeToString(sum[:])
	ref := h[:2] + "/" + h + "." + ext
	if err := os.MkdirAll(filepath.Join(e.staging, h[:2]), 0o750); err != nil {
		e.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(e.staging, ref), data, 0o640); err != nil {
		e.t.Fatal(err)
	}
	plan := jobs.P2SemanticPlan()
	uh, err := plan.UploadHash(sum, int64(len(data)), ext)
	if err != nil {
		e.t.Fatal(err)
	}
	j, created, err := e.jobs.CreateStaged(ctx(e.t), jobs.AssetContent{SourceType: jobs.SourceStagedUpload, StorageRef: ref,
		Size: int64(len(data)), SHA256: sum}, func(assetID string, rev int) (jobs.NewJob, error) {
		return plan.NewStagedJob(jobs.Submission{Principal: "g1", Scope: "POST/v1/uploads", IdempotencyKey: key,
			AssetID: assetID, AssetRevision: rev}, uh)
	})
	if err != nil || !created {
		e.t.Fatalf("stage %s: %v %v", key, created, err)
	}
	return j
}

func (e *env) step(j jobs.Job, name string) jobs.Step {
	e.t.Helper()
	sts, err := e.jobs.Steps(ctx(e.t), j.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, s := range sts {
		if s.Name == name {
			return s
		}
	}
	e.t.Fatalf("no step %s", name)
	return jobs.Step{}
}

// run queues, claims and runs one attempt of step name with h, committing
// a returned Commit. It returns the handler error.
func (e *env) run(j jobs.Job, name string, h worker.Handler) error {
	e.t.Helper()
	c := ctx(e.t)
	// The p2 plans put verify_stored between ingestion and attributes:
	// run it first (as worker-ingestion does) when it has not succeeded.
	if name == jobs.P2AttributesStep && e.step(j, jobs.P2VerifyStoredStep).State != jobs.StateSucceeded {
		vh, err := pipeline.NewVerifyStored(e.steps)
		if err != nil {
			e.t.Fatal(err)
		}
		if err := e.run(j, jobs.P2VerifyStoredStep, vh); err != nil {
			e.t.Fatalf("verify_stored: %v", err)
		}
	}
	st := e.step(j, name)
	d, err := e.steps.Queue(c, st.ID, postgres.DispatchMessage(""))
	if err != nil {
		e.t.Fatalf("queue %s: %v", name, err)
	}
	l, err := e.steps.Claim(c, postgres.ClaimRequest{StepID: st.ID, DispatchGeneration: d.DispatchGeneration,
		Owner: heartbeat.LeaseOwner("worker-g1", "00000000-0000-4000-8000-000000000001"), Lease: 5 * time.Minute})
	if err != nil {
		e.t.Fatalf("claim %s: %v", name, err)
	}
	job, err := e.jobs.Get(c, j.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	st = e.step(j, name)
	commit, herr := h.Handle(c, worker.Task{Job: job, Step: st, Lease: l, Logger: quiet})
	if herr != nil {
		return herr
	}
	return commit(c, l)
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(ctx(e.t), sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

// noisy returns a unique synthetic image (random noise band) so every run
// creates new posts.
func noisy(w, h int, base color.NRGBA) *image.NRGBA {
	m := it.Solid(w, h, base)
	var b [64]byte
	_, _ = rand.Read(b[:])
	for i := 0; i < len(b) && i < w; i++ {
		m.SetNRGBA(i, 0, color.NRGBA{R: b[i], G: b[(i+1)%64], B: b[(i+2)%64], A: 255})
	}
	return m
}

func failureOf(t *testing.T, err error) *worker.Failure {
	t.Helper()
	var f *worker.Failure
	if !errors.As(err, &f) {
		t.Fatalf("error %v is not a worker.Failure", err)
	}
	return f
}

func TestG1SecurityIngestionAttributes(t *testing.T) {
	e := newEnv(t)
	c := ctx(t)
	eng, err := e.scanner.Engine(c)
	if err != nil {
		t.Fatalf("clamd: %v", err)
	}
	t.Logf("scanner %s signatures %d built %s", eng.Name, eng.SignatureVersion, eng.SignatureTime.Format(time.RFC3339))
	real := e.gate(e.scanner, func(p *security.Policy) { p.MaxSignatureAge = 30 * 24 * time.Hour }, nil)
	ing := e.ingestor(real)
	ah, err := attributes.New(e.attrs, e.client, e.box, attributes.Options{Policy: attributes.DefaultPolicy(), MaxInputBytes: 32 << 20,
		Artifacts: e.arts, Profiles: []content.PreprocessProfile{imaging.BuiltinProfiles()[imaging.ProfileWholeJPEG1536]}, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("png passes, stores, measures", func(t *testing.T) {
		data := it.PNG(noisy(900, 600, color.NRGBA{R: 240, G: 240, B: 235, A: 255}))
		j := e.stage("g1-png", data, "png")
		if err := e.run(j, jobs.P1IngestionStep, ing); err != nil {
			t.Fatalf("ingestion: %v", err)
		}
		v, err := e.sec.Latest(c, j.AssetID, 1)
		if err != nil || v.State != uploadsec.StatePassed || v.Engine.SignatureVersion != eng.SignatureVersion || v.Isolation == "" {
			t.Fatalf("verdict %+v %v", v, err)
		}
		if p, err := e.sec.Preview(c, v.ID); err != nil || p.Width != 512 || p.MediaType != "image/jpeg" {
			t.Fatalf("preview %v %+v", err, p)
		}
		if n := e.count(`SELECT count(*) FROM asset_storage WHERE asset_id = $1 AND state = 'stored'`, j.AssetID); n != 1 {
			t.Fatalf("not stored (%d)", n)
		}
		if err := e.run(j, jobs.P2AttributesStep, ah); err != nil {
			t.Fatalf("attributes: %v", err)
		}
		m, err := e.attrs.Measurement(c, j.AssetID, 1, imaging.MeasureAlgorithmVersion)
		if err != nil || m.OrientedWidth != 900 || m.AspectNum != 3 || m.AspectDen != 2 || m.Brightness == nil || m.Brightness.Mean < 0.8 {
			t.Fatalf("measurement %+v %v", m, err)
		}
		rows, err := e.attrs.FindAttributes(c, postgres.AttributeFilter{PolicyVersion: attributes.PolicyVersion, Tag: "tech_aspect_3_2", Limit: 10})
		if err != nil || len(rows) != 1 || rows[0].Classification.Brightness != "bright" {
			t.Fatalf("find %+v %v", rows, err)
		}
		arts, err := e.attrs.Artifacts(c, j.AssetID, 1)
		if err != nil || len(arts) != 1 || arts[0].Transform.OutputWidth != 900 {
			t.Fatalf("artifacts %+v %v", arts, err)
		}
		if _, err := e.arts.Read(arts[0].StorageRef, 8<<20); err != nil {
			t.Fatalf("artifact bytes: %v", err)
		}
		if n := e.count(`SELECT count(*) FROM job_events WHERE job_id = $1 AND type IN ('security.passed', 'attributes.measured')`, j.ID); n != 2 {
			t.Fatalf("events %d", n)
		}
	})

	t.Run("jpeg with exif orientation: stored revision measured oriented", func(t *testing.T) {
		data := it.WithExifOrientation(it.JPEG(noisy(800, 400, color.NRGBA{R: 12, G: 10, B: 14, A: 255})), 6)
		j := e.stage("g1-jpeg", data, "jpg")
		if err := e.run(j, jobs.P1IngestionStep, ing); err != nil {
			t.Fatalf("ingestion: %v", err)
		}
		var transformed *bool
		_ = e.pool.QueryRow(c, `SELECT transformed FROM asset_storage WHERE asset_id = $1`, j.AssetID).Scan(&transformed)
		t.Logf("moebooru stored the JPEG transformed=%v", transformed != nil && *transformed)
		if err := e.run(j, jobs.P2AttributesStep, ah); err != nil {
			t.Fatalf("attributes: %v", err)
		}
		m, err := e.attrs.Measurement(c, j.AssetID, 1, imaging.MeasureAlgorithmVersion)
		if err != nil {
			t.Fatal(err)
		}
		// Oriented geometry follows the stored bytes' EXIF orientation.
		t.Logf("stored measurement: %dx%d orientation %d %s brightness mean %.4f", m.OrientedWidth, m.OrientedHeight,
			m.ExifOrientation, m.Orientation, m.Brightness.Mean)
		if m.Brightness.Mean > 0.06 {
			t.Fatalf("dark image measured %.3f", m.Brightness.Mean)
		}
		if m.ExifOrientation == 6 && (m.OrientedWidth != 400 || m.OrientedHeight != 800) {
			t.Fatalf("orientation not applied: %+v", m)
		}
	})

	noBooruPost := func(t *testing.T, data []byte) {
		t.Helper()
		sum := md5hex(data)
		posts, err := e.client.FindByMD5(c, sum)
		if err != nil || len(posts) != 0 {
			t.Fatalf("Booru has the rejected content: %v %v", posts, err)
		}
	}

	t.Run("eicar test file reaching the gate is rejected as malware by clamd, never sent", func(t *testing.T) {
		// The API refuses non-images at intake (415); the gate still scans
		// structurally rejected bytes so other entry paths record malware.
		data := it.EICAR()
		j := e.stage("g1-eicar", data, "png")
		f := failureOf(t, e.run(j, jobs.P1IngestionStep, ing))
		v, _ := e.sec.Latest(c, j.AssetID, 1)
		if f.Category != jobs.CategoryPermanent || f.Class != jobs.ClassSecurityRejected || v.State != uploadsec.StateRejectedMalware ||
			!strings.Contains(strings.ToLower(v.Signature), "eicar") {
			t.Fatalf("eicar: %+v %+v", f, v)
		}
		if n := e.count(`SELECT coalesce(sum(send_count), 0) FROM booru_upload_operations WHERE asset_id = $1`, j.AssetID); n != 0 {
			t.Fatalf("sent %d times", n)
		}
		noBooruPost(t, data)
	})

	t.Run("eicar text inside a jpeg comment: clamd reports clean (EICAR matches at offset 0 only)", func(t *testing.T) {
		data := it.WithJPEGSegment(it.JPEG(noisy(64, 64, color.NRGBA{R: 90, G: 90, B: 90, A: 255})), 0xfe, it.EICAR())
		res, err := e.scanner.Scan(c, data)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("clamd on EICAR-in-COM JPEG: %s (documented scanner behavior; not sent to the Booru by this test)", res.Outcome)
	})

	t.Run("polyglot accepted by the API header check is rejected by the gate", func(t *testing.T) {
		data := it.Cat(it.PNG(noisy(64, 64, color.NRGBA{R: 1, G: 2, B: 3, A: 255})), it.ZipTail)
		j := e.stage("g1-poly", data, "png")
		f := failureOf(t, e.run(j, jobs.P1IngestionStep, ing))
		if f.Code != string(uploadsec.StateRejectedInvalidImage) || f.Class != jobs.ClassInvalidInput {
			t.Fatalf("polyglot: %+v", f)
		}
		noBooruPost(t, data)
	})

	t.Run("scanner unavailable blocks without sending", func(t *testing.T) {
		down, err := clamav.New(clamav.Options{Network: "tcp", Address: "127.0.0.1:1", ConnectTimeout: time.Second,
			ScanTimeout: 5 * time.Second, MaxBytes: 32 << 20})
		if err != nil {
			t.Fatal(err)
		}
		data := it.PNG(noisy(120, 80, color.NRGBA{R: 50, G: 60, B: 70, A: 255}))
		j := e.stage("g1-down", data, "png")
		f := failureOf(t, e.run(j, jobs.P1IngestionStep, e.ingestor(e.gate(down, nil, nil))))
		if f.Category != jobs.CategoryTransient || f.Code != string(uploadsec.StateBlockedScanUnavailable) {
			t.Fatalf("down: %+v", f)
		}
		noBooruPost(t, data)
		v, err := e.sec.Latest(c, j.AssetID, 1)
		if err != nil || v.State != uploadsec.StateBlockedScanUnavailable {
			t.Fatalf("blocked verdict: %+v %v", v, err)
		}
	})

	t.Run("stale signatures block", func(t *testing.T) {
		data := it.PNG(noisy(100, 100, color.NRGBA{R: 200, G: 10, B: 10, A: 255}))
		j := e.stage("g1-stale", data, "png")
		future := func() time.Time { return eng.SignatureTime.Add(100 * 24 * time.Hour) }
		f := failureOf(t, e.run(j, jobs.P1IngestionStep, e.ingestor(e.gate(e.scanner, nil, future))))
		if f.Code != string(uploadsec.StateBlockedSignaturesStale) {
			t.Fatalf("stale: %+v", f)
		}
		noBooruPost(t, data)
	})

	t.Run("staged bytes replaced after acceptance are refused", func(t *testing.T) {
		data := it.PNG(noisy(100, 60, color.NRGBA{R: 10, G: 200, B: 10, A: 255}))
		j := e.stage("g1-swap", data, "png")
		a, err := postgres.NewAssetStore(e.pool).GetRevision(c, j.AssetID, 1)
		if err != nil {
			t.Fatal(err)
		}
		other := it.PNG(noisy(100, 60, color.NRGBA{R: 10, G: 10, B: 200, A: 255}))
		if err := os.WriteFile(filepath.Join(e.staging, a.Content.StorageRef), other, 0o640); err != nil {
			t.Fatal(err)
		}
		f := failureOf(t, e.run(j, jobs.P1IngestionStep, ing))
		if f.Category != jobs.CategoryPermanent || f.Code != ingestion.CodeInputMismatch {
			t.Fatalf("swap: %+v", f)
		}
		noBooruPost(t, other)
		if n := e.count(`SELECT count(*) FROM upload_security_verdicts WHERE asset_id = $1`, j.AssetID); n != 0 {
			t.Fatalf("a verdict was recorded for substituted bytes (%d)", n)
		}
	})

	t.Run("transparent png: no brightness, never dark", func(t *testing.T) {
		m := noisy(300, 300, color.NRGBA{})
		for i := 0; i < 64; i++ {
			m.SetNRGBA(i, 0, color.NRGBA{})
		}
		// Keep one visible noise pixel row partially so the post is unique
		// but almost everything is transparent.
		var b [8]byte
		_, _ = rand.Read(b[:])
		m.SetNRGBA(299, 299, color.NRGBA{R: b[0], G: b[1], B: b[2], A: 1})
		data := it.PNG(m)
		j := e.stage("g1-alpha", data, "png")
		if err := e.run(j, jobs.P1IngestionStep, ing); err != nil {
			t.Fatalf("ingestion: %v", err)
		}
		if err := e.run(j, jobs.P2AttributesStep, ah); err != nil {
			t.Fatalf("attributes: %v", err)
		}
		mm, err := e.attrs.Measurement(c, j.AssetID, 1, imaging.MeasureAlgorithmVersion)
		if err != nil || mm.OpaqueFraction > 0.001 {
			t.Fatalf("measurement %+v %v", mm, err)
		}
		var bc string
		_ = e.pool.QueryRow(c, `SELECT brightness_class FROM image_classifications WHERE measurement_id = $1`, mm.ID).Scan(&bc)
		if bc != "undetermined" {
			t.Fatalf("brightness class %s", bc)
		}
	})
}

func md5hex(b []byte) string {
	s := md5.Sum(b)
	return hex.EncodeToString(s[:])
}
