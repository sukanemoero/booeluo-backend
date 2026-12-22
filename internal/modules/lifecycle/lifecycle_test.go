package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle/pgstore"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/wbtest"
)

// ---- pure decisions ---------------------------------------------------------

func TestDecideNeedsConsecutiveConclusiveObservations(t *testing.T) {
	th := lifecycle.DefaultThresholds()
	tg := lifecycle.Target{Status: lifecycle.StatusActive}
	step := func(k lifecycle.Kind) lifecycle.Decision {
		d := lifecycle.Decide(tg, k, th)
		tg.Status, tg.CandidateStatus, tg.CandidateCount = d.Status, d.CandidateStatus, d.CandidateCount
		return d
	}
	if d := step(lifecycle.KindPostAbsent); d.Transition || d.CandidateCount != 1 {
		t.Fatalf("one 404 moved status: %+v", d)
	}
	// Inconclusive observations neither move nor reset.
	for _, k := range []lifecycle.Kind{lifecycle.KindUnavailable, lifecycle.KindUnauthorized, lifecycle.KindThrottled, lifecycle.KindError} {
		if d := step(k); d.Transition || d.CandidateCount != 1 {
			t.Fatalf("%s changed the decision: %+v", k, d)
		}
	}
	// A different conclusive observation restarts the count.
	step(lifecycle.KindOK)
	if tg.CandidateCount != 0 {
		t.Fatalf("ok while active must clear candidate: %+v", tg)
	}
	step(lifecycle.KindPostAbsent)
	step(lifecycle.KindPostAbsent)
	if d := step(lifecycle.KindPostAbsent); !d.Transition || d.Status != lifecycle.StatusUnknown {
		t.Fatalf("third absence: %+v", d)
	}
	// Recovery needs Recover observations.
	step(lifecycle.KindOK)
	if d := step(lifecycle.KindOK); !d.Transition || d.Status != lifecycle.StatusActive {
		t.Fatalf("recovery: %+v", d)
	}
	// Deleted never changes automatically.
	del := lifecycle.Target{Status: lifecycle.StatusDeleted}
	if d := lifecycle.Decide(del, lifecycle.KindOK, th); d.Status != lifecycle.StatusDeleted || d.Transition {
		t.Fatalf("deleted moved: %+v", d)
	}
	// Booru-confirmed deletion with an intent confirms.
	pend := lifecycle.Target{Status: lifecycle.StatusActive, HasIntent: true, CandidateStatus: lifecycle.StatusDeletionPending, CandidateCount: 1}
	if d := lifecycle.Decide(pend, lifecycle.KindPostDeleted, th); !d.Transition || !d.ConfirmDeletion {
		t.Fatalf("intent deletion: %+v", d)
	}
	pend.HasIntent = false
	if d := lifecycle.Decide(pend, lifecycle.KindPostDeleted, th); !d.Transition || d.ConfirmDeletion {
		t.Fatalf("deletion without intent must stay pending: %+v", d)
	}
}

// ---- integration ---------------------------------------------------------------

func pngBytes(t *testing.T, seed uint8) []byte {
	img := image.NewRGBA(image.Rect(0, 0, 8, 8))
	for i := 0; i < 64; i++ {
		img.Set(i%8, i/8, color.RGBA{seed, uint8(i), 255 - seed, 255})
	}
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// missingBooru wraps the mock: originals of listed posts are gone.
type missingBooru struct {
	*mock.Mock
	mu      sync.Mutex
	missing map[string]bool // by md5
}

func (m *missingBooru) OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error) {
	m.mu.Lock()
	gone := m.missing[p.MD5]
	m.mu.Unlock()
	if gone {
		return nil, booru.ErrNotFound
	}
	return m.Mock.OpenOriginal(ctx, p)
}

type lcEnv struct {
	t     *testing.T
	ctx   context.Context
	pool  *pgxpool.Pool
	store *pgstore.Store
	mock  *mock.Mock
	booru *missingBooru
	ids   []int64
	ass   []wbtest.Asset
}

func newLC(t *testing.T, n int) *lcEnv {
	t.Parallel()
	pool := wbtest.Pool(t)
	m := mock.New(mock.Options{Instance: "lc"})
	e := &lcEnv{t: t, ctx: wbtest.Ctx(t), pool: pool, store: pgstore.New(pool), mock: m,
		booru: &missingBooru{Mock: m, missing: map[string]bool{}}}
	for i := 0; i < n; i++ {
		data := pngBytes(t, uint8(10*i+1))
		res, err := m.Upload(e.ctx, booru.UploadRequest{Body: bytes.NewReader(data), Size: int64(len(data)), Filename: "x.png", Rating: booru.RatingSafe})
		if err != nil {
			t.Fatal(err)
		}
		stored, _ := m.Stored(res.PostID)
		e.ids = append(e.ids, res.PostID)
		e.ass = append(e.ass, wbtest.SeedAsset(t, e.ctx, pool, "lc", res.PostID, stored))
	}
	return e
}

func (e *lcEnv) svc(o lifecycle.Options) *lifecycle.Service {
	s, err := lifecycle.New(e.store, e.booru, o)
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *lcEnv) scan(s *lifecycle.Service, want string) lifecycle.ScanReport {
	e.t.Helper()
	rep, err := s.Scan(e.ctx)
	if err != nil || rep.State != want {
		e.t.Fatalf("scan: %v %+v (want %s)", err, rep, want)
	}
	return rep
}

func (e *lcEnv) status(i int) lifecycle.AssetView {
	e.t.Helper()
	v, err := e.store.Asset(e.ctx, e.ass[i].ID, 50)
	if err != nil {
		e.t.Fatal(err)
	}
	return v
}

func TestWatchdogDistinguishesOutcomes(t *testing.T) {
	e := newLC(t, 6)
	s := e.svc(lifecycle.Options{VerifyContent: true, MaxChangeFraction: 0.9})
	rep := e.scan(s, lifecycle.ScanCompleted)
	if rep.Checked != 6 || !rep.Wrapped {
		t.Fatalf("first scan %+v", rep)
	}
	if v := e.status(0); v.Status != lifecycle.StatusActive || v.LastVerifiedAt == nil {
		t.Fatalf("active %+v", v)
	}
	// 1: deleted in the Booru (no intent), 2: hard-removed (absent),
	// 3: original missing, 4: content replaced (MD5 differs).
	e.mock.Delete(e.ids[1])
	e.mock.Remove(e.ids[2])
	e.booru.mu.Lock()
	e.booru.missing[e.ass[3].MD5] = true
	e.booru.mu.Unlock()
	e.mock.ReplaceContent(e.ids[4], pngBytes(t, 200))

	e.scan(s, lifecycle.ScanCompleted)
	for i := 1; i <= 4; i++ {
		if v := e.status(i); v.Status != lifecycle.StatusActive || v.CandidateCount != 1 {
			t.Fatalf("asset %d moved after a single observation: %+v", i, v)
		}
	}
	e.scan(s, lifecycle.ScanCompleted)
	if v := e.status(1); v.Status != lifecycle.StatusDeletionPending {
		t.Fatalf("deleted post: %+v", v)
	}
	if v := e.status(4); v.Status != lifecycle.StatusChanged || !v.Quarantined {
		t.Fatalf("changed: %+v", v)
	}
	e.scan(s, lifecycle.ScanCompleted)
	if v := e.status(2); v.Status != lifecycle.StatusUnknown {
		t.Fatalf("absent post must be unknown, never deleted: %+v", v)
	}
	if v := e.status(3); v.Status != lifecycle.StatusMissing {
		t.Fatalf("missing original: %+v", v)
	}
	if v := e.status(1); v.Lifecycle != "active" {
		t.Fatalf("deletion without intent was applied: %+v", v)
	}
	// The original reappears (restored from backup): recovery after two
	// ok observations, with the same analysis.
	e.booru.mu.Lock()
	delete(e.booru.missing, e.ass[3].MD5)
	e.booru.mu.Unlock()
	e.scan(s, lifecycle.ScanCompleted)
	e.scan(s, lifecycle.ScanCompleted)
	if v := e.status(3); v.Status != lifecycle.StatusActive || len(v.Events) != 2 {
		t.Fatalf("recovered: %+v", v)
	}
	ov, err := s.Overview(e.ctx)
	if err != nil || ov.ByStatus[lifecycle.StatusUnknown] != 1 || ov.Quarantined != 1 || len(ov.RecentScans) != 5 {
		t.Fatalf("overview %v %+v", err, ov)
	}
}

func TestHealthGatesFreezeTransitions(t *testing.T) {
	e := newLC(t, 4)
	s := e.svc(lifecycle.Options{})
	e.mock.FailNext(mock.OpProbe, mock.FaultUnavailable)
	e.scan(s, lifecycle.ScanAbortedHealthGate)
	// GetPosts outage: observations recorded, no transitions, no cursor move.
	for _, id := range e.ids {
		e.mock.Remove(id)
	}
	e.mock.FailNext(mock.OpGetPosts, mock.FaultUnavailable)
	e.scan(s, lifecycle.ScanAbortedHealthGate)
	if v := e.status(0); v.Status != lifecycle.StatusActive || v.CandidateCount != 0 || len(v.Observations) != 1 ||
		v.Observations[0].Kind != lifecycle.KindUnavailable {
		t.Fatalf("outage changed state: %+v", v)
	}
	// Everything vanishing at once is a mass change: evidence only.
	for i := 0; i < 4; i++ {
		e.scan(s, lifecycle.ScanAbortedMassChange)
	}
	if v := e.status(0); v.Status != lifecycle.StatusActive || v.CandidateCount != 0 {
		t.Fatalf("mass change moved state: %+v", v)
	}
	hc := lifecycle.Options{HealthChecks: []func(context.Context) error{func(context.Context) error { return booru.ErrUnavailable }}}
	e.scan(e.svc(hc), lifecycle.ScanAbortedHealthGate)
}

func TestConfirmedDeletionInvalidatesDerivedData(t *testing.T) {
	e := newLC(t, 2)
	s := e.svc(lifecycle.Options{})
	a := e.ass[0]
	obs := wbtest.SeedObservation(t, e.ctx, e.pool, a)
	// Operator confirmation is refused while the watchdog sees the asset
	// as active (a missing file is not a deletion).
	if _, err := s.ConfirmDeletion(e.ctx, a.ID, "admin"); !errors.Is(err, lifecycle.ErrConflict) {
		t.Fatalf("confirm on active: %v", err)
	}
	// Intent first, then the owner deletes in the Booru: the watchdog
	// confirms after two observations.
	in, res, err := s.RecordIntent(e.ctx, a.ID, "owner", "duplicate")
	if err != nil || res != nil || in.State != "requested" {
		t.Fatalf("intent %v %+v %+v", err, in, res)
	}
	if _, _, err := s.RecordIntent(e.ctx, a.ID, "owner", ""); !errors.Is(err, lifecycle.ErrConflict) {
		t.Fatalf("second intent: %v", err)
	}
	e.mock.Delete(e.ids[0])
	e.scan(s, lifecycle.ScanCompleted)
	rep := e.scan(s, lifecycle.ScanCompleted)
	if rep.Deletions != 1 {
		t.Fatalf("scan %+v", rep)
	}
	v := e.status(0)
	if v.Lifecycle != "deleted" || v.Status != lifecycle.StatusDeleted || v.Generation != a.Generation+1 {
		t.Fatalf("deleted view %+v", v)
	}
	var lc, revLC string
	if err := e.pool.QueryRow(e.ctx, `SELECT o.lifecycle, r.lifecycle FROM observations o JOIN asset_revisions r
		ON r.asset_id = o.asset_id AND r.revision = o.asset_revision WHERE o.id = $1::uuid`, obs).Scan(&lc, &revLC); err != nil {
		t.Fatal(err)
	}
	if lc != "deleted" || revLC != "invalidated" {
		t.Fatalf("observation %s revision %s", lc, revLC)
	}
	// The other asset is untouched; deleted assets are no longer scanned.
	if v := e.status(1); v.Lifecycle != "active" || v.Status != lifecycle.StatusActive {
		t.Fatalf("other asset %+v", v)
	}
	rep = e.scan(s, lifecycle.ScanCompleted)
	if rep.Checked != 1 {
		t.Fatalf("deleted asset still scanned: %+v", rep)
	}
	// The original was never deleted by booeluo.
	if _, ok := e.mock.Stored(e.ids[0]); !ok {
		t.Fatal("original removed")
	}
	// Operator path from unknown (absent post) after review.
	e.mock.Remove(e.ids[1])
	for i := 0; i < 3; i++ {
		e.scan(s, lifecycle.ScanCompleted)
	}
	if _, err := s.ConfirmDeletion(e.ctx, e.ass[1].ID, "admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConfirmDeletion(e.ctx, e.ass[1].ID, "admin"); !errors.Is(err, lifecycle.ErrConflict) {
		t.Fatalf("double confirm: %v", err)
	}
}

func TestLateObservationIsFencedByGeneration(t *testing.T) {
	e := newLC(t, 1)
	tg, err := e.store.Targets(e.ctx, lifecycle.Cursor{}, 10)
	if err != nil || len(tg) != 1 {
		t.Fatalf("targets %v %d", err, len(tg))
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET generation = generation + 1 WHERE id = $1::uuid`, e.ass[0].ID); err != nil {
		t.Fatal(err)
	}
	scan, _ := e.store.StartScan(e.ctx)
	it := lifecycle.Item{Target: tg[0], Kind: lifecycle.KindPostAbsent,
		Decision: lifecycle.Decision{Status: lifecycle.StatusUnknown, Transition: true}}
	n, err := e.store.ApplyBatch(e.ctx, scan, []lifecycle.Item{it}, true, "t", nil)
	if err != nil || n != 0 {
		t.Fatalf("late decision applied: %v %d", err, n)
	}
	if v := e.status(0); v.Status != lifecycle.StatusActive || len(v.Observations) != 1 {
		t.Fatalf("view %+v", v)
	}
}
