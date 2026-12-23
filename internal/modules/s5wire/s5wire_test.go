package s5wire

import (
	"bytes"
	"errors"
	"image"
	"image/color"
	"image/png"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle"
	lcpg "github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle/pgstore"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/wbtest"
)

// Defaults as config.Load produces them (config_s5.go).
var (
	defaultWB = config.WritebackConfig{Mode: "off", MaxAttempts: 3, MaxTagsPerSend: 16, CapabilityTTL: 10 * time.Minute,
		SendingTimeout: 5 * time.Minute, Interval: time.Minute, Batch: 16}
	defaultLC = config.LifecycleConfig{Interval: 10 * time.Minute, BatchSize: 50, MaxBatches: 1, MaxChangeFraction: 0.5, MinMassSample: 4,
		Thresholds: config.LifecycleThresholds{Missing: 3, Changed: 2, DeletionPending: 2, Unknown: 3, Recover: 2}}
)

func TestOptionsMapping(t *testing.T) {
	o := WritebackOptions(defaultWB)
	if o.Mode != writeback.ModeGuardedAuto || !o.Automatic || !o.Production || o.AllowUnguardedReviewedSend {
		t.Fatalf("automatic policy must require guarded adds in production: %+v", o)
	}
	l := LifecycleOptions(defaultLC, nil)
	if l.Thresholds != lifecycle.DefaultThresholds() || l.BatchSize != 50 || l.VerifyContent {
		t.Fatalf("lifecycle %+v", l)
	}
}

func pngBytes(t *testing.T) []byte {
	img := image.NewNRGBA(image.Rect(0, 0, 4, 4))
	img.Set(1, 1, color.NRGBA{R: 200, A: 255})
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// TestWiredWatchdogSingle404AndAbsentPost: with the wired default
// configuration a post that disappears once changes nothing, and a post
// that stays absent becomes unknown, never deleted. Writeback stays off.
func TestWiredWatchdogSingle404AndAbsentPost(t *testing.T) {
	pool := wbtest.Pool(t)
	ctx := wbtest.Ctx(t)
	m := mock.New(mock.Options{Instance: "s5w"})
	data := pngBytes(t)
	res, err := m.Upload(ctx, booru.UploadRequest{Body: bytes.NewReader(data), Size: int64(len(data)), Filename: "x.png", Rating: booru.RatingSafe})
	if err != nil {
		t.Fatal(err)
	}
	stored, _ := m.Stored(res.PostID)
	a := wbtest.SeedAsset(t, ctx, pool, "s5w", res.PostID, stored)
	s, err := OpenWith(pool, nil, m, defaultWB, defaultLC, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st, err := s.Writeback.Status(ctx); err != nil || st.Settings.Enabled || st.Mode != writeback.ModeOff {
		t.Fatalf("legacy off must stay disabled: %+v %v", st, err)
	}
	if _, err := s.Writeback.PlanAsset(ctx, a.ID); !errors.Is(err, writeback.ErrDisabled) {
		t.Fatalf("plan with writeback off: %v", err)
	}
	store := lcpg.New(pool)
	status := func() lifecycle.AssetView {
		t.Helper()
		v, err := store.Asset(ctx, a.ID, 50)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	scan := func() {
		t.Helper()
		if rep, err := s.Lifecycle.Scan(ctx); err != nil || rep.State != lifecycle.ScanCompleted {
			t.Fatalf("scan %v %+v", err, rep)
		}
	}
	scan()
	if v := status(); v.Status != lifecycle.StatusActive {
		t.Fatalf("initial %+v", v)
	}
	// One 404 changes nothing.
	m.Remove(res.PostID)
	scan()
	if v := status(); v.Status != lifecycle.StatusActive || v.Lifecycle != "active" {
		t.Fatalf("a single 404 changed the asset: %+v", v)
	}
	// Absent for the configured number of scans: unknown, never deleted.
	scan()
	scan()
	v := status()
	if v.Status != lifecycle.StatusUnknown || v.Lifecycle != "active" {
		t.Fatalf("absent post must be unknown and the asset kept: %+v", v)
	}
	for i := 0; i < 3; i++ {
		scan()
	}
	if v := status(); v.Status == lifecycle.StatusDeleted || v.Lifecycle != "active" {
		t.Fatalf("absent post was deleted: %+v", v)
	}
}

// TestOpenWithoutBooruIsDisabled: no Booru port means every Booru
// operation reports disabled instead of failing open.
func TestOpenWithoutBooruIsDisabled(t *testing.T) {
	pool := wbtest.Pool(t)
	s, err := Open(pool, nil, defaultWB, defaultLC, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lifecycle.Scan(wbtest.Ctx(t)); !errors.Is(err, lifecycle.ErrDisabled) {
		t.Fatalf("scan without booru: %v", err)
	}
}
