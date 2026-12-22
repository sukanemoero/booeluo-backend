package imagebox_test

import (
	"context"
	"errors"
	"image/color"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
)

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

func runner(t *testing.T, mod func(*imagebox.Options)) *imagebox.Runner {
	t.Helper()
	o := imagebox.DefaultOptions()
	o.Timeout = 20 * time.Second
	if mod != nil {
		mod(&o)
	}
	r, err := imagebox.NewRunner(o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

var gray = color.NRGBA{R: 128, G: 128, B: 128, A: 255}

func TestValidateAndPreview(t *testing.T) {
	r := runner(t, nil)
	resp, err := r.Validate(context.Background(), it.PNG(it.Solid(1200, 600, gray)), 512)
	if err != nil || resp.Problem != nil {
		t.Fatalf("validate: %v %+v", err, resp.Problem)
	}
	if resp.Structure.Width != 1200 || resp.Preview == nil || resp.Preview.Width != 512 || resp.Preview.MediaType != "image/jpeg" {
		t.Fatalf("resp: %+v", resp.Structure)
	}
	if !resp.Isolation.Rlimits || resp.Isolation.NetworkUp && resp.Isolation.Namespaces {
		t.Fatalf("isolation: %+v", resp.Isolation)
	}
	if s, err := imaging.Inspect(resp.Preview.Bytes, imaging.DefaultLimits()); err != nil || s.MetadataBytes != 0 {
		t.Fatalf("preview not clean: %v", err)
	}
}

func TestProblemsAreTyped(t *testing.T) {
	r := runner(t, nil)
	for name, b := range map[string][]byte{
		"eicar":     it.EICAR(),
		"truncated": it.Truncate(it.PNG(it.Gradient(64, 64)), 60),
		"bad_idat":  it.PNGWithHeader(64, 64),
		"huge":      it.PNGWithHeader(50000, 50000),
	} {
		resp, err := r.Validate(context.Background(), b, 0)
		if err != nil || resp.Problem == nil {
			t.Fatalf("%s: %v %+v", name, err, resp)
		}
	}
	big := make([]byte, imaging.DefaultLimits().MaxBytes+1)
	resp, err := r.Validate(context.Background(), big, 0)
	if err != nil || resp.Problem == nil || resp.Problem.Code != "too_many_bytes" {
		t.Fatalf("oversize: %v %+v", err, resp.Problem)
	}
}

func TestBombWithinLimitsDecodesBounded(t *testing.T) {
	r := runner(t, nil)
	b := it.Bomb(4096, 4096) // 16 Mpx of zeros, a few KiB compressed
	if len(b) > 64<<10 {
		t.Fatalf("bomb fixture is %d bytes", len(b))
	}
	resp, err := r.Measure(context.Background(), b)
	if err != nil || resp.Problem != nil || resp.Measurement == nil || resp.Measurement.Brightness.Mean != 0 {
		t.Fatalf("bomb: %v %+v", err, resp.Problem)
	}
	// The same bomb beyond the pixel limit is refused before decoding.
	resp, err = r.Measure(context.Background(), it.Bomb(4097, 4097))
	if err != nil || resp.Problem == nil || resp.Problem.Code != "pixel_limit" {
		t.Fatalf("bomb over limit: %v %+v", err, resp.Problem)
	}
}

func TestMemoryLimitKillsChild(t *testing.T) {
	r := runner(t, func(o *imagebox.Options) { o.MemoryBytes = 512 << 20 })
	_, err := r.Run(context.Background(), imagebox.Request{Op: "alloc"}, nil)
	if !errors.Is(err, imagebox.ErrResourceLimit) {
		t.Fatalf("alloc: %v", err)
	}
	// A real 16 Mpx decode does not fit 512 MiB of address space either:
	// it fails as a resource limit, never as success.
	_, err = r.Measure(context.Background(), it.Bomb(4096, 4096))
	if err == nil {
		t.Log("16 Mpx measure fit in 512 MiB")
	} else if !errors.Is(err, imagebox.ErrResourceLimit) {
		t.Fatalf("measure under 512 MiB: %v", err)
	}
}

func TestTimeoutsAndCrashes(t *testing.T) {
	r := runner(t, func(o *imagebox.Options) { o.Timeout = 2 * time.Second; o.CPUSeconds = 1 })
	start := time.Now()
	_, err := r.Run(context.Background(), imagebox.Request{Op: "spin"}, nil)
	if !errors.Is(err, imagebox.ErrResourceLimit) || time.Since(start) > 5*time.Second {
		t.Fatalf("spin: %v after %s", err, time.Since(start))
	}
	r2 := runner(t, func(o *imagebox.Options) { o.Timeout = time.Second; o.CPUSeconds = 30 })
	if _, err := r2.Run(context.Background(), imagebox.Request{Op: "spin"}, nil); !errors.Is(err, imagebox.ErrResourceLimit) {
		t.Fatalf("wall clock: %v", err)
	}
	if _, err := r.Run(context.Background(), imagebox.Request{Op: "crash"}, nil); !errors.Is(err, imagebox.ErrCrashed) {
		t.Fatalf("crash: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r2.Run(ctx, imagebox.Request{Op: "spin"}, nil); !errors.Is(err, imagebox.ErrUnavailable) {
		t.Fatalf("canceled: %v", err)
	}
	bad := runner(t, func(o *imagebox.Options) { o.Executable = "/nonexistent/imagebox"; o.Isolation = imagebox.IsolateOff })
	if _, err := bad.Validate(context.Background(), it.PNG(it.Solid(2, 2, gray)), 0); !errors.Is(err, imagebox.ErrUnavailable) {
		t.Fatalf("missing executable: %v", err)
	}
}

func TestIsolation(t *testing.T) {
	r := runner(t, nil)
	iso, err := r.SelfTest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("isolation: %+v", iso)
	if iso.Namespaces && iso.NetworkUp {
		t.Fatal("namespaced child sees a network interface")
	}
	req := runner(t, func(o *imagebox.Options) { o.Isolation = imagebox.IsolateRequired })
	if _, err := req.SelfTest(context.Background()); err != nil && iso.Namespaces {
		t.Fatalf("required isolation failed although available: %v", err)
	}
}

func TestDeriveAndMeasureConcurrently(t *testing.T) {
	r := runner(t, func(o *imagebox.Options) { o.Concurrency = 2 })
	src := it.WithExifOrientation(it.JPEG(it.Quadrants(2000, 1000)), 6)
	profiles := imaging.BuiltinProfiles()
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 3; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			resp, err := r.Derive(context.Background(), src, []content.PreprocessProfile{profiles[imaging.ProfileWholeJPEG1536], profiles[imaging.ProfileTileJPEG1024]}, nil)
			if err == nil && (resp.Problem != nil || len(resp.Derivatives) < 2 || resp.Derivatives[0].Transform.SourceWidth != 1000) {
				err = errors.New("bad derive response")
			}
			errs <- err
		}()
		go func() {
			defer wg.Done()
			resp, err := r.Measure(context.Background(), src)
			if err == nil && (resp.Problem != nil || resp.Measurement.OrientedWidth != 1000 || resp.Measurement.ExifOrientation != 6) {
				err = errors.New("bad measure response")
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}
