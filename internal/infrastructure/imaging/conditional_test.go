package imaging

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math/rand"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
)

func conditionalFixture(w, h int, alpha bool) *image.NRGBA {
	m := image.NewNRGBA(image.Rect(0, 0, w, h))
	rng := rand.New(rand.NewSource(42))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			a := uint8(255)
			if alpha {
				a = uint8(32 + rng.Intn(224))
			}
			m.SetNRGBA(x, y, color.NRGBA{R: uint8(rng.Intn(256)), G: uint8(rng.Intn(256)), B: uint8(rng.Intn(256)), A: a})
		}
	}
	return m
}

func wholeFromBytes(t *testing.T, data []byte, profile content.PreprocessProfile) Derived {
	t.Helper()
	im, s, err := Decode(data, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	out, err := Derive(Orient(NRGBA64(im), s.ExifOrientation), s.ExifOrientation, DeriveRequest{Profile: profile, Source: &VerifiedImage{Bytes: data, Structure: s}})
	if err != nil || len(out) != 1 {
		t.Fatalf("derive: %v (count %d)", err, len(out))
	}
	return out[0]
}

func TestConditionalWholeRetainsEligibleSource(t *testing.T) {
	p := BuiltinProfiles()[content.WholeConditionalProfile]
	im := conditionalFixture(48, 32, false)
	for _, format := range []string{"image/jpeg", "image/png"} {
		var buf bytes.Buffer
		var err error
		if format == "image/jpeg" {
			err = jpeg.Encode(&buf, im, &jpeg.Options{Quality: 82})
		} else {
			err = png.Encode(&buf, im)
		}
		if err != nil {
			t.Fatal(err)
		}
		original := bytes.Clone(buf.Bytes())
		d := wholeFromBytes(t, original, p)
		if d.MediaType != format || !bytes.Equal(d.Bytes, original) || d.SHA256 != sha256.Sum256(original) {
			t.Fatalf("%s unexpectedly re-encoded", format)
		}
		if d.Width != 48 || d.Height != 32 || d.Transform.Crop != nil {
			t.Fatal("incorrect passthrough transform")
		}
	}
}

func TestConditionalWholeDoesNotForwardPrivateMetadata(t *testing.T) {
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, conditionalFixture(32, 32, false), nil); err != nil {
		t.Fatal(err)
	}
	// Valid JPEG COM marker containing ordinary private metadata.
	body := []byte("private-location")
	segment := []byte{0xff, 0xfe, 0, 0}
	binary.BigEndian.PutUint16(segment[2:], uint16(len(body)+2))
	segment = append(segment, body...)
	original := append(append(bytes.Clone(buf.Bytes()[:2]), segment...), buf.Bytes()[2:]...)
	d := wholeFromBytes(t, original, BuiltinProfiles()[content.WholeConditionalProfile])
	if bytes.Equal(d.Bytes, original) || bytes.Contains(d.Bytes, body) {
		t.Fatal("metadata escaped through passthrough")
	}
	if d.Width != 32 || d.Height != 32 || d.MediaType != "image/png" {
		t.Fatal("small metadata-bearing input should get lossless safe output")
	}
}

func TestConditionalSmallCropKeepsPixelsAndAlpha(t *testing.T) {
	m := NRGBA64(conditionalFixture(160, 120, true))
	p := BuiltinProfiles()[content.RegionConditionalProfile]
	box := content.Rect{X: 20, Y: 30, W: 48, H: 32}
	out, err := Derive(m, 1, DeriveRequest{Profile: p, Regions: map[string]content.Rect{"r-0": box}})
	if err != nil || len(out) != 1 {
		t.Fatalf("crop: %v", err)
	}
	d := out[0]
	if d.MediaType != "image/png" || d.Transform.Crop == nil || *d.Transform.Crop != box {
		t.Fatal("small crop must be lossless with source coordinates")
	}
	want := Crop(m, PaddedRect(box, d.Transform.PaddingPx, 160, 120))
	decoded, err := png.Decode(bytes.NewReader(d.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	got := NRGBA64(decoded)
	if got.Bounds() != want.Bounds() || !bytes.Equal(got.Pix, want.Pix) {
		t.Fatal("crop pixel precision or alpha changed")
	}
}

func TestConditionalBudgetAndFloor(t *testing.T) {
	m := NRGBA64(conditionalFixture(1700, 1100, false))
	p := BuiltinProfiles()[content.WholeConditionalProfile]
	original := sha256.Sum256(m.Pix)
	out, err := Derive(m, 1, DeriveRequest{Profile: p})
	if err != nil || len(out) != 1 {
		t.Fatalf("large derivative: %v", err)
	}
	d := out[0]
	if len(d.Bytes) > 1<<20 || max(d.Width, d.Height) > 1536 || max(d.Width, d.Height) < 768 {
		t.Fatalf("budget/floor violated: %dx%d, %d bytes", d.Width, d.Height, len(d.Bytes))
	}
	if sha256.Sum256(m.Pix) != original {
		t.Fatal("source pixels modified")
	}
	// Force a hard-cap failure without permitting downscaling or lower quality.
	params, err := ParseProfileParams(p.Params)
	if err != nil {
		t.Fatal(err)
	}
	params.MaxLongSide, params.MinLongSide = 256, 256
	params.TargetBytes, params.MaxOutputBytes = 1024, 1024
	params.MinQuality = params.Quality
	p.ID = "conditional-test-floor.v1"
	p.Params, _ = json.Marshal(params)
	if _, err := Derive(NRGBA64(conditionalFixture(256, 256, true)), 1, DeriveRequest{Profile: p}); err == nil {
		t.Fatal("hard cap must not be bypassed or alpha discarded")
	}
}

func TestConditionalLegacyIdentityUnchanged(t *testing.T) {
	p := BuiltinProfiles()[ProfileWholeJPEG1536]
	if p.AlgorithmVersion != DeriveVersion {
		t.Fatal("legacy algorithm changed")
	}
	if string(p.Params) != `{"max_long_side":1536,"encoding":"jpeg","quality":90,"background":"#ffffff","max_output_bytes":4194304}` {
		t.Fatalf("legacy params changed: %s", p.Params)
	}
	d, err := Derive(NRGBA64(conditionalFixture(32, 32, false)), 1, DeriveRequest{Profile: p})
	if err != nil || len(d) != 1 || d[0].MediaType != "image/jpeg" {
		t.Fatalf("legacy JPEG contract changed: %v", err)
	}
}
