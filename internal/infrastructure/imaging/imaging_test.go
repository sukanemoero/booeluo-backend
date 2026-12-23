package imaging_test

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"math"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
)

var (
	black = color.NRGBA{A: 255}
	white = color.NRGBA{R: 255, G: 255, B: 255, A: 255}
	gray  = color.NRGBA{R: 128, G: 128, B: 128, A: 255}
)

func lim() imaging.Limits { return imaging.DefaultLimits() }

func TestInspectAcceptsPNGAndJPEG(t *testing.T) {
	for name, b := range map[string][]byte{
		"png":       it.PNG(it.Solid(30, 20, gray)),
		"jpeg":      it.JPEG(it.Solid(30, 20, gray)),
		"gray_png":  it.PNG(image.NewGray(image.Rect(0, 0, 5, 9))),
		"jpeg_exif": it.WithExifOrientation(it.JPEG(it.Solid(30, 20, gray)), 6),
		"jpeg_pad":  it.Cat(it.JPEG(it.Solid(8, 8, gray)), make([]byte, 100)),
	} {
		s, err := imaging.Inspect(b, lim())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if s.Frames != 1 || s.Width < 1 {
			t.Fatalf("%s: %+v", name, s)
		}
	}
}

func TestInspectExifOrientation(t *testing.T) {
	for o := uint16(1); o <= 8; o++ {
		s, err := imaging.Inspect(it.WithExifOrientation(it.JPEG(it.Solid(4, 2, gray)), o), lim())
		if err != nil || s.ExifOrientation != int(o) {
			t.Fatalf("orientation %d: %d %v", o, s.ExifOrientation, err)
		}
	}
	// An out-of-range value is ignored (1).
	s, err := imaging.Inspect(it.WithExifOrientation(it.JPEG(it.Solid(4, 2, gray)), 9), lim())
	if err != nil || s.ExifOrientation != 1 {
		t.Fatalf("invalid orientation: %d %v", s.ExifOrientation, err)
	}
}

func TestInspectRejections(t *testing.T) {
	png := it.PNG(it.Solid(16, 16, gray))
	jpg := it.JPEG(it.Solid(16, 16, gray))
	badCRC := append([]byte{}, png...)
	badCRC[8+8+13] ^= 0xff
	small := lim()
	small.MaxMetadataBytes = 10
	cases := []struct {
		name       string
		data       []byte
		l          imaging.Limits
		kind, code string
	}{
		{"empty", nil, lim(), imaging.KindInvalid, "empty"},
		{"eicar_text", it.EICAR(), lim(), imaging.KindUnsupported, "unknown_format"},
		{"gif", []byte("GIF89a\x01\x00\x01\x00"), lim(), imaging.KindUnsupported, "unknown_format"},
		{"svg", []byte(`<svg xmlns="http://www.w3.org/2000/svg"/>`), lim(), imaging.KindUnsupported, "unknown_format"},
		{"pdf", []byte("%PDF-1.7\n"), lim(), imaging.KindUnsupported, "unknown_format"},
		{"zip", it.ZipTail, lim(), imaging.KindUnsupported, "unknown_format"},
		{"png_truncated", it.Truncate(png, len(png)-5), lim(), imaging.KindInvalid, "png_truncated"},
		{"png_bad_crc", badCRC, lim(), imaging.KindInvalid, "png_crc"},
		{"png_trailing_zip", it.Cat(png, it.ZipTail), lim(), imaging.KindInvalid, "trailing_data"},
		{"png_php_text", it.InsertPNGChunk(png, it.Chunk("tEXt", []byte("Comment\x00<?php system($_GET[0]); ?>"))), lim(), imaging.KindSuspicious, "suspicious_metadata"},
		{"png_unknown_critical", it.InsertPNGChunk(png, it.Chunk("XXXX", []byte("x"))), lim(), imaging.KindUnsupported, "png_critical_chunk"},
		{"apng", it.APNG(png, 2), lim(), imaging.KindLimit, "frame_limit"},
		{"png_huge_header", it.PNGWithHeader(100000, 100000), lim(), imaging.KindLimit, "dimension_limit"},
		{"png_pixel_limit", it.PNGWithHeader(16384, 16384), lim(), imaging.KindLimit, "pixel_limit"},
		{"png_metadata_limit", it.InsertPNGChunk(png, it.Chunk("tEXt", bytes.Repeat([]byte("a"), 64))), small, imaging.KindLimit, "metadata_limit"},
		{"jpeg_truncated", it.Truncate(jpg, len(jpg)/2), lim(), imaging.KindInvalid, "jpeg_truncated"},
		{"jpeg_trailing", it.Cat(jpg, []byte("hello world")), lim(), imaging.KindInvalid, "trailing_data"},
		{"jpeg_trailing_zip", it.Cat(jpg, it.ZipTail), lim(), imaging.KindInvalid, "trailing_data"},
		{"jpeg_script_comment", it.WithJPEGSegment(jpg, 0xfe, []byte("<script>alert(1)</script>")), lim(), imaging.KindSuspicious, "suspicious_metadata"},
		{"jpeg_eicar_after_eoi", it.Cat(jpg, it.EICAR()), lim(), imaging.KindInvalid, "trailing_data"},
		{"jpeg_header_only", it.Truncate(jpg, 3), lim(), imaging.KindInvalid, ""},
		{"too_many_bytes", png, imaging.Limits{MaxBytes: 10, MaxPixels: 1 << 20, MaxDimension: 100, MaxFrames: 1, MaxSegments: 100}, imaging.KindLimit, "too_many_bytes"},
	}
	for _, c := range cases {
		_, err := imaging.Inspect(c.data, c.l)
		p, ok := imaging.AsProblem(err)
		if !ok {
			t.Fatalf("%s: got %v, want a problem", c.name, err)
		}
		if p.Kind != c.kind || (c.code != "" && p.Code != c.code) {
			t.Fatalf("%s: got %s/%s, want %s/%s", c.name, p.Kind, p.Code, c.kind, c.code)
		}
	}
}

func TestDecodeChecksAgainstStructure(t *testing.T) {
	img, s, err := imaging.Decode(it.PNG(it.Solid(7, 3, gray)), lim())
	if err != nil || img.Bounds().Dx() != 7 || s.Height != 3 {
		t.Fatalf("decode: %v %+v", err, s)
	}
	// Header limits reject before any allocation.
	if _, _, err := imaging.Decode(it.PNGWithHeader(16000, 16000), lim()); err == nil {
		t.Fatal("oversize header decoded")
	}
	// Structurally fine but pixel data invalid.
	_, _, err = imaging.Decode(it.PNGWithHeader(64, 64), lim())
	if p, ok := imaging.AsProblem(err); !ok || p.Code != "pixel_decode" {
		t.Fatalf("bad IDAT: %v", err)
	}
}

func TestOrientMapsCorners(t *testing.T) {
	src := imaging.NRGBA64(it.Quadrants(4, 2)) // TL red, TR green, BL blue, BR white
	red := color.NRGBA64{R: 0xffff, A: 0xffff}
	// Orientation 6: rotate 90 CW -> the source top-left lands top-right.
	o6 := imaging.Orient(src, 6)
	if o6.Rect.Dx() != 2 || o6.Rect.Dy() != 4 || o6.NRGBA64At(1, 0) != red {
		t.Fatalf("o6: %v %v", o6.Rect, o6.NRGBA64At(1, 0))
	}
	// Orientation 8: rotate 90 CCW -> top-left lands bottom-left.
	if o8 := imaging.Orient(src, 8); o8.NRGBA64At(0, 3) != red {
		t.Fatalf("o8: %v", o8.NRGBA64At(0, 3))
	}
	// Orientation 3: 180 -> bottom-right.
	if o3 := imaging.Orient(src, 3); o3.NRGBA64At(3, 1) != red {
		t.Fatal("o3")
	}
	for o := 1; o <= 8; o++ {
		m := imaging.Orient(src, o)
		w, h := imaging.OrientedSize(4, 2, o)
		if m.Rect.Dx() != w || m.Rect.Dy() != h {
			t.Fatalf("orientation %d size %v", o, m.Rect)
		}
	}
}

func measure(t *testing.T, b []byte) attributes.Measurement {
	t.Helper()
	img, s, err := imaging.Decode(b, lim())
	if err != nil {
		t.Fatal(err)
	}
	m := imaging.Orient(imaging.NRGBA64(img), s.ExifOrientation)
	mm, err := imaging.Measure(m, s, s.ExifOrientation)
	if err != nil {
		t.Fatal(err)
	}
	mm.Source = content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	if err := mm.Validate(); err != nil {
		t.Fatalf("measurement invalid: %v", err)
	}
	return mm
}

func near(a, b, eps float64) bool { return math.Abs(a-b) <= eps }

func TestMeasureBrightness(t *testing.T) {
	blk := measure(t, it.PNG(it.Solid(10, 10, black)))
	if blk.Brightness.Mean != 0 || blk.Brightness.P95 > 0.001 || blk.AlphaMode != attributes.AlphaOpaque {
		t.Fatalf("black: %+v", blk.Brightness)
	}
	wht := measure(t, it.PNG(it.Solid(10, 10, white)))
	if !near(wht.Brightness.Mean, 1, 1e-9) || wht.Brightness.P05 < 0.999 {
		t.Fatalf("white: %+v", wht.Brightness)
	}
	// sRGB 128 linearizes to ~0.2158 relative luminance (not 0.5: the
	// statistic is linear light, gamma is not mixed in).
	g := measure(t, it.PNG(it.Solid(10, 10, gray)))
	if !near(g.Brightness.Mean, imaging.SRGBToLinear(128.0/255), 1e-4) || !near(g.Brightness.Median, 0.2158, 0.001) {
		t.Fatalf("gray: %+v", g.Brightness)
	}
	var ex imaging.Extra
	_ = json.Unmarshal(g.Extra, &ex)
	if !near(*ex.EncodedLuma709, 128.0/255, 1e-4) || !near(*ex.LStarMean, imaging.LStar(imaging.SRGBToLinear(128.0/255)), 1e-4) {
		t.Fatalf("gray extra: %s", g.Extra)
	}
	// Gradient: ordered quantiles strictly inside (0,1).
	gr := measure(t, it.PNG(it.Gradient(256, 4)))
	b := gr.Brightness
	if !(b.P05 < b.Median && b.Median < b.P95) || b.StdDev <= 0 {
		t.Fatalf("gradient: %+v", b)
	}
	// JPEG gray lands near the PNG value (lossy, same method).
	jg := measure(t, it.JPEG(it.Solid(16, 16, gray)))
	if !near(jg.Brightness.Mean, g.Brightness.Mean, 0.01) {
		t.Fatalf("jpeg gray %v png %v", jg.Brightness.Mean, g.Brightness.Mean)
	}
}

func TestMeasureAlpha(t *testing.T) {
	// Fully transparent: no brightness, never "dark".
	tr := measure(t, it.PNG(it.Solid(8, 8, color.NRGBA{})))
	if tr.Brightness != nil || tr.OpaqueFraction != 0 || tr.AlphaMode != attributes.AlphaExcluded {
		t.Fatalf("transparent: %+v", tr)
	}
	// Half the pixels transparent-black, half opaque white: the visible
	// content is white (transparent pixels are excluded, not black).
	m := it.Solid(8, 8, white)
	for y := 0; y < 4; y++ {
		for x := 0; x < 8; x++ {
			m.SetNRGBA(x, y, color.NRGBA{})
		}
	}
	h := measure(t, it.PNG(m))
	if h.OpaqueFraction != 0.5 || !near(h.Brightness.Mean, 1, 1e-9) {
		t.Fatalf("half: %v %+v", h.OpaqueFraction, h.Brightness)
	}
	// Translucent pixels weigh by alpha.
	m2 := it.Solid(2, 1, white)
	m2.SetNRGBA(1, 0, color.NRGBA{A: 85}) // black at 1/3 weight
	tw := measure(t, it.PNG(m2))
	if !near(tw.Brightness.Mean, 1/(1+85.0/255), 1e-6) {
		t.Fatalf("translucent: %v", tw.Brightness.Mean)
	}
	// An alpha channel that is fully opaque is opaque.
	op := measure(t, it.PNG(it.Solid(3, 3, color.NRGBA{R: 1, A: 255})))
	if op.AlphaMode != attributes.AlphaOpaque {
		t.Fatalf("opaque alpha: %v", op.AlphaMode)
	}
}

func TestMeasureGeometry(t *testing.T) {
	cases := []struct {
		w, h, o     int
		num, den    int
		orientation attributes.Orientation
	}{
		{30, 20, 1, 3, 2, attributes.Landscape},
		{20, 60, 1, 1, 3, attributes.Portrait},
		{17, 17, 1, 1, 1, attributes.Square},
		{64, 36, 1, 16, 9, attributes.Landscape},
		{1366, 768, 1, 683, 384, attributes.Landscape},
		{30, 20, 6, 2, 3, attributes.Portrait}, // rotated: display portrait
		{30, 20, 3, 3, 2, attributes.Landscape},
	}
	for _, c := range cases {
		b := it.WithExifOrientation(it.JPEG(it.Solid(c.w, c.h, gray)), uint16(c.o))
		m := measure(t, b)
		if m.AspectNum != c.num || m.AspectDen != c.den || m.Orientation != c.orientation || m.ExifOrientation != c.o {
			t.Fatalf("%dx%d o%d: %d:%d %s", c.w, c.h, c.o, m.AspectNum, m.AspectDen, m.Orientation)
		}
	}
}

func TestResizeAndTiles(t *testing.T) {
	if w, h := imaging.FitLongSide(4000, 3000, 1536); w != 1536 || h != 1152 {
		t.Fatalf("fit %d %d", w, h)
	}
	if w, h := imaging.FitLongSide(100, 50, 1536); w != 100 || h != 50 {
		t.Fatal("upscaled")
	}
	src := imaging.NRGBA64(it.Solid(9, 9, gray))
	r, err := imaging.Resize(src, 3, 3)
	if err != nil || r.NRGBA64At(1, 1) != src.NRGBA64At(0, 0) {
		t.Fatalf("resize: %v", err)
	}
	if _, err := imaging.Resize(src, 10, 10); err == nil {
		t.Fatal("upscale allowed")
	}
	// Transparent pixels do not darken the average (premultiplied).
	m := it.Solid(2, 1, white)
	m.SetNRGBA(1, 0, color.NRGBA{})
	r2, _ := imaging.Resize(imaging.NRGBA64(m), 1, 1)
	if c := r2.NRGBA64At(0, 0); c.R != 0xffff || c.A != 0x8000 {
		t.Fatalf("alpha resize: %+v", c)
	}
	tiles, err := imaging.TileGrid(2500, 1000, 1024, 128, 16)
	if err != nil || len(tiles) != 3 || tiles[2].Max.X != 2500 || tiles[0].Dy() != 1000 {
		t.Fatalf("tiles %v %v", tiles, err)
	}
	if _, err := imaging.TileGrid(20000, 20000, 1024, 128, 16); err == nil {
		t.Fatal("tile cap")
	}
	if r := imaging.PaddedRect(content.Rect{X: 5, Y: 5, W: 10, H: 10}, 8, 18, 100); r != image.Rect(0, 0, 18, 23) {
		t.Fatalf("padded %v", r)
	}
}

func TestDeriveProfiles(t *testing.T) {
	profiles := imaging.BuiltinProfiles()
	src := imaging.Orient(imaging.NRGBA64(it.Quadrants(3000, 2000)), 1)
	whole, err := imaging.Derive(src, 1, imaging.DeriveRequest{Profile: profiles[imaging.ProfileWholeJPEG1536]})
	if err != nil || len(whole) != 1 {
		t.Fatal(err)
	}
	d := whole[0]
	if d.Width != 1536 || d.Height != 1024 || d.MediaType != "image/jpeg" || d.Transform.SourceWidth != 3000 || d.Transform.Crop != nil {
		t.Fatalf("whole: %+v", d.Transform)
	}
	if s, err := imaging.Inspect(d.Bytes, lim()); err != nil || s.MetadataBytes != 0 {
		t.Fatalf("output not a clean JPEG: %v %+v", err, s)
	}
	again, _ := imaging.Derive(src, 1, imaging.DeriveRequest{Profile: profiles[imaging.ProfileWholeJPEG1536]})
	if again[0].SHA256 != d.SHA256 {
		t.Fatal("derive is not deterministic")
	}
	reg, err := imaging.Derive(src, 1, imaging.DeriveRequest{Profile: profiles[imaging.ProfileRegionJPEG1024],
		Regions: map[string]content.Rect{"r-0": {X: 0, Y: 0, W: 1000, H: 500}, "r-1": {X: 2000, Y: 1500, W: 1000, H: 500}}})
	if err != nil || len(reg) != 2 || reg[0].RegionKey != "r-0" || reg[0].Transform.PaddingPx != 100 {
		t.Fatalf("regions: %v %+v", err, reg)
	}
	// r-0 padded and clamped: 1100x600 -> fits 1024.
	if reg[0].Width != 1024 || reg[0].Height != 559 {
		t.Fatalf("region size %dx%d", reg[0].Width, reg[0].Height)
	}
	if _, err := imaging.Derive(src, 1, imaging.DeriveRequest{Profile: profiles[imaging.ProfileRegionJPEG1024],
		Regions: map[string]content.Rect{"bad": {X: 2500, Y: 0, W: 1000, H: 10}}}); err == nil {
		t.Fatal("out-of-bounds region accepted")
	}
	tiles, err := imaging.Derive(src, 1, imaging.DeriveRequest{Profile: profiles[imaging.ProfileTileJPEG1024]})
	if err != nil || len(tiles) != 12 {
		t.Fatalf("tiles: %v %d", err, len(tiles))
	}
	for _, tl := range tiles {
		if tl.Transform.Crop == nil || tl.Width > 1024 {
			t.Fatalf("tile %+v", tl.Transform)
		}
	}
	// Output byte bound.
	p := profiles[imaging.ProfileWholeJPEG1536]
	p.ID = "tiny-out.v1"
	pp, _ := imaging.ParseProfileParams(p.Params)
	pp.MaxOutputBytes = 1024
	p.Params, _ = json.Marshal(pp)
	if _, err := imaging.Derive(imaging.NRGBA64(it.Gradient(1500, 1500)), 1, imaging.DeriveRequest{Profile: p}); err == nil {
		t.Fatal("output limit not enforced")
	}
}

func TestPreview(t *testing.T) {
	mt, b, w, h, err := imaging.Preview(imaging.NRGBA64(it.Solid(1000, 500, gray)), 512)
	if err != nil || mt != "image/jpeg" || w != 512 || h != 256 || len(b) == 0 {
		t.Fatalf("preview: %v %s %d %d", err, mt, w, h)
	}
	mt, _, _, _, err = imaging.Preview(imaging.NRGBA64(it.Solid(10, 10, color.NRGBA{A: 10})), 512)
	if err != nil || mt != "image/png" {
		t.Fatalf("transparent preview: %v %s", err, mt)
	}
}
