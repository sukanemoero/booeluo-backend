package imaging

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"maps"
	"math"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
)

// ResizeVersion names the resampling method: an exact area-average (box)
// filter over gamma-encoded sRGB values with alpha weighting (premultiplied
// accumulation), downscale only. Pixel art is not blurred when the scale is
// 1 (no resampling); upscaling never happens.
const ResizeVersion = "area-average-encoded.v1"

// FitLongSide returns the size of a w x h image scaled so that its long side
// is at most maxSide (never upscaled, at least 1 px per side).
func FitLongSide(w, h, maxSide int) (int, int) {
	long := max(w, h)
	if maxSide <= 0 || long <= maxSide {
		return w, h
	}
	s := float64(maxSide) / float64(long)
	return max(1, int(math.Round(float64(w)*s))), max(1, int(math.Round(float64(h)*s)))
}

// Resize downscales m to dw x dh with an area-average filter. dw/dh larger
// than the source are an error (no upscaling).
func Resize(m *image.NRGBA64, dw, dh int) (*image.NRGBA64, error) {
	sw, sh := m.Rect.Dx(), m.Rect.Dy()
	if dw < 1 || dh < 1 || dw > sw || dh > sh {
		return nil, fmt.Errorf("imaging: resize %dx%d -> %dx%d is not a downscale", sw, sh, dw, dh)
	}
	if dw == sw && dh == sh {
		return m, nil
	}
	out := image.NewNRGBA64(image.Rect(0, 0, dw, dh))
	sx, sy := float64(sw)/float64(dw), float64(sh)/float64(dh)
	for oy := 0; oy < dh; oy++ {
		y0, y1 := float64(oy)*sy, float64(oy+1)*sy
		for ox := 0; ox < dw; ox++ {
			x0, x1 := float64(ox)*sx, float64(ox+1)*sx
			var r, g, b, a, area float64
			for yy := int(y0); yy < sh && float64(yy) < y1; yy++ {
				wy := math.Min(y1, float64(yy+1)) - math.Max(y0, float64(yy))
				if wy <= 0 {
					continue
				}
				for xx := int(x0); xx < sw && float64(xx) < x1; xx++ {
					wx := math.Min(x1, float64(xx+1)) - math.Max(x0, float64(xx))
					if wx <= 0 {
						continue
					}
					wgt := wx * wy
					i := yy*m.Stride + xx*8
					p := m.Pix[i : i+8 : i+8]
					pa := float64(uint16(p[6])<<8|uint16(p[7])) / 65535
					r += wgt * pa * float64(uint16(p[0])<<8|uint16(p[1]))
					g += wgt * pa * float64(uint16(p[2])<<8|uint16(p[3]))
					b += wgt * pa * float64(uint16(p[4])<<8|uint16(p[5]))
					a += wgt * pa
					area += wgt
				}
			}
			var c color.NRGBA64
			if a > 0 {
				c = color.NRGBA64{R: u16(r / a), G: u16(g / a), B: u16(b / a), A: u16(a / area * 65535)}
			}
			out.SetNRGBA64(ox, oy, c)
		}
	}
	return out, nil
}

func u16(v float64) uint16 { return uint16(math.Max(0, math.Min(65535, math.Round(v)))) }

// Flatten composites m over an opaque background color (encoded sRGB, the
// same space the resize works in) and returns an 8-bit opaque image.
func Flatten(m *image.NRGBA64, bg color.NRGBA) *image.NRGBA {
	w, h := m.Rect.Dx(), m.Rect.Dy()
	out := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			c := m.NRGBA64At(x, y)
			a := float64(c.A) / 65535
			mix := func(v uint16, b uint8) uint8 {
				return uint8(math.Round((a*float64(v)/65535 + (1-a)*float64(b)/255) * 255))
			}
			out.SetNRGBA(x, y, color.NRGBA{R: mix(c.R, bg.R), G: mix(c.G, bg.G), B: mix(c.B, bg.B), A: 255})
		}
	}
	return out
}

// to8 converts m to 8-bit NRGBA keeping alpha.
func to8(m *image.NRGBA64) *image.NRGBA {
	w, h := m.Rect.Dx(), m.Rect.Dy()
	out := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			c := m.NRGBA64At(x, y)
			out.SetNRGBA(x, y, color.NRGBA{R: uint8(c.R >> 8), G: uint8(c.G >> 8), B: uint8(c.B >> 8), A: uint8(c.A >> 8)})
		}
	}
	return out
}

// HasTransparency reports whether any pixel of m is not fully opaque.
func HasTransparency(m *image.NRGBA64) bool {
	w, h := m.Rect.Dx(), m.Rect.Dy()
	for y := 0; y < h; y++ {
		row := m.Pix[y*m.Stride : y*m.Stride+w*8]
		for x := 6; x < len(row); x += 8 {
			if row[x] != 0xff || row[x+1] != 0xff {
				return true
			}
		}
	}
	return false
}

// Crop returns the sub-image r (in m's coordinates) as a new image.
func Crop(m *image.NRGBA64, r image.Rectangle) *image.NRGBA64 {
	out := image.NewNRGBA64(image.Rect(0, 0, r.Dx(), r.Dy()))
	for y := 0; y < r.Dy(); y++ {
		si := (r.Min.Y+y)*m.Stride + r.Min.X*8
		copy(out.Pix[y*out.Stride:y*out.Stride+r.Dx()*8], m.Pix[si:si+r.Dx()*8])
	}
	return out
}

// EncodeJPEG flattens m over bg and encodes it as a baseline JPEG without
// any metadata (the standard library encoder writes none).
func EncodeJPEG(m *image.NRGBA64, quality int, bg color.NRGBA) ([]byte, error) {
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, Flatten(m, bg), &jpeg.Options{Quality: quality}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// EncodePNG encodes m as an 8-bit PNG (alpha kept) without metadata
// chunks.
func EncodePNG(m *image.NRGBA64) ([]byte, error) {
	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.BestCompression}
	if err := enc.Encode(&buf, to8(m)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// --- preprocessing profiles ------------------------------------------------

// DeriveVersion names the derivative algorithm (preprocess profiles below).
const DeriveVersion = "preprocess.v1+" + ResizeVersion

// ConditionalDeriveVersion is a distinct, immutable analysis recipe.
const ConditionalDeriveVersion = "preprocess.conditional.v2+" + ResizeVersion

// ProfileParams are the canonical parameters of a preprocessing profile
// (content.PreprocessProfile.Params). Unused fields are omitted.
type ProfileParams struct {
	// MaxLongSide bounds the output's long side (downscale only).
	MaxLongSide int `json:"max_long_side"`
	// Encoding is "jpeg", "png", or "auto" (conditional v2 only).
	Encoding string `json:"encoding"`
	// Quality is the JPEG quality.
	Quality int `json:"quality,omitempty"`
	// Background is the flattening color of transparent pixels for JPEG
	// output ("#rrggbb").
	Background string `json:"background,omitempty"`
	// PaddingRatio expands a region crop by this share of the region's
	// long side on every side (clamped to the image).
	PaddingRatio float64 `json:"padding_ratio,omitempty"`
	// TileSize, TileOverlap and MaxTiles define the tile grid.
	TileSize    int `json:"tile_size,omitempty"`
	TileOverlap int `json:"tile_overlap,omitempty"`
	MaxTiles    int `json:"max_tiles,omitempty"`
	// MaxOutputBytes bounds every encoded output.
	MaxOutputBytes int `json:"max_output_bytes"`
	// The conditional recipe tries a lossless candidate first, then bounded
	// quality/downscale attempts. TargetBytes is soft; MaxOutputBytes is hard.
	TargetBytes int `json:"target_bytes,omitempty"`
	MinQuality  int `json:"min_quality,omitempty"`
	MinLongSide int `json:"min_long_side,omitempty"`
}

// Built-in profiles (versioned; a parameter change is a new profile id).
const (
	ProfileWholeJPEG1536  = "whole-jpeg-1536.v1"
	ProfileRegionJPEG1024 = "region-jpeg-1024.v1"
	ProfileTileJPEG1024   = "tile-jpeg-1024.v1"
	ProfilePreview512     = "preview-512.v1"
)

// BuiltinProfiles returns the built-in preprocessing profiles.
func BuiltinProfiles() map[string]content.PreprocessProfile {
	mk := func(id string, kind content.PreprocessKind, p ProfileParams) content.PreprocessProfile {
		raw, _ := json.Marshal(p)
		return content.PreprocessProfile{ID: id, Kind: kind, AlgorithmVersion: DeriveVersion, Params: raw}
	}
	conditional := func(id string, kind content.PreprocessKind, p ProfileParams) content.PreprocessProfile {
		profile := mk(id, kind, p)
		profile.AlgorithmVersion = ConditionalDeriveVersion
		return profile
	}
	return map[string]content.PreprocessProfile{
		content.WholeConditionalProfile: conditional(content.WholeConditionalProfile, content.KindWhole,
			ProfileParams{MaxLongSide: 1536, Encoding: "auto", Quality: 90, Background: "#ffffff", MaxOutputBytes: 1 << 20,
				TargetBytes: 400 << 10, MinQuality: 75, MinLongSide: 768}),
		content.RegionConditionalProfile: conditional(content.RegionConditionalProfile, content.KindRegionCrop,
			ProfileParams{MaxLongSide: 1024, Encoding: "auto", Quality: 95, Background: "#ffffff", PaddingRatio: 0.1, MaxOutputBytes: 512 << 10,
				TargetBytes: 200 << 10, MinQuality: 85, MinLongSide: 512}),
		ProfileWholeJPEG1536: mk(ProfileWholeJPEG1536, content.KindWhole,
			ProfileParams{MaxLongSide: 1536, Encoding: "jpeg", Quality: 90, Background: "#ffffff", MaxOutputBytes: 4 << 20}),
		ProfileRegionJPEG1024: mk(ProfileRegionJPEG1024, content.KindRegionCrop,
			ProfileParams{MaxLongSide: 1024, Encoding: "jpeg", Quality: 90, Background: "#ffffff", PaddingRatio: 0.1, MaxOutputBytes: 4 << 20}),
		ProfileTileJPEG1024: mk(ProfileTileJPEG1024, content.KindTile,
			ProfileParams{MaxLongSide: 1024, Encoding: "jpeg", Quality: 90, Background: "#ffffff", TileSize: 1024, TileOverlap: 128,
				MaxTiles: 16, MaxOutputBytes: 4 << 20}),
	}
}

// ParseProfileParams decodes and checks profile parameters.
func ParseProfileParams(raw json.RawMessage) (ProfileParams, error) {
	var p ProfileParams
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, fmt.Errorf("imaging: profile params: %v", err)
	}
	switch {
	case p.MaxLongSide < 16 || p.MaxLongSide > 8192:
		return p, errors.New("imaging: max_long_side must be 16..8192")
	case p.Encoding != "jpeg" && p.Encoding != "png" && p.Encoding != "auto":
		return p, errors.New("imaging: encoding must be jpeg, png or auto")
	case p.Encoding != "png" && (p.Quality < 50 || p.Quality > 100):
		return p, errors.New("imaging: jpeg quality must be 50..100")
	case p.MaxOutputBytes < 1024 || p.MaxOutputBytes > 32<<20:
		return p, errors.New("imaging: max_output_bytes must be 1 KiB..32 MiB")
	case p.PaddingRatio < 0 || p.PaddingRatio > 1:
		return p, errors.New("imaging: padding_ratio must be 0..1")
	case p.TileSize != 0 && (p.TileSize < 64 || p.TileOverlap < 0 || p.TileOverlap >= p.TileSize || p.MaxTiles < 1 || p.MaxTiles > 64):
		return p, errors.New("imaging: tile_size >= 64, 0 <= overlap < size, max_tiles 1..64")
	}
	if p.Encoding == "auto" {
		if p.TargetBytes < 1024 || p.TargetBytes > p.MaxOutputBytes || p.MinQuality < 50 || p.MinQuality > p.Quality || p.MinLongSide < 16 || p.MinLongSide > p.MaxLongSide {
			return p, errors.New("imaging: invalid conditional target, quality floor or dimension floor")
		}
	} else if p.TargetBytes != 0 || p.MinQuality != 0 || p.MinLongSide != 0 {
		return p, errors.New("imaging: conditional parameters require auto encoding")
	}
	if _, err := parseHexColor(p.Background); p.Encoding != "png" && err != nil {
		return p, err
	}
	return p, nil
}

func parseHexColor(s string) (color.NRGBA, error) {
	var r, g, b uint8
	if len(s) != 7 || s[0] != '#' {
		return color.NRGBA{}, errors.New("imaging: background must be #rrggbb")
	}
	if _, err := fmt.Sscanf(s, "#%02x%02x%02x", &r, &g, &b); err != nil {
		return color.NRGBA{}, errors.New("imaging: background must be #rrggbb")
	}
	return color.NRGBA{R: r, G: g, B: b, A: 255}, nil
}

// Derived is one encoded derivative.
type Derived struct {
	RegionKey string
	Transform content.Transform
	MediaType string
	Width     int
	Height    int
	SHA256    [32]byte
	Bytes     []byte
}

// DeriveRequest selects the derivatives of one profile.
type DeriveRequest struct {
	Profile content.PreprocessProfile
	// Regions are crop rectangles in display-oriented pixel coordinates
	// (region_crop only), keyed by region key.
	Regions map[string]content.Rect
	// Source is optional and must be the exact bytes/structure successfully
	// decoded to m by the isolated imagebox. Only whole-image v2 may reuse it.
	Source *VerifiedImage
}

// Derive produces the derivatives of profile req.Profile from the oriented
// image m (EXIF orientation o already applied; m's size is the oriented
// source size). Coordinates are display-oriented pixels; the Transform of
// each output records the source size, orientation, crop, padding and
// output size so a consumer can map coordinates back.
func Derive(m *image.NRGBA64, o int, req DeriveRequest) ([]Derived, error) {
	if err := req.Profile.Validate(); err != nil {
		return nil, err
	}
	p, err := ParseProfileParams(req.Profile.Params)
	if err != nil {
		return nil, err
	}
	conditional := req.Profile.AlgorithmVersion == ConditionalDeriveVersion
	if conditional != (p.Encoding == "auto") {
		return nil, errors.New("imaging: auto encoding requires the conditional v2 algorithm")
	}
	sw, sh := m.Rect.Dx(), m.Rect.Dy()
	if sw > content.MaxImageDimension || sh > content.MaxImageDimension {
		return nil, problem(KindLimit, "dimension_limit", "source exceeds %d", content.MaxImageDimension)
	}
	o = max(1, min(8, o))
	encode := func(key string, img *image.NRGBA64, t content.Transform) (Derived, error) {
		if conditional {
			var src *VerifiedImage
			if req.Profile.Kind == content.KindWhole && t.Crop == nil {
				src = req.Source
			}
			return deriveConditional(key, img, t, p, src)
		}
		dw, dh := FitLongSide(img.Rect.Dx(), img.Rect.Dy(), p.MaxLongSide)
		r, err := Resize(img, dw, dh)
		if err != nil {
			return Derived{}, err
		}
		var b []byte
		mt := "image/jpeg"
		if p.Encoding == "png" {
			mt = "image/png"
			b, err = EncodePNG(r)
		} else {
			bg, _ := parseHexColor(p.Background)
			b, err = EncodeJPEG(r, p.Quality, bg)
		}
		if err != nil {
			return Derived{}, err
		}
		if len(b) > p.MaxOutputBytes {
			return Derived{}, problem(KindLimit, "output_limit", "derivative of %d bytes exceeds %d", len(b), p.MaxOutputBytes)
		}
		t.OutputWidth, t.OutputHeight = dw, dh
		if err := t.Validate(); err != nil {
			return Derived{}, err
		}
		return Derived{RegionKey: key, Transform: t, MediaType: mt, Width: dw, Height: dh, SHA256: sha256.Sum256(b), Bytes: b}, nil
	}
	base := content.Transform{SourceWidth: sw, SourceHeight: sh, ExifOrientation: o}
	switch req.Profile.Kind {
	case content.KindWhole, content.KindDetectorInput, content.KindOCRInput:
		d, err := encode("", m, base)
		if err != nil {
			return nil, err
		}
		return []Derived{d}, nil
	case content.KindRegionCrop:
		if len(req.Regions) == 0 || len(req.Regions) > 64 {
			return nil, errors.New("imaging: region_crop needs 1..64 regions")
		}
		var out []Derived
		for _, key := range slices.Sorted(maps.Keys(req.Regions)) {
			c := req.Regions[key]
			if c.X < 0 || c.Y < 0 || c.W < 1 || c.H < 1 || c.X+c.W > sw || c.Y+c.H > sh {
				return nil, fmt.Errorf("imaging: region %q lies outside the oriented image", key)
			}
			pad := int(math.Round(p.PaddingRatio * float64(max(c.W, c.H))))
			eff := PaddedRect(c, pad, sw, sh)
			t := base
			cc := c
			t.Crop, t.PaddingPx = &cc, pad
			d, err := encode(key, Crop(m, eff), t)
			if err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, nil
	case content.KindTile:
		rects, err := TileGrid(sw, sh, p.TileSize, p.TileOverlap, p.MaxTiles)
		if err != nil {
			return nil, err
		}
		out := make([]Derived, 0, len(rects))
		for i, r := range rects {
			t := base
			cc := content.Rect{X: r.Min.X, Y: r.Min.Y, W: r.Dx(), H: r.Dy()}
			t.Crop = &cc
			d, err := encode(fmt.Sprintf("tile-%02d", i), Crop(m, r), t)
			if err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, nil
	}
	return nil, fmt.Errorf("imaging: unsupported profile kind %q", req.Profile.Kind)
}

// PaddedRect expands c by pad pixels on every side, clamped to w x h. This
// is the effective crop of a region_crop Transform (Crop + PaddingPx).
func PaddedRect(c content.Rect, pad, w, h int) image.Rectangle {
	return image.Rect(max(0, c.X-pad), max(0, c.Y-pad), min(w, c.X+c.W+pad), min(h, c.Y+c.H+pad))
}

// TileGrid returns the tiles of a w x h image: size x size tiles stepping
// by size-overlap, the last row/column aligned to the image edge. An image
// smaller than a tile is one tile. More than maxTiles tiles is a limit
// error (the caller may use a whole-image profile instead).
func TileGrid(w, h, size, overlap, maxTiles int) ([]image.Rectangle, error) {
	if size < 1 || overlap < 0 || overlap >= size {
		return nil, errors.New("imaging: invalid tile grid")
	}
	starts := func(n int) []int {
		if n <= size {
			return []int{0}
		}
		step := size - overlap
		var s []int
		for x := 0; ; x += step {
			if x+size >= n {
				s = append(s, n-size)
				break
			}
			s = append(s, x)
		}
		return s
	}
	xs, ys := starts(w), starts(h)
	if len(xs)*len(ys) > maxTiles {
		return nil, problem(KindLimit, "tile_limit", "%d tiles exceed %d", len(xs)*len(ys), maxTiles)
	}
	var out []image.Rectangle
	for _, y := range ys {
		for _, x := range xs {
			out = append(out, image.Rect(x, y, min(w, x+size), min(h, y+size)))
		}
	}
	return out, nil
}

// Preview renders the safe re-encoded preview of a cleared image: long side
// at most maxSide, PNG when the image has transparency, JPEG (quality 85)
// otherwise; no metadata is carried over.
func Preview(m *image.NRGBA64, maxSide int) (mediaType string, b []byte, w, h int, err error) {
	w, h = FitLongSide(m.Rect.Dx(), m.Rect.Dy(), maxSide)
	r, err := Resize(m, w, h)
	if err != nil {
		return "", nil, 0, 0, err
	}
	if HasTransparency(r) {
		b, err = EncodePNG(r)
		return "image/png", b, w, h, err
	}
	b, err = EncodeJPEG(r, 85, color.NRGBA{R: 255, G: 255, B: 255, A: 255})
	return "image/jpeg", b, w, h, err
}
