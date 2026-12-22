package imaging

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"image"
	"image/png"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
)

// VerifiedImage is the exact source and structural inspection returned by
// a successful bounded Decode of those bytes. Only the trusted imagebox
// child constructs it, after the complete decode; it is not a wire field.
// It must refer to the same image from which Derive's oriented pixels came.
type VerifiedImage struct {
	Bytes     []byte
	Structure Structure
}

// reusableWhole conservatively accepts only still JPEG/PNG inputs with
// no orientation transform, no private/unknown metadata, and no padding.
// Structural and complete pixel validation have already succeeded in the
// child. The metadata allowlist below is stricter than Inspect's rendering
// metadata classification. A rejected passthrough is safely re-encoded.
func reusableWhole(src *VerifiedImage, w, h, orientation, target int) string {
	if src == nil || len(src.Bytes) == 0 || len(src.Bytes) > target || orientation != 1 {
		return ""
	}
	s := src.Structure
	if s.Width != w || s.Height != h || s.Frames != 1 || s.ExifOrientation != 1 || s.HasICC || s.PaddingBytes != 0 {
		return ""
	}
	switch s.Format {
	case PNG:
		if cleanPNG(src.Bytes) {
			return "image/png"
		}
	case JPEG:
		// Do not forward CMYK or other unusual color spaces unchanged.
		if (s.ColorType == 1 || s.ColorType == 3) && cleanJPEG(src.Bytes) {
			return "image/jpeg"
		}
	}
	return ""
}

// cleanPNG accepts only the required coding chunks, palette and transparency.
// CRCs, dimensions, chunk ordering, and the pixel stream are checked by Decode.
func cleanPNG(data []byte) bool {
	if !bytes.HasPrefix(data, pngSignature) {
		return false
	}
	for pos := len(pngSignature); pos < len(data); {
		if len(data)-pos < 12 {
			return false
		}
		n := uint64(binary.BigEndian.Uint32(data[pos:]))
		if n > uint64(len(data)-pos-12) {
			return false
		}
		name := string(data[pos+4 : pos+8])
		pos += int(n) + 12
		switch name {
		case "IHDR", "PLTE", "IDAT", "tRNS":
		case "IEND":
			return n == 0 && pos == len(data)
		default:
			return false
		}
	}
	return false
}

// cleanJPEG permits coding markers and a fixed-size JFIF header with no
// embedded thumbnail. EXIF, ICC, comments, arbitrary APP segments, unknown
// markers and trailing data are never reused. Inspect and Decode already
// validated the structure and entropy-coded data.
func cleanJPEG(data []byte) bool {
	if len(data) < 4 || data[0] != 0xff || data[1] != 0xd8 {
		return false
	}
	seenJFIF := false
	for pos := 2; pos < len(data); {
		if data[pos] != 0xff {
			return false
		}
		for pos < len(data) && data[pos] == 0xff {
			pos++
		}
		if pos == len(data) {
			return false
		}
		marker := data[pos]
		pos++
		if marker == 0xd9 {
			return pos == len(data)
		}
		if len(data)-pos < 2 {
			return false
		}
		n := int(binary.BigEndian.Uint16(data[pos:]))
		if n < 2 || n > len(data)-pos {
			return false
		}
		body := data[pos+2 : pos+n]
		pos += n
		switch marker {
		case 0xc0, 0xc1, 0xc2, 0xc4, 0xdb, 0xdd:
		case 0xda:
			next, err := skipEntropy(data, pos)
			if err != nil {
				return false
			}
			pos = next
		case 0xe0:
			// The standard JFIF APP0 body is 14 bytes without a thumbnail.
			if seenJFIF || len(body) != 14 || !bytes.Equal(body[:5], []byte("JFIF\x00")) ||
				body[5] != 1 || body[6] > 2 || body[7] > 2 ||
				binary.BigEndian.Uint16(body[8:10]) == 0 || binary.BigEndian.Uint16(body[10:12]) == 0 || body[12] != 0 || body[13] != 0 {
				return false
			}
			seenJFIF = true
		default:
			return false
		}
	}
	return false
}

// losslessPNG preserves alpha and 16-bit pixel precision. Use the smaller
// 8-bit representation only when every channel is exactly representable.
// Neither encoding carries source metadata.
func losslessPNG(m *image.NRGBA64) ([]byte, error) {
	exact8 := true
	for y := 0; y < m.Rect.Dy() && exact8; y++ {
		row := m.Pix[y*m.Stride : y*m.Stride+m.Rect.Dx()*8]
		for x := 0; x < len(row); x += 2 {
			if row[x] != row[x+1] {
				exact8 = false
				break
			}
		}
	}
	var pixels image.Image = m
	if exact8 {
		pixels = to8(m)
	}
	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.DefaultCompression}
	if err := enc.Encode(&buf, pixels); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// deriveConditional tries, in order: reuse safe whole-source bytes; at the
// required resolution, try a lossless PNG; then, for opaque images only,
// try JPEG at descending quality; finally reduce resolution within a floor.
// Every resize uses the source pixels, never a previously encoded derivative.
// At most five resolutions and eleven JPEG qualities per resolution are
// attempted. If the soft target is unattainable, prefer the first candidate
// under the hard cap (highest resolution and lossless/highest quality first).
// Never silently cross the hard cap or the configured quality/dimension floor.
func deriveConditional(key string, img *image.NRGBA64, t content.Transform, p ProfileParams, src *VerifiedImage) (Derived, error) {
	w, h := img.Rect.Dx(), img.Rect.Dy()
	makeResult := func(mt string, data []byte, dw, dh int) (Derived, error) {
		tr := t
		tr.OutputWidth, tr.OutputHeight = dw, dh
		if err := tr.Validate(); err != nil {
			return Derived{}, err
		}
		return Derived{RegionKey: key, Transform: tr, MediaType: mt, Width: dw, Height: dh, SHA256: sha256.Sum256(data), Bytes: data}, nil
	}
	if max(w, h) <= p.MaxLongSide {
		if mt := reusableWhole(src, w, h, t.ExifOrientation, p.TargetBytes); mt != "" {
			return makeResult(mt, bytes.Clone(src.Bytes), w, h)
		}
	}
	bg, err := parseHexColor(p.Background)
	if err != nil {
		return Derived{}, err
	}
	var best Derived
	consider := func(mt string, data []byte, dw, dh int) (Derived, bool, error) {
		if len(data) > p.MaxOutputBytes {
			return Derived{}, false, nil
		}
		d, err := makeResult(mt, data, dw, dh)
		if err != nil {
			return Derived{}, false, err
		}
		if best.Bytes == nil {
			best = d
		}
		return d, len(data) <= p.TargetBytes, nil
	}
	longSide := min(max(w, h), p.MaxLongSide)
	floor := min(longSide, p.MinLongSide)
	transparent := HasTransparency(img)
	for level := 0; level < 5; level++ {
		if level == 4 {
			longSide = floor
		}
		dw, dh := FitLongSide(w, h, longSide)
		r, err := Resize(img, dw, dh)
		if err != nil {
			return Derived{}, err
		}
		data, err := losslessPNG(r)
		if err != nil {
			return Derived{}, err
		}
		if d, ok, err := consider("image/png", data, dw, dh); err != nil || ok {
			return d, err
		}
		// Alpha must not disappear merely to meet the byte target.
		if !transparent {
			for q := p.Quality; ; q = max(p.MinQuality, q-5) {
				data, err = EncodeJPEG(r, q, bg)
				if err != nil {
					return Derived{}, err
				}
				if d, ok, err := consider("image/jpeg", data, dw, dh); err != nil || ok {
					return d, err
				}
				if q == p.MinQuality {
					break
				}
			}
		}
		if longSide <= floor {
			break
		}
		longSide = max(floor, longSide*3/4)
	}
	if best.Bytes != nil {
		return best, nil
	}
	return Derived{}, problem(KindLimit, "output_limit", "conditional derivative exceeds %d bytes at the allowed quality and dimension floors", p.MaxOutputBytes)
}
