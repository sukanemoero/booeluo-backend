package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	_ "image/png" // PNG decoding
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// maxSourceBytes bounds a probe source image.
const maxSourceBytes = 16 << 20

// maxSourcePixels bounds decoding (matches the upload pixel cap).
const maxSourcePixels = 16 << 20

// loadImage turns a local approved file into a transferable image. With
// derive, larger images are downscaled (area average) to the long side
// bound and re-encoded as JPEG, which drops all metadata (EXIF/GPS).
// Without derive, the file must already satisfy the bound and is sent as
// is only when it carries no EXIF block.
func loadImage(data []byte, derive bool, longSide int) (provider.Image, map[string]any, error) {
	if len(data) == 0 || len(data) > maxSourceBytes {
		return provider.Image{}, nil, errors.New("image size out of range")
	}
	mt := http.DetectContentType(data)
	if mt != provider.MediaJPEG && mt != provider.MediaPNG {
		return provider.Image{}, nil, fmt.Errorf("unsupported probe image type %s (jpeg/png only)", mt)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return provider.Image{}, nil, errors.New("image header could not be decoded")
	}
	if cfg.Width < 1 || cfg.Height < 1 || int64(cfg.Width)*int64(cfg.Height) > maxSourcePixels {
		return provider.Image{}, nil, errors.New("image dimensions out of range")
	}
	orient := 1
	if mt == provider.MediaJPEG {
		orient = jpegOrientation(data)
	}
	src := map[string]any{"width": cfg.Width, "height": cfg.Height, "media_type": mt, "bytes": len(data), "exif_orientation": orient}
	if !derive {
		if max(cfg.Width, cfg.Height) > longSide {
			return provider.Image{}, src, fmt.Errorf("image long side %d exceeds %d (use -derive)", max(cfg.Width, cfg.Height), longSide)
		}
		if mt == provider.MediaJPEG && hasEXIF(data) {
			return provider.Image{}, src, errors.New("image carries EXIF metadata (use -derive to strip it)")
		}
		return provider.Image{MediaType: mt, Data: data, SHA256: sha256.Sum256(data), Width: cfg.Width, Height: cfg.Height}, src, nil
	}
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return provider.Image{}, src, errors.New("image could not be decoded")
	}
	img = orientImage(img, orient)
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if l := max(w, h); l > longSide {
		w, h = max(1, w*longSide/l), max(1, h*longSide/l)
	}
	out := downscale(img, w, h)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, out, &jpeg.Options{Quality: 90}); err != nil {
		return provider.Image{}, src, err
	}
	d := buf.Bytes()
	return provider.Image{MediaType: provider.MediaJPEG, Data: d, SHA256: sha256.Sum256(d), Width: w, Height: h}, src, nil
}

// downscale resamples with an area average (box filter).
func downscale(src image.Image, w, h int) *image.RGBA {
	b := src.Bounds()
	sw, sh := b.Dx(), b.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		y0, y1 := y*sh/h, max((y+1)*sh/h, y*sh/h+1)
		for x := 0; x < w; x++ {
			x0, x1 := x*sw/w, max((x+1)*sw/w, x*sw/w+1)
			var r, g, bl, a, n uint64
			for yy := y0; yy < y1; yy++ {
				for xx := x0; xx < x1; xx++ {
					cr, cg, cb, ca := src.At(b.Min.X+xx, b.Min.Y+yy).RGBA()
					r, g, bl, a, n = r+uint64(cr), g+uint64(cg), bl+uint64(cb), a+uint64(ca), n+1
				}
			}
			dst.SetRGBA(x, y, color.RGBA{uint8(r / n >> 8), uint8(g / n >> 8), uint8(bl / n >> 8), uint8(a / n >> 8)})
		}
	}
	return dst
}

// orientImage applies an EXIF orientation (1..8).
func orientImage(src image.Image, o int) image.Image {
	if o <= 1 || o > 8 {
		return src
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	ow, oh := w, h
	if o >= 5 {
		ow, oh = h, w
	}
	dst := image.NewRGBA(image.Rect(0, 0, ow, oh))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			var dx, dy int
			switch o {
			case 2:
				dx, dy = w-1-x, y
			case 3:
				dx, dy = w-1-x, h-1-y
			case 4:
				dx, dy = x, h-1-y
			case 5:
				dx, dy = y, x
			case 6:
				dx, dy = h-1-y, x
			case 7:
				dx, dy = h-1-y, w-1-x
			case 8:
				dx, dy = y, w-1-x
			}
			dst.Set(dx, dy, src.At(b.Min.X+x, b.Min.Y+y))
		}
	}
	return dst
}

// exifSegment returns the TIFF payload of the first APP1 Exif segment.
func exifSegment(data []byte) []byte {
	if len(data) < 4 || data[0] != 0xFF || data[1] != 0xD8 {
		return nil
	}
	i := 2
	for i+4 <= len(data) {
		if data[i] != 0xFF {
			return nil
		}
		marker := data[i+1]
		if marker == 0xDA || marker == 0xD9 {
			return nil
		}
		n := int(binary.BigEndian.Uint16(data[i+2:]))
		if n < 2 || i+2+n > len(data) {
			return nil
		}
		seg := data[i+4 : i+2+n]
		if marker == 0xE1 && len(seg) > 6 && string(seg[:6]) == "Exif\x00\x00" {
			return seg[6:]
		}
		i += 2 + n
	}
	return nil
}

func hasEXIF(data []byte) bool { return exifSegment(data) != nil }

// jpegOrientation reads EXIF tag 0x0112 from IFD0 (1 when absent).
func jpegOrientation(data []byte) int {
	t := exifSegment(data)
	if len(t) < 8 {
		return 1
	}
	var bo binary.ByteOrder
	switch string(t[:2]) {
	case "II":
		bo = binary.LittleEndian
	case "MM":
		bo = binary.BigEndian
	default:
		return 1
	}
	off := int(bo.Uint32(t[4:]))
	if off+2 > len(t) {
		return 1
	}
	n := int(bo.Uint16(t[off:]))
	for k := 0; k < n; k++ {
		e := off + 2 + 12*k
		if e+12 > len(t) {
			return 1
		}
		if bo.Uint16(t[e:]) == 0x0112 {
			v := int(bo.Uint16(t[e+8:]))
			if v >= 1 && v <= 8 {
				return v
			}
			return 1
		}
	}
	return 1
}
