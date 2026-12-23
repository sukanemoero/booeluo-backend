package imaging

import (
	"encoding/json"
	"image"
	"math"
	"sync"

	"github.com/sukanemoero/booeluo-backend/internal/core/attributes"
)

// MeasureAlgorithmVersion names the measurement method below. Any change of
// the method (color handling, weighting, histogram, percentiles) is a new
// version; stored measurements keep the version they were made with.
//
// Method (attributes-measure.v1):
//   - geometry from the display-oriented image (EXIF orientation applied);
//   - every pixel is decoded to 16-bit non-premultiplied RGBA;
//   - color: the encoded values are assumed sRGB (ICC profiles are not
//     applied; Color records srgb when the file declares sRGB, assumed_srgb
//     otherwise, and extra.icc_present when a profile was ignored);
//   - brightness = linear relative luminance Y = 0.2126 R + 0.7152 G +
//     0.0722 B over sRGB-linearized channels (IEC 61966-2-1 EOTF), in [0,1];
//   - alpha: visible-pixel weighting, weight = alpha / 65535; fully
//     transparent pixels weigh 0 and nothing is composited onto a
//     background (alpha mode transparent_excluded); an image without any
//     non-opaque pixel is opaque;
//   - mean and standard deviation are exact weighted moments; median, p05
//     and p95 come from a weighted 4096-bin histogram of Y with linear
//     interpolation inside the bin (resolution 1/4096);
//   - a fully transparent image has no brightness (nil), never "dark";
//   - extra (named separately, never mixed with Y): CIE L*/100 mean and
//     median (perceptual lightness from Y), BT.709 luma of the encoded
//     values (gamma-encoded, no linearization) mean, dark/bright shares
//     (Y < 0.01 / Y > 0.9), mean saturation (HSV, encoded values), alpha
//     facts, source format facts and the pixel coverage (all pixels).
const MeasureAlgorithmVersion = "attributes-measure.v1"

const histBins = 4096

var (
	srgbLUTOnce sync.Once
	srgbLUT     []float64
)

// linear returns the sRGB EOTF of a 16-bit encoded value.
func linear(v uint16) float64 {
	srgbLUTOnce.Do(func() {
		srgbLUT = make([]float64, 65536)
		for i := range srgbLUT {
			srgbLUT[i] = SRGBToLinear(float64(i) / 65535)
		}
	})
	return srgbLUT[v]
}

// SRGBToLinear is the sRGB electro-optical transfer function (c in [0,1]).
func SRGBToLinear(c float64) float64 {
	if c <= 0.04045 {
		return c / 12.92
	}
	return math.Pow((c+0.055)/1.055, 2.4)
}

// LinearToSRGB is the inverse of SRGBToLinear.
func LinearToSRGB(y float64) float64 {
	if y <= 0.0031308 {
		return y * 12.92
	}
	return 1.055*math.Pow(y, 1/2.4) - 0.055
}

// LStar returns CIE L*/100 for relative luminance y in [0,1].
func LStar(y float64) float64 {
	const e = 216.0 / 24389
	f := 0.0
	if y > e {
		f = math.Cbrt(y)
	} else {
		f = (24389.0/27*y + 16) / 116
	}
	return math.Max(0, math.Min(1, (116*f-16)/100))
}

// Extra is the JSON object stored in Measurement.Extra.
type Extra struct {
	Method           string   `json:"method"`
	Coverage         float64  `json:"coverage"`
	SourceFormat     string   `json:"source_format"`
	SourceWidth      int      `json:"source_width"`
	SourceHeight     int      `json:"source_height"`
	BitDepth         int      `json:"bit_depth"`
	ICCPresent       bool     `json:"icc_present"`
	PNGGamma         uint32   `json:"png_gamma,omitempty"`
	HasAlphaChannel  bool     `json:"has_alpha_channel"`
	TranslucentShare float64  `json:"translucent_share"`
	LStarMean        *float64 `json:"lstar_mean,omitempty"`
	LStarMedian      *float64 `json:"lstar_median,omitempty"`
	EncodedLuma709   *float64 `json:"encoded_luma_bt709_mean,omitempty"`
	DarkShare        *float64 `json:"dark_share_y_lt_0_01,omitempty"`
	BrightShare      *float64 `json:"bright_share_y_gt_0_9,omitempty"`
	SaturationMean   *float64 `json:"saturation_hsv_mean,omitempty"`
	LStarStdDev      *float64 `json:"lstar_stddev,omitempty"`
}

// Measure computes the attributes measurement of an oriented image. Source
// and ID are left empty for the caller. s describes the source file (from
// Decode) and o is the orientation that was applied to produce m.
func Measure(m *image.NRGBA64, s Structure, o int) (attributes.Measurement, error) {
	w, h := m.Rect.Dx(), m.Rect.Dy()
	var hist [histBins]float64
	var lhist [histBins]float64
	var sumW, sumY, sumY2, sumL, sumL2, sumLuma, sumSat, dark, bright float64
	var visible, translucent int64
	for y := 0; y < h; y++ {
		row := m.Pix[y*m.Stride : y*m.Stride+w*8]
		for x := 0; x < w; x++ {
			p := row[x*8 : x*8+8 : x*8+8]
			r := uint16(p[0])<<8 | uint16(p[1])
			g := uint16(p[2])<<8 | uint16(p[3])
			b := uint16(p[4])<<8 | uint16(p[5])
			a := uint16(p[6])<<8 | uint16(p[7])
			if a == 0 {
				continue
			}
			visible++
			if a != 0xffff {
				translucent++
			}
			wt := float64(a) / 65535
			yv := 0.2126*linear(r) + 0.7152*linear(g) + 0.0722*linear(b)
			yv = math.Max(0, math.Min(1, yv))
			l := LStar(yv)
			sumW += wt
			sumY += wt * yv
			sumY2 += wt * yv * yv
			sumL += wt * l
			sumL2 += wt * l * l
			fr, fg, fb := float64(r)/65535, float64(g)/65535, float64(b)/65535
			sumLuma += wt * (0.2126*fr + 0.7152*fg + 0.0722*fb)
			mx, mn := math.Max(fr, math.Max(fg, fb)), math.Min(fr, math.Min(fg, fb))
			if mx > 0 {
				sumSat += wt * (mx - mn) / mx
			}
			if yv < 0.01 {
				dark += wt
			}
			if yv > 0.9 {
				bright += wt
			}
			hist[min(int(yv*histBins), histBins-1)] += wt
			lhist[min(int(l*histBins), histBins-1)] += wt
		}
	}
	total := float64(w) * float64(h)
	ow, oh := w, h
	num, den := attributes.ReduceAspect(ow, oh)
	mm := attributes.Measurement{
		AlgorithmVersion: MeasureAlgorithmVersion,
		ExifOrientation:  max(1, min(8, o)),
		OrientedWidth:    ow, OrientedHeight: oh,
		AspectNum: num, AspectDen: den,
		AspectRatio:    float64(num) / float64(den),
		Orientation:    attributes.OrientationOf(ow, oh),
		OpaqueFraction: float64(visible) / total,
		Color:          attributes.ColorAssumedSRGB,
	}
	if s.SRGB && !s.HasICC {
		mm.Color = attributes.ColorSRGB
	}
	if translucent == 0 && visible == int64(total) {
		mm.AlphaMode = attributes.AlphaOpaque
		mm.OpaqueFraction = 1
	} else {
		mm.AlphaMode = attributes.AlphaExcluded
	}
	ex := Extra{Method: MeasureAlgorithmVersion, Coverage: 1, SourceFormat: string(s.Format),
		SourceWidth: s.Width, SourceHeight: s.Height, BitDepth: s.BitDepth, ICCPresent: s.HasICC, PNGGamma: s.Gamma,
		HasAlphaChannel: s.AlphaChannel, TranslucentShare: float64(translucent) / total}
	if visible > 0 && sumW > 0 {
		mean := sumY / sumW
		sd := math.Sqrt(math.Max(0, sumY2/sumW-mean*mean))
		bq := &attributes.Brightness{
			Mean: clamp01(mean), StdDev: clamp01(sd),
			P05: quantile(&hist, sumW, 0.05), Median: quantile(&hist, sumW, 0.5), P95: quantile(&hist, sumW, 0.95),
		}
		mm.Brightness = bq
		lm, lmed := sumL/sumW, quantile(&lhist, sumW, 0.5)
		lsd := math.Sqrt(math.Max(0, sumL2/sumW-lm*lm))
		luma, sat := sumLuma/sumW, sumSat/sumW
		ds, bs := dark/sumW, bright/sumW
		ex.LStarMean, ex.LStarMedian, ex.LStarStdDev = round6p(lm), round6p(lmed), round6p(lsd)
		ex.EncodedLuma709, ex.SaturationMean, ex.DarkShare, ex.BrightShare = round6p(luma), round6p(sat), round6p(ds), round6p(bs)
	} else {
		mm.OpaqueFraction = 0
	}
	raw, err := json.Marshal(ex)
	if err != nil {
		return attributes.Measurement{}, err
	}
	mm.Extra = raw
	return mm, nil
}

// quantile returns the weighted q-quantile of a histogram over [0,1] with
// linear interpolation inside the bin.
func quantile(h *[histBins]float64, total, q float64) float64 {
	target := q * total
	acc := 0.0
	for i, v := range h {
		if v == 0 {
			continue
		}
		if acc+v >= target {
			frac := 0.0
			if v > 0 {
				frac = (target - acc) / v
			}
			return clamp01((float64(i) + frac) / histBins)
		}
		acc += v
	}
	return 1
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	return math.Max(0, math.Min(1, v))
}

func round6p(v float64) *float64 {
	r := math.Round(clamp01(v)*1e6) / 1e6
	return &r
}
