package imagebox

import (
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

// LimitsFromConfig maps the security section's content limits.
func LimitsFromConfig(s config.SecurityConfig) imaging.Limits {
	l := imaging.DefaultLimits()
	l.MaxBytes, l.MaxPixels, l.MaxDimension, l.MaxFrames, l.MaxMetadataBytes = s.MaxBytes, s.MaxPixels, s.MaxDimension, s.MaxFrames, s.MaxMetadataBytes
	return l
}

// OptionsFromConfig maps security.decoder and the content limits to Runner
// options (the current executable is re-executed).
func OptionsFromConfig(s config.SecurityConfig) Options {
	o := DefaultOptions()
	o.Image = LimitsFromConfig(s)
	o.Timeout = s.Decoder.Timeout
	o.MemoryBytes = s.Decoder.MemoryBytes
	o.CPUSeconds = uint64(max(1, s.Decoder.CPUSeconds))
	o.Concurrency = s.Decoder.Concurrency
	o.Isolation = IsolationMode(s.Decoder.Isolation)
	if o.Timeout <= 0 {
		o.Timeout = 30 * time.Second
	}
	return o
}
