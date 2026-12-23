package providers

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Routing is the OpenRouter provider routing policy of one capability.
// Fallbacks are always disabled; there is no field to enable them.
type Routing struct {
	// Only is the allowlist of upstream provider slugs (required for the
	// openrouter dialect: unrestricted routing is never used).
	Only []string `yaml:"only" json:"only"`
	// RequireParameters restricts to upstreams supporting every sent
	// parameter (nil: omitted).
	RequireParameters *bool `yaml:"require_parameters" json:"require_parameters,omitempty"`
	// DataCollection is "deny" or "" (omitted).
	DataCollection string `yaml:"data_collection" json:"data_collection,omitempty"`
	// ZDR restricts to zero-data-retention endpoints (nil: omitted).
	ZDR *bool `yaml:"zdr" json:"zdr,omitempty"`
}

var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,3}$`)

// validate checks the routing for a dialect.
func (r Routing) validate(d Dialect) error {
	if d != DialectOpenRouter {
		if len(r.Only) > 0 || r.RequireParameters != nil || r.DataCollection != "" || r.ZDR != nil {
			return errors.New("routing restrictions need the openrouter dialect; this dialect cannot enforce them")
		}
		return nil
	}
	if len(r.Only) == 0 || len(r.Only) > 4 {
		return errors.New("routing.only must list 1..4 approved upstreams (unrestricted routing is not allowed)")
	}
	seen := map[string]bool{}
	for _, s := range r.Only {
		if !slugRe.MatchString(s) || seen[s] {
			return fmt.Errorf("routing.only slug %q is invalid or duplicated", s)
		}
		seen[s] = true
	}
	if r.DataCollection != "" && r.DataCollection != "deny" {
		return errors.New(`routing.data_collection must be "deny" or empty`)
	}
	return nil
}

// body is the provider object sent by the openrouter dialect.
func (r Routing) body() map[string]any {
	m := map[string]any{"only": append([]string(nil), r.Only...), "allow_fallbacks": false}
	if r.RequireParameters != nil {
		m["require_parameters"] = *r.RequireParameters
	}
	if r.DataCollection != "" {
		m["data_collection"] = r.DataCollection
	}
	if r.ZDR != nil {
		m["zdr"] = *r.ZDR
	}
	return m
}

// Upstream is the requested upstream label for records ("" when not
// restricted).
func (r Routing) Upstream() string { return strings.Join(r.Only, ",") }

// Prices is a price snapshot in USD per million units (decimal strings).
type Prices struct {
	PromptPerM     string `yaml:"prompt_per_m" json:"prompt_per_m,omitempty"`
	CompletionPerM string `yaml:"completion_per_m" json:"completion_per_m,omitempty"`
	ImagePerM      string `yaml:"image_per_m" json:"image_per_m,omitempty"`
	// RequestUSD is a flat price per request (not per million).
	RequestUSD string `yaml:"request_usd" json:"request_usd,omitempty"`
	// Snapshot names when/where the prices were fetched.
	Snapshot string `yaml:"snapshot" json:"snapshot,omitempty"`
}

func (p Prices) validate() error {
	for _, v := range []string{p.PromptPerM, p.CompletionPerM, p.ImagePerM, p.RequestUSD} {
		if v == "" {
			continue
		}
		if _, err := NormalizeUSD(v); err != nil {
			return errors.New("prices must be non-negative decimals")
		}
	}
	return nil
}

func rat(s string) *big.Rat {
	if s == "" {
		return new(big.Rat)
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return new(big.Rat)
	}
	return r
}

// cost returns tokens * perM / 1e6.
func cost(tokens int64, perM string) *big.Rat {
	r := new(big.Rat).Mul(big.NewRat(tokens, 1), rat(perM))
	return r.Quo(r, big.NewRat(1_000_000, 1))
}

func usd(r *big.Rat) string {
	s, _ := NormalizeUSD(r.FloatString(9))
	return s
}

// dataURL encodes a verified image as a data URL (never a fetchable URL).
func dataURL(im provider.Image) string {
	return "data:" + im.MediaType + ";base64," + base64.StdEncoding.EncodeToString(im.Data)
}

// imageGuard validates an image for transfer.
func imageGuard(im provider.Image, maxLongSide, maxBytes int) error {
	if err := im.Validate(maxLongSide, maxBytes); err != nil {
		return invalidInput("image_not_transferable", "image does not satisfy the transfer bounds", err)
	}
	return nil
}
