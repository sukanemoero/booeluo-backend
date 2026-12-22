package providers

import (
	"errors"
	"fmt"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// ProviderDefaults fills missing selections only. Existing explicit profile
// ids, parameters, security and budget definitions remain authoritative.
type ProviderDefaults struct {
	Connection string `yaml:"connection"`
	Vision     struct {
		Model string `yaml:"model"`
	} `yaml:"vision"`
	Embedding struct {
		Model      string `yaml:"model"`
		Dimensions int    `yaml:"dimensions"`
	} `yaml:"embedding"`
	Rerank struct {
		Model string `yaml:"model"`
	} `yaml:"rerank"`
}

// RepresentationOptions inherit the resolved visual embedding configuration.
// A changed model/connection must supply its own routing and price policy;
// a nil override means inherit, not an empty or zero override.
type RepresentationOptions struct {
	Enabled   bool                   `yaml:"enabled"`
	Embedding RepresentationOverride `yaml:"embedding"`
}
type RepresentationOverride struct {
	Connection string   `yaml:"connection"`
	Model      string   `yaml:"model"`
	Dimensions *int     `yaml:"dimensions"`
	InputType  *string  `yaml:"input_type"`
	Routing    *Routing `yaml:"routing"`
	Prices     *Prices  `yaml:"prices"`
}

// RepresentationProfile is the resolved text-document configuration, not a
// second provider. Its immutable job profile/space are derived by aiwire.
type RepresentationProfile struct {
	Name       string
	Connection string
	Config     EmbeddingConfig
}

// RepresentationNames is the bounded registry of implemented builders.
func RepresentationNames() []string {
	return []string{"semantic", "affective", "subject", "region", "enriched"}
}

func applyProviderDefaults(p *Profiles, d ProviderDefaults) {
	fill := func(dst *string, value string) {
		if *dst == "" {
			*dst = value
		}
	}
	if p.Vision != nil {
		fill(&p.Vision.Connection, d.Connection)
		fill(&p.Vision.Model, d.Vision.Model)
	}
	if p.Embedding != nil {
		fill(&p.Embedding.Connection, d.Connection)
		fill(&p.Embedding.Model, d.Embedding.Model)
		if p.Embedding.Dimensions == 0 {
			p.Embedding.Dimensions = d.Embedding.Dimensions
		}
	}
	if p.Regions != nil {
		fill(&p.Regions.Connection, d.Connection)
		fill(&p.Regions.Model, d.Vision.Model)
	}
	if p.Compare != nil {
		fill(&p.Compare.Connection, d.Connection)
		fill(&p.Compare.Model, d.Vision.Model)
	}
	if p.Rerank != nil {
		fill(&p.Rerank.Connection, d.Connection)
		fill(&p.Rerank.Model, d.Rerank.Model)
	}
}

func resolveRepresentations(p Profiles, opts map[string]RepresentationOptions) ([]RepresentationProfile, error) {
	for name := range opts {
		if !slices.Contains(RepresentationNames(), name) {
			return nil, errors.New("representations: unknown builder (supported: semantic, affective, subject, region, enriched)")
		}
	}
	var out []RepresentationProfile
	for _, name := range RepresentationNames() {
		o := opts[name]
		if !o.Enabled {
			continue
		}
		if p.Embedding == nil {
			return nil, fmt.Errorf("representations.%s: profiles.embedding is required as the default", name)
		}
		c := p.Embedding.EmbeddingConfig
		conn := p.Embedding.Connection
		x := o.Embedding
		changed := (x.Connection != "" && x.Connection != conn) || (x.Model != "" && x.Model != c.Model)
		if changed && (x.Routing == nil || x.Prices == nil) {
			return nil, fmt.Errorf("representations.%s: a different model or connection requires explicit routing and prices", name)
		}
		if x.Connection != "" {
			conn = x.Connection
		}
		if x.Model != "" {
			c.Model = x.Model
		}
		if x.Dimensions != nil {
			c.Dimensions = *x.Dimensions
		}
		if x.InputType != nil {
			c.InputType = *x.InputType
		}
		if x.Routing != nil {
			// An override on the same connection may not weaken privacy.
			if conn == p.Embedding.Connection && (c.Routing.DataCollection == "deny" && x.Routing.DataCollection != "deny" ||
				c.Routing.ZDR != nil && *c.Routing.ZDR && (x.Routing.ZDR == nil || !*x.Routing.ZDR)) {
				return nil, fmt.Errorf("representations.%s: override weakens inherited privacy routing", name)
			}
			c.Routing = *x.Routing
		}
		if x.Prices != nil {
			c.Prices = *x.Prices
		}
		if c.Dimensions < 1 || c.Dimensions > jobs.MaxVectorDimension {
			return nil, fmt.Errorf("representations.%s: dimensions must be 1..%d", name, jobs.MaxVectorDimension)
		}
		out = append(out, RepresentationProfile{Name: name, Connection: conn, Config: c})
	}
	return out, nil
}

func (r *Registry) representationProblems(connOK map[string]bool) []error {
	var errs []error
	for _, b := range r.Representations {
		c, ok := r.Connection(b.Connection)
		if !ok || !connOK[b.Connection] {
			errs = append(errs, fmt.Errorf("representations.%s: connection is missing or invalid", b.Name))
			continue
		}
		if !c.Supports(CapEmbeddingText) {
			errs = append(errs, fmt.Errorf("representations.%s: connection must declare embedding.text", b.Name))
			continue
		}
		if b.Name == "region" && !c.Supports(CapEmbeddingImage) || b.Name == "enriched" && !c.Supports(CapEmbeddingMixed) {
			errs = append(errs, fmt.Errorf("representations.%s: connection lacks the required image or mixed capability", b.Name))
			continue
		}
		if c.Billing != BillingFree && (b.Name == "region" || b.Name == "enriched") && b.Config.Prices.ImagePerM == "" {
			errs = append(errs, fmt.Errorf("representations.%s: paid image input requires prices.image_per_m", b.Name))
			continue
		}
		if _, err := NewEmbeddings(validationClient(c.Connection), b.Config); err != nil {
			errs = append(errs, fmt.Errorf("representations.%s: %w", b.Name, err))
			continue
		}
		// A text-only representation requires a text price on estimated or
		// reported paid accounts (zero must be an explicit free billing mode).
		if c.Billing != BillingFree && b.Config.Prices.PromptPerM == "" {
			errs = append(errs, fmt.Errorf("representations.%s: paid text embedding requires prices.prompt_per_m", b.Name))
		}
	}
	return errs
}
