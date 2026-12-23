package aiwire

import (
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
)

// RepresentationBinding reuses the complete embedding binding. Name is
// a builder registry key, not an arbitrary model-produced selector.
type RepresentationBinding struct {
	Name string
	EmbeddingBinding
}

func bindRepresentation(b providers.RepresentationProfile, c *Conn) (RepresentationBinding, error) {
	return bindRepresentationWithPreprocessing(b, c, false)
}

func bindRepresentationWithPreprocessing(b providers.RepresentationProfile, c *Conn, conditional bool) (RepresentationBinding, error) {
	version, err := embedding.RepresentationVersion(b.Name)
	if err != nil {
		return RepresentationBinding{}, err
	}
	ad, err := providers.NewEmbeddings(c.Client, b.Config)
	if err != nil {
		return RepresentationBinding{}, err
	}
	params := ad.Params()
	params["representation"] = version
	modality := "text"
	scopes := []vectors.InputScope{vectors.ScopeText}
	switch b.Name {
	case "region":
		modality = "image"
		scopes = append(scopes, vectors.ScopeRegion)
	case "enriched":
		modality = "mixed"
		scopes = append(scopes, vectors.ScopeEnriched)
	}
	params["modality"] = modality
	if modality != "text" {
		params["max_image_bytes"] = ad.Config().MaxImageBytes
	}
	// Full routing policy is identity for new profiles; never change the
	// reviewed existing adapter's parameters/fingerprint.
	routing, err := representationRoutingParams(b.Config.Routing)
	if err != nil {
		return RepresentationBinding{}, err
	}
	params["routing_policy"] = routing
	preprocessing := version
	if conditional {
		switch b.Name {
		case "region":
			preprocessing += "+" + content.RegionConditionalProfile
		case "enriched":
			preprocessing += "+" + content.WholeConditionalProfile
		}
	}
	pr, err := newProfile("rep-template", jobs.CapabilityEmbedding, c.Spec, b.Config.Model, b.Config.Dimensions, preprocessing, embeddingContract(c.Spec.Dialect), params)
	if err != nil {
		return RepresentationBinding{}, err
	}
	fp := pr.Fingerprint()
	// The space id changes with the effective profile, including builder
	// version, connection, model, dimension and input role. No mutable alias.
	id := "rep-" + b.Name + "-" + hex.EncodeToString(fp[:20])
	pr.ID = id
	if err := pr.Validate(); err != nil {
		return RepresentationBinding{}, err
	}
	sp := vectors.Space{ID: id, Dimension: pr.Dimension, Metric: vectors.Cosine, Normalization: vectors.NormNone, Description: fmt.Sprintf("%s %s documents and text queries (%s)", b.Name, modality, version)}
	m := vectors.Member{SpaceID: id, ProfileID: pr.ID, Role: vectors.RoleBoth, Scopes: scopes}
	if err := sp.Validate(); err != nil {
		return RepresentationBinding{}, err
	}
	if err := m.Validate(); err != nil {
		return RepresentationBinding{}, err
	}
	return RepresentationBinding{Name: b.Name, EmbeddingBinding: EmbeddingBinding{Binding{pr, c}, ad, ad.Config(), sp, m}}, nil
}

// representationRoutingParams preserves Routing's JSON contract, including
// omitted optional fields and explicit false values, but uses a map so
// CanonicalParams sorts nested keys as well as the outer profile keys.
// Keep this conversion local: reviewed legacy profiles must not change.
func representationRoutingParams(r providers.Routing) (map[string]any, error) {
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("aiwire: representation routing params: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("aiwire: representation routing params: %w", err)
	}
	return out, nil
}
