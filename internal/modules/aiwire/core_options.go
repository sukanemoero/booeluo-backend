package aiwire

import (
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

var coreRouteSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,3}$`)

// Interpret routing as a restrictive policy, not a free-form request body.
func coreRouting(settings map[string]any) (providers.Routing, error) {
	var r providers.Routing
	raw, exists := settings["routing"]
	if !exists {
		return r, nil
	}
	fields, ok := raw.(map[string]any)
	if !ok {
		return r, errors.New("aiwire: routing must be an object")
	}
	for field, value := range fields {
		switch field {
		case "only":
			list, ok := value.([]any)
			if !ok || len(list) < 1 || len(list) > 4 {
				return r, errors.New("aiwire: routing.only must contain 1..4 slugs")
			}
			for _, item := range list {
				slug, ok := item.(string)
				if !ok || !coreRouteSlug.MatchString(slug) || slices.Contains(r.Only, slug) {
					return r, errors.New("aiwire: invalid or duplicate routing slug")
				}
				r.Only = append(r.Only, slug)
			}
		case "require_parameters", "zdr":
			flag, ok := value.(bool)
			if !ok {
				return r, errors.New("aiwire: routing flag must be boolean")
			}
			if field == "zdr" {
				r.ZDR = &flag
			} else {
				r.RequireParameters = &flag
			}
		case "data_collection":
			if value != "deny" {
				return r, errors.New("aiwire: routing.data_collection must be deny")
			}
			r.DataCollection = "deny"
		default:
			return r, errors.New("aiwire: unsupported routing field")
		}
	}
	return r, nil
}

func narrowRouting(base providers.Routing, override providers.Routing) (providers.Routing, error) {
	if len(override.Only) > 0 {
		for _, slug := range override.Only {
			if len(base.Only) > 0 && !slices.Contains(base.Only, slug) {
				return base, errors.New("aiwire: model routing exceeds connection allowlist")
			}
		}
		base.Only = override.Only
	}
	for _, flags := range []struct {
		dst **bool
		src *bool
	}{{&base.ZDR, override.ZDR}, {&base.RequireParameters, override.RequireParameters}} {
		if flags.src != nil {
			if *flags.dst != nil && **flags.dst && !*flags.src {
				return base, errors.New("aiwire: model routing weakens connection policy")
			}
			*flags.dst = flags.src
		}
	}
	if override.DataCollection != "" {
		base.DataCollection = override.DataCollection
	}
	return base, nil
}

func resolveCoreRouting(connection, model, bindingRouting map[string]any, dialect providers.Dialect) (providers.Routing, error) {
	base, err := coreRouting(connection)
	if err != nil {
		return base, err
	}
	override, err := coreRouting(model)
	if err != nil {
		return base, err
	}
	if connection["zero_data_retention"] == true {
		yes := true
		base.ZDR = &yes
	}
	base, err = narrowRouting(base, override)
	if err != nil {
		return base, err
	}
	if len(bindingRouting) > 0 {
		roleOverride, err := coreRouting(map[string]any{"routing": bindingRouting})
		if err != nil {
			return base, err
		}
		base, err = narrowRouting(base, roleOverride)
		if err != nil {
			return base, err
		}
	}
	if dialect == providers.DialectOpenRouter {
		if len(base.Only) == 0 {
			return base, errors.New("aiwire: OpenRouter requires explicit approved routing.only")
		}
	} else if len(base.Only) > 0 || base.ZDR != nil || base.RequireParameters != nil || base.DataCollection != "" {
		return base, fmt.Errorf("aiwire: dialect %s cannot enforce OpenRouter routing policy", dialect)
	}
	return base, nil
}

// Translate public Registry capabilities into the existing request classes.
// Explicit empty lists stay empty. Missing declarations retain legacy defaults;
// model modality declarations further restrict embedding request classes.
func coreRequestCapabilities(connection, model map[string]any) []providers.Capability {
	all := []providers.Capability{providers.CapVision, providers.CapEmbeddingText, providers.CapEmbeddingImage, providers.CapEmbeddingMixed, providers.CapRerankText}
	translate := func(settings map[string]any, isModel bool) []providers.Capability {
		raw, exists := settings["capabilities"]
		if !exists {
			return all
		}
		out := make([]providers.Capability, 0)
		add := func(cap providers.Capability) {
			if !slices.Contains(out, cap) {
				out = append(out, cap)
			}
		}
		list, _ := raw.([]any)
		text, image := true, !isModel
		if modes, ok := settings["modalities"].([]any); ok {
			text, image = slices.Contains(modes, any("text")), slices.Contains(modes, any("image"))
		}
		for _, item := range list {
			switch item {
			case "vision", "content_rating", "regions":
				add(providers.CapVision)
			case "embeddings", "embedding":
				if text {
					add(providers.CapEmbeddingText)
				}
				if image {
					add(providers.CapEmbeddingImage)
				}
				if text && image {
					add(providers.CapEmbeddingMixed)
				}
			case "embedding.text":
				add(providers.CapEmbeddingText)
			case "embedding.image":
				add(providers.CapEmbeddingImage)
			case "embedding.mixed":
				add(providers.CapEmbeddingMixed)
			case "rerank", "rerank.text":
				add(providers.CapRerankText)
			}
		}
		return out
	}
	allowed := translate(connection, false)
	modelCaps := translate(model, true)
	out := make([]providers.Capability, 0)
	for _, cap := range modelCaps {
		if slices.Contains(allowed, cap) {
			out = append(out, cap)
		}
	}
	return out
}
