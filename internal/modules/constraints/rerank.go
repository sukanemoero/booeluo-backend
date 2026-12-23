package constraints

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

// RerankSupplement keeps local subjects separate; it does not let a model
// rewrite a required predicate. The caller must independently authorize
// any external transfer. Use bounded, labeled facts, not identities.
func RerankSupplement(m knowledge.AdaptiveEvidence, refs []string) (string, error) {
	if m.SnapshotID == "" {
		return "", nil
	}
	var compact bytes.Buffer
	if e := json.Compact(&compact, m.Content); e != nil {
		return "", e
	}
	var c semantic.Content
	if e := json.Unmarshal(compact.Bytes(), &c); e != nil {
		return "", e
	}
	rejected := map[string]bool{}
	for _, t := range c.Suppressed {
		if t.State == semantic.StateRejectedByHuman {
			rejected[t.Tag] = true
		}
	}
	var lines []string
	if len(refs) > 0 {
		sources, e := provider.SubjectSources(compact.Bytes())
		if e != nil {
			return "", e
		}
		for _, source := range sources {
			for _, s := range source.Analysis.Subjects {
				if !slices.Contains(refs, provider.SubjectRef(source.ObservationID, s.ID)) {
					continue
				}
				var attrs []string
				for _, f := range s.Facets {
					if f.State != "present" {
						continue
					}
					for _, tag := range f.Tags {
						if !rejected[tag] {
							attrs = append(attrs, f.Dimension+": "+tag)
						}
					}
				}
				lines = append(lines, "Unverified matching "+s.Kind+": "+strings.Join(attrs, ", "))
			}
		}
	}
	// Impressions remain subjective and unverified. Use only bounded tags
	// backed by non-rejected evidence, never free-form prompt-like prose.
	for _, obs := range c.Classifications {
		if obs.SourceKind != "model" {
			continue
		}
		var cl provider.Classification
		if json.Unmarshal(obs.Value, &cl) != nil || cl.Understanding == nil {
			continue
		}
		u, e := provider.NormalizeUnderstanding(*cl.Understanding)
		if e != nil {
			continue
		}
		for _, imp := range u.Impressions {
			safe := len(imp.EvidenceTags) > 0
			for _, tag := range imp.EvidenceTags {
				if rejected[tag] {
					safe = false
				}
			}
			if !safe {
				continue
			}
			var tags []string
			for _, tag := range imp.Tags {
				if !rejected[tag] {
					tags = append(tags, tag)
				}
			}
			if len(tags) > 0 {
				lines = append(lines, "Unverified impression: "+strings.Join(tags, ", "))
			}
		}
	}
	out := strings.Join(lines, "\n")
	if len(out) > 1200 {
		out = strings.ToValidUTF8(out[:1200], "")
	}
	return out, nil
}
