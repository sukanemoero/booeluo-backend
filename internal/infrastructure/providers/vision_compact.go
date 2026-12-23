package providers

import (
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// VisionCompactV1 bounds the amount of generated v3 detail while retaining
// every required structural field and the existing safety/privacy instructions.
// The wire shape and generous core decoder remain compatible; the compact
// schema is a generation constraint, not another reason to reject a result.
const VisionCompactV1 = "compact-v1"

const (
	compactSubjects           = 4
	compactRelations          = 6
	compactFlatTags           = 16
	compactCaptionRunes       = 240
	compactFacetTags          = 3
	compactSubjectFacetTags   = 2
	compactImpressions        = 2
	compactImpressionTags     = 3
	compactImpressionEvidence = 2
	compactImpressionRunes    = 120
)

func visionCompactPromptID(rating bool) string {
	if rating {
		return "booeluo-vision-v3-content-rating-compact-v1"
	}
	return "booeluo-vision-v3-compact-v1"
}

func visionCompactPrompt(rating bool) string {
	p := visionV3Prompt()
	p = strings.Replace(p, VisionPromptV3ID, visionCompactPromptID(rating), 1)
	p = strings.Replace(p, "at most eight distinguishable", "at most four distinguishable", 1)
	p = strings.Replace(p, "s1 through s8", "s1 through s4", 1)
	p = strings.Replace(p, "one or two factual sentences", "one short factual sentence", 1)
	p = strings.Replace(p, "up to four subjective", "up to two subjective", 1)
	p += " Compact output: caption at most 240 characters, at most 16 flat tags, 3 tags per image-level facet, 2 tags per subject facet, and 6 subject relations. " +
		" Each of at most 2 impressions has at most 3 tags, 2 evidence tags and a 120-character description. Use the shortest accurate tags. " +
		" Do not fill arrays to their limits, repeat descriptions or invent details. Keep all required facet dimensions and use the existing absence/unknown states; mark subject coverage partial if more than four distinguishable subjects are visible. Return compact JSON without extra prose."
	if rating {
		p += " Classify nsfw.rating for library moderation: general, sensitive, questionable, or explicit. " +
			" For questionable or explicit, return one or more supported broad non-graphic category labels from the schema when supported by visible evidence. For general or sensitive return categories: []. If no category can be supported, leave the array empty rather than guessing. " +
			" Use only the moderation vocabulary, not graphic narration; do not infer age, identity, intent, or off-image facts."
	}
	return p
}

// Copy the root v1 field maps before editing them; the nested v2/v3
// structures are freshly allocated by visionV3Schema for each request.
func visionCompactSchema(rating bool) map[string]any {
	schema := visionV3Schema()
	if rating {
		schema = visionContentRatingSchema()
	}
	props := schema["properties"].(map[string]any)
	copyRootField := func(key string) map[string]any {
		field := make(map[string]any)
		for k, v := range props[key].(map[string]any) {
			field[k] = v
		}
		props[key] = field
		return field
	}
	copyRootField("caption")["maxLength"] = compactCaptionRunes
	copyRootField("tags")["maxItems"] = compactFlatTags

	understanding := props["understanding"].(map[string]any)["properties"].(map[string]any)
	facets := understanding["facets"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
	facets["tags"].(map[string]any)["maxItems"] = compactFacetTags
	impressions := understanding["impressions"].(map[string]any)
	impressions["maxItems"] = compactImpressions
	ip := impressions["items"].(map[string]any)["properties"].(map[string]any)
	ip["tags"].(map[string]any)["maxItems"] = compactImpressionTags
	ip["evidence_tags"].(map[string]any)["maxItems"] = compactImpressionEvidence
	ip["description"].(map[string]any)["maxLength"] = compactImpressionRunes

	analysis := props["subject_analysis"].(map[string]any)["properties"].(map[string]any)
	subjects := analysis["subjects"].(map[string]any)
	subjects["maxItems"] = compactSubjects
	sp := subjects["items"].(map[string]any)["properties"].(map[string]any)
	ids := provider.SubjectIDs()[:compactSubjects]
	sp["id"] = enumString(ids)
	sf := sp["facets"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
	sf["tags"].(map[string]any)["maxItems"] = compactSubjectFacetTags
	relations := analysis["relations"].(map[string]any)
	relations["maxItems"] = compactRelations
	rp := relations["items"].(map[string]any)["properties"].(map[string]any)
	rp["from"], rp["to"] = enumString(ids), enumString(ids)
	return schema
}
