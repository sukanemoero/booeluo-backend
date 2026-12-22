package providers

import "github.com/sukanemoero/booeluo-backend/internal/core/contentrating"

const visionContentRatingPromptID = "booeluo-vision-v3-content-rating-v1"

func visionContentRatingPrompt() string {
	return visionV3Prompt() + " Additional contract " + visionContentRatingPromptID + ": classify content for a media library using nsfw.rating, one of general (ordinary), sensitive (mildly sensitive), questionable (strongly suggestive or nudity), explicit (explicit adult content). Return only the broad non-graphic moderation categories listed in the schema, only for questionable or explicit; for general or sensitive categories must be empty. Do not infer age, identity, intent, or off-image facts. No graphic narration; use the moderation categories rather than descriptive sexual text."
}

func visionContentRatingSchema() map[string]any {
	schema := visionV3Schema()
	schema["properties"].(map[string]any)["nsfw"] = strictObject([]string{"rating", "categories"}, map[string]any{
		"rating":     enumString([]string{"general", "sensitive", "questionable", "explicit"}),
		"categories": map[string]any{"type": "array", "maxItems": len(contentrating.Categories()), "items": enumString(contentrating.Categories())},
	})
	schema["required"] = append(append([]string{}, schema["required"].([]string)...), "nsfw")
	return schema
}
