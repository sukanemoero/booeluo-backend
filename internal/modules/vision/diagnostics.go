package vision

import (
	"encoding/json"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Log only bounded operational metadata from the actual provider response,
// including invalid/truncated completions. Missing token counts are omitted,
// not treated as reported zeros. This is not a success or billing decision.
func logVisionResponse(log *slog.Logger, p jobs.Profile, info provider.CallInfo) {
	if info.HTTPStatus == 0 && info.FinishReason == "" {
		return
	}
	attrs := []any{"profile_id", p.ID, "http_status", info.HTTPStatus}
	switch info.FinishReason {
	case "stop", "length", "content_filter", "tool_calls", "error":
		attrs = append(attrs, "finish_reason", info.FinishReason)
	case "":
	default:
		attrs = append(attrs, "finish_reason", "other")
	}
	var params struct {
		MaxTokens int `json:"max_tokens"`
	}
	if json.Unmarshal([]byte(p.Params), &params) == nil && params.MaxTokens > 0 {
		attrs = append(attrs, "max_tokens", params.MaxTokens)
	}
	for _, token := range []struct {
		name  string
		count int64
	}{
		{"prompt_tokens", info.Usage.PromptTokens},
		{"completion_tokens", info.Usage.CompletionTokens},
		{"reasoning_tokens", info.Usage.ReasoningTokens},
		{"total_tokens", info.Usage.TotalTokens},
	} {
		if token.count > 0 {
			attrs = append(attrs, token.name, token.count)
		}
	}
	if info.Duration > 0 {
		attrs = append(attrs, "duration_ms", info.Duration.Milliseconds())
	}
	log.Info("vision response diagnostics", attrs...)
}
