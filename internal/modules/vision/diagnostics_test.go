package vision

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestVisionResponseDiagnostics(t *testing.T) {
	var b bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&b, nil))
	p := jobs.Profile{ID: "fixture", Params: `{"max_tokens":8192}`}
	info := provider.CallInfo{HTTPStatus: 200, FinishReason: "length", RequestID: "must-not-log", Usage: provider.Usage{CompletionTokens: 8192, PromptTokens: 1200}}
	logVisionResponse(log, p, info)
	var out map[string]any
	if err := json.Unmarshal(b.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["finish_reason"] != "length" || out["max_tokens"] != float64(8192) || out["completion_tokens"] != float64(8192) || out["prompt_tokens"] != float64(1200) || out["reasoning_tokens"] != nil || bytes.Contains(b.Bytes(), []byte("must-not-log")) {
		t.Fatalf("unexpected diagnostics: %s", b.String())
	}
	b.Reset()
	info.FinishReason = "untrusted upstream text"
	logVisionResponse(log, p, info)
	if bytes.Contains(b.Bytes(), []byte(info.FinishReason)) {
		t.Fatal("logged arbitrary provider finish reason")
	}
}
