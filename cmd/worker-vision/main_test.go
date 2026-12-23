package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

const cfgYAML = `connection:
  name: openrouter
  dialect: openrouter
  target: openrouter
  base_url: https://openrouter.ai/api/v1
  api_key_file: /nonexistent/key
  request_timeout: 120s
vision:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  max_tokens: 768
  temperature: 0.2
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
`

func TestPrintPlanAndProfile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "v.yaml")
	if err := os.WriteFile(p, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	if code := run([]string{"-provider-config", p, "-print-plan"}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	var plan map[string]any
	if err := json.Unmarshal(out.Bytes(), &plan); err != nil {
		t.Fatal(err)
	}
	if plan["model"] != "qwen/qwen4-35b-a3b" || plan["provider"].(map[string]any)["allow_fallbacks"] != false {
		t.Fatalf("%v", plan)
	}
	// Serving without the key file fails at construction (key never printed).
	if code := run([]string{"-provider-config", p, "-check"}, &out, &errb); code != 1 || !strings.Contains(errb.String(), "api_key_file") {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	cfg, err := providers.LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := providers.Build(func() providers.Config { c := cfg; c.Connection.APIKeyFile = ""; return c }()); err == nil ||
		!strings.Contains(err.Error(), "api_key_file is required") {
		t.Fatalf("remote endpoint without api_key_file accepted: %v", err)
	}
	ad, err := providers.BuildPlanOnly(cfg)
	if err != nil {
		t.Fatal(err)
	}
	prof, err := aiwire.VisionProfile(cfg, ad)
	if err != nil || prof.Params == "" || prof.ContractVersion != providers.VisionPromptID {
		t.Fatalf("%+v %v", prof, err)
	}
}
