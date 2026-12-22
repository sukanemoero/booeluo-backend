package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

// migrateConfig loads a migrate configuration from a temporary file with
// the given providers section (YAML, "" = none), ignoring the process
// environment. It returns the config and its path.
func migrateConfig(t *testing.T, providers string) (*config.Config, string) {
	t.Helper()
	dir := t.TempDir()
	pw := filepath.Join(dir, "pw")
	if err := os.WriteFile(pw, []byte("pw-not-a-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	y := "postgres:\n  host: 127.0.0.1\n  port: 1\n  database: x\n  user: x\n  password_file: " + pw + "\n" + providers
	if err := os.WriteFile(path, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(config.LoadOptions{Role: config.RoleMigrate, Path: path,
		LookupEnv: func(string) (string, bool) { return "", false }})
	if err != nil {
		t.Fatal(err)
	}
	return cfg, path
}

func template(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", "deploy", "config", name))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func providersSection(file, secretsDir string) string {
	return "providers:\n  config_file: " + file + "\n  secrets_dir: " + secretsDir + "\n"
}

// -ai-check validates each shipped template without a database or a key
// and prints only the non-secret summary.
func TestAICheckTemplates(t *testing.T) {
	pinned, err := aiwire.PinnedProfiles()
	if err != nil {
		t.Fatal(err)
	}
	reviewed := map[string]string{}
	for _, p := range pinned {
		reviewed[p.ID] = fmt.Sprintf("%x", p.Fingerprint())
	}
	for name, tc := range map[string]struct {
		connections int
		profiles    int
		space       string
		account     string
		capUSD      string
		plans       map[string]bool
		pinned      int // profiles that must carry a reviewed fingerprint
		forbidden   []string
	}{
		"providers.legacy.example.yaml": {1, 5, "p2-visual-gemini2-1536-v1", "default", "5.00",
			map[string]bool{"p2-semantic-v2": true, "p2-semantic-v3": true, "p2-semantic-v3-refresh": true, "p2-semantic-v4": false, "p2-semantic-v4-refresh": false, "p2-semantic-v5": false, "p2-semantic-v5-refresh": false}, 5,
			[]string{"openrouter.ai", "openrouter_api_key"}},
		"providers.example.yaml": {1, 11, "p2-visual-gemini2-1536-conditional-v2", "default", "5.00",
			map[string]bool{"p2-semantic-v2": true, "p2-semantic-v3": true, "p2-semantic-v3-refresh": true, "p2-semantic-v4": true, "p2-semantic-v4-refresh": true, "p2-semantic-v5": true, "p2-semantic-v5-refresh": true}, 1,
			[]string{"openrouter.ai", "openrouter_api_key"}},
		"providers.mixed.example.yaml": {2, 10, "p2-visual-gemini2-1536-v1", "default", "5.00",
			map[string]bool{"p2-semantic-v2": true, "p2-semantic-v3": true, "p2-semantic-v3-refresh": true, "p2-semantic-v4": true, "p2-semantic-v4-refresh": true, "p2-semantic-v5": true, "p2-semantic-v5-refresh": true}, 3,
			[]string{"openrouter.ai", "openrouter_api_key", "reranker_api_key", "rerank.example.internal"}},
		"providers.selfhosted.example.yaml": {1, 3, "", "local", "1.00",
			map[string]bool{"p2-semantic-v2": false, "p2-semantic-v3": false, "p2-semantic-v3-refresh": true, "p2-semantic-v4": false, "p2-semantic-v4-refresh": false, "p2-semantic-v5": false, "p2-semantic-v5-refresh": false}, 0,
			[]string{"127.0.0.1", "11434"}},
	} {
		t.Run(name, func(t *testing.T) {
			// An empty secrets directory: no key exists, none is needed.
			secretsDir := filepath.Join(t.TempDir(), "ai-secrets")
			file := template(t, name)
			cfg, _ := migrateConfig(t, providersSection(file, secretsDir))
			var out bytes.Buffer
			if err := aiCheck(cfg, &out); err != nil {
				t.Fatal(err)
			}
			var s aiSummary
			dec := json.NewDecoder(bytes.NewReader(out.Bytes()))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&s); err != nil {
				t.Fatalf("output is not the JSON summary: %v\n%s", err, out.String())
			}
			if !s.OK || s.Format != "version 2" {
				t.Errorf("ok %v, format %q", s.OK, s.Format)
			}
			if len(s.Connections) != tc.connections || len(s.Profiles) != tc.profiles {
				t.Fatalf("%d connections, %d profiles: %s", len(s.Connections), len(s.Profiles), out.String())
			}
			for _, c := range s.Connections {
				if c.Name == "" || c.Dialect == "" || c.Target == "" || c.Auth == "" || c.Billing == "" || c.BudgetAccount != tc.account {
					t.Errorf("connection %+v", c)
				}
			}
			gotPinned := 0
			for _, p := range s.Profiles {
				if p.Capability == "" || p.ID == "" || p.Connection == "" || p.Model == "" || len(p.Fingerprint) != 64 {
					t.Errorf("profile %+v", p)
				}
				if fp, ok := reviewed[p.ID]; ok {
					gotPinned++
					if fp != p.Fingerprint {
						t.Errorf("profile %s: fingerprint differs from the reviewed definition", p.ID)
					}
				}
			}
			if gotPinned != tc.pinned {
				t.Errorf("%d reviewed profiles, want %d", gotPinned, tc.pinned)
			}
			switch {
			case tc.space == "" && s.VectorSpace != nil:
				t.Errorf("vector space %+v", s.VectorSpace)
			case tc.space != "" && (s.VectorSpace == nil || s.VectorSpace.ID != tc.space || s.VectorSpace.Dimension != 1536 || s.VectorSpace.Metric == ""):
				t.Errorf("vector space %+v", s.VectorSpace)
			}
			if name == "providers.example.yaml" {
				cat, err := aiCatalog(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if ok, reason := aiwire.PlanAvailability(cfg.Providers, cat, "")("p2-semantic-v6"); !ok {
					t.Fatalf("v6 template unavailable: %s", reason)
				}
				if cat.ContentRating == nil || cat.Vision == nil || cat.Vision.Config.ContentRating || cat.Vision.Config.MaxTokens != 65536 {
					t.Fatal("v6 template did not bind independent rating and the reviewed Vision limit")
				}
			}
			if tc.plans["p2-semantic-v5"] {
				if len(s.RepresentationSpaces) != 5 {
					t.Fatalf("representation spaces: %+v", s.RepresentationSpaces)
				}
				seen := map[string]bool{tc.space: true}
				for _, name := range []string{"semantic", "affective", "subject", "region", "enriched"} {
					sp, ok := s.RepresentationSpaces[name]
					if !ok || !strings.HasPrefix(sp.ID, "rep-"+name+"-") || seen[sp.ID] || sp.Dimension != 1536 || sp.Metric != "cosine" {
						t.Fatalf("representation %s: %+v", name, sp)
					}
					seen[sp.ID] = true
					registered := false
					for _, p := range s.Profiles {
						if p.ID == sp.ID && p.Capability == "embedding" && p.Dimension == sp.Dimension {
							registered = true
						}
					}
					if !registered {
						t.Fatalf("representation %s has no corresponding profile", name)
					}
				}
			} else if len(s.RepresentationSpaces) != 0 {
				t.Errorf("partial/legacy template unexpectedly enables representations: %+v", s.RepresentationSpaces)
			}
			if len(s.Budget) != 1 || s.Budget[0].Account != tc.account || s.Budget[0].CapUSD != tc.capUSD ||
				s.Budget[0].MaxAttempts != 10000 || s.Budget[0].MaxLogicalAttempts != 5 || s.Budget[0].MaxConcurrentPaid != 1 {
				t.Errorf("budget accounts %+v", s.Budget)
			}
			if len(s.Plans) != len(tc.plans) {
				t.Errorf("plans %+v", s.Plans)
			}
			for v, want := range tc.plans {
				if p, ok := s.Plans[v]; !ok || p.Available != want || (p.Reason == "") != want {
					t.Errorf("plan %s = %+v, want available %v", v, p, want)
				}
			}
			// Nothing that locates a key or an endpoint ("api_key" alone is
			// the name of the auth mode, not a key source).
			lower := strings.ToLower(out.String())
			for _, f := range append([]string{"base_url", "api_key_file", "api_key_env", "http://", "https://", "secret", "key_file", "headers", "tls",
				strings.ToLower(secretsDir), strings.ToLower(filepath.Dir(file))}, tc.forbidden...) {
				if strings.Contains(lower, f) {
					t.Errorf("summary contains %q:\n%s", f, out.String())
				}
			}
		})
	}
}

// Exercise partial opt-in against the legacy fixture, not the full v6
// template which already declares a representations block.
func TestAICheckRepresentations(t *testing.T) {
	raw, err := os.ReadFile(template(t, "providers.legacy.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		affective bool
	}{
		{name: "both enabled", affective: true},
		{name: "semantic only", affective: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, "providers.yaml")
			y := fmt.Sprintf("%s\nrepresentations:\n  semantic:\n    enabled: true\n  affective:\n    enabled: %t\n", raw, tc.affective)
			if err := os.WriteFile(file, []byte(y), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, _ := migrateConfig(t, providersSection(file, filepath.Join(dir, "empty-secrets")))
			var out bytes.Buffer
			if err := aiCheck(cfg, &out); err != nil {
				t.Fatal(err)
			}
			var s aiSummary
			dec := json.NewDecoder(bytes.NewReader(out.Bytes()))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&s); err != nil {
				t.Fatal(err)
			}
			want := []string{"semantic"}
			if tc.affective {
				want = append(want, "affective")
			}
			if !s.OK || s.VectorSpace == nil || s.VectorSpace.ID != "p2-visual-gemini2-1536-v1" {
				t.Fatalf("visual space not preserved: %+v", s.VectorSpace)
			}
			if len(s.RepresentationSpaces) != len(want) || len(s.Profiles) != 5+len(want) {
				t.Fatalf("spaces %+v; profiles %d", s.RepresentationSpaces, len(s.Profiles))
			}
			seen := map[string]bool{s.VectorSpace.ID: true}
			for _, name := range want {
				sp, ok := s.RepresentationSpaces[name]
				if !ok || !strings.HasPrefix(sp.ID, "rep-"+name+"-") || seen[sp.ID] || sp.Dimension != s.VectorSpace.Dimension || sp.Metric != s.VectorSpace.Metric {
					t.Fatalf("invalid representation space %s: %+v", name, sp)
				}
				seen[sp.ID] = true
				found := false
				for _, p := range s.Profiles {
					if p.ID == sp.ID {
						found = true
						if p.Capability != "embedding" || p.Connection != "openrouter" || p.Model != "google/gemini-embedding-2" || p.Dimension != sp.Dimension || len(p.Fingerprint) != 64 {
							t.Errorf("invalid representation profile: %+v", p)
						}
					}
				}
				if !found {
					t.Errorf("representation %s lacks a registered profile in summary", name)
				}
			}
			for _, v := range []string{"p2-semantic-v4", "p2-semantic-v4-refresh"} {
				p, ok := s.Plans[v]
				if !ok || p.Available != tc.affective || (p.Reason == "") != tc.affective {
					t.Errorf("plan %s = %+v; want available %t", v, p, tc.affective)
				}
			}
			for _, v := range []string{"p2-semantic-v2", "p2-semantic-v3", "p2-semantic-v3-refresh"} {
				if p, ok := s.Plans[v]; !ok || !p.Available || p.Reason != "" {
					t.Errorf("legacy plan %s = %+v", v, p)
				}
			}
			for _, secret := range []string{"https://", "http://", "openrouter_api_key", "api_key_file", "base_url", dir} {
				if strings.Contains(out.String(), secret) {
					t.Errorf("summary contains private connection detail %q", secret)
				}
			}
		})
	}
}

func TestAICheckDisabledAndInvalid(t *testing.T) {
	for name, section := range map[string]string{
		"no providers section":      "",
		"switched off with a file":  "providers:\n  enabled: false\n  config_file: " + template(t, "providers.example.yaml") + "\n",
		"switched off without file": "providers:\n  enabled: false\n",
	} {
		cfg, _ := migrateConfig(t, section)
		var out bytes.Buffer
		if err := aiCheck(cfg, &out); !errors.Is(err, errAIDisabled) || out.Len() != 0 {
			t.Errorf("%s: err %v, output %q", name, err, out.String())
		}
		if err := budgetCommand(t.Context(), cfg, &out, false, "", "", ""); !errors.Is(err, errAIDisabled) {
			t.Errorf("%s: budget command: %v", name, err)
		}
	}
	if !strings.Contains(errAIDisabled.Error(), "BOOELUO_AI_ENABLED") {
		t.Error("the disabled error must name the deployment switch")
	}

	// An invalid provider file: every problem by its YAML path, no output,
	// and no value that could be a pasted credential.
	dir := t.TempDir()
	bad := filepath.Join(dir, "providers.yaml")
	y := `version: 2
budget:
  accounts:
    default: {cap_usd: "5.00"}
connections:
  main:
    dialect: openrouter
    target: openrouter
    base_url: https://openrouter.ai/api/v1
    auth: pasted-key-not-a-secret
    budget_account: missing
    billing: reported
profiles:
  vision:
    id: test-vision-v1
    connection: nowhere
    model: qwen/qwen4-35b-a3b
`
	if err := os.WriteFile(bad, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _ := migrateConfig(t, providersSection(bad, dir))
	var out bytes.Buffer
	err := aiCheck(cfg, &out)
	if err == nil || out.Len() != 0 {
		t.Fatalf("invalid file accepted: %v %q", err, out.String())
	}
	for _, want := range []string{"connections.main.auth", "connections.main.budget_account", "profiles.vision.connection"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not name %s: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "pasted-key-not-a-secret") {
		t.Errorf("error echoes the auth value: %v", err)
	}

	// A legacy (unversioned) file without the legacy ledger is refused
	// with the way to convert it.
	legacy := filepath.Join(dir, "legacy.yaml")
	if err := os.WriteFile(legacy, []byte("connection:\n  name: openrouter\n  dialect: openrouter\n  target: openrouter\n"+
		"  base_url: https://openrouter.ai/api/v1\n  api_key_file: /nonexistent/key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _ = migrateConfig(t, providersSection(legacy, dir))
	if err := aiCheck(cfg, &out); err == nil || !strings.Contains(err.Error(), "version: 2") {
		t.Errorf("legacy file without the legacy ledger: %v", err)
	}
}

// captureRun runs the command with the process environment cleared of the
// settings that would override the temporary configuration.
func captureRun(t *testing.T, args []string) (code int, stdout, stderr string) {
	t.Helper()
	for _, k := range []string{"BOOELUO_CONFIG", "BOOELUO_PROVIDERS_ENABLED", "BOOELUO_PROVIDERS_CONFIG_FILE", "BOOELUO_PROVIDERS_SECRETS_DIR",
		"BOOELUO_PROVIDERS_LEDGER_SCRIPT", "BOOELUO_PROVIDERS_LEDGER_DIR"} {
		if v, ok := os.LookupEnv(k); ok {
			t.Setenv(k, v) // restores the value after the test
			if err := os.Unsetenv(k); err != nil {
				t.Fatal(err)
			}
		}
	}
	or, ow, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	er, ew, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = ow, ew
	outc, errc := make(chan []byte), make(chan []byte)
	go func() { b, _ := io.ReadAll(or); outc <- b }()
	go func() { b, _ := io.ReadAll(er); errc <- b }()
	code = run(args)
	os.Stdout, os.Stderr = oldOut, oldErr
	_ = ow.Close()
	_ = ew.Close()
	return code, string(<-outc), string(<-errc)
}

func TestRunAICommands(t *testing.T) {
	_, off := migrateConfig(t, "")
	_, on := migrateConfig(t, providersSection(template(t, "providers.example.yaml"), t.TempDir()))

	// -budget-resolve without its companions is a usage error (2), with or
	// without a loadable configuration, and before anything is contacted.
	for name, args := range map[string][]string{
		"resolve alone":            {"-config", on, "-budget-resolve", "res-0123456789abcdef"},
		"resolve without note":     {"-config", on, "-budget-resolve", "res-0123456789abcdef", "-actual-usd", "0.01"},
		"resolve without amount":   {"-config", on, "-budget-resolve", "res-0123456789abcdef", "-note", "provider dashboard"},
		"resolve, missing config":  {"-config", "/nonexistent/booeluo.yaml", "-budget-resolve", "res-0123456789abcdef"},
		"resolve, AI disabled":     {"-config", off, "-budget-resolve", "res-0123456789abcdef", "-note", "x"},
		"ai-check, extra argument": {"-config", on, "-ai-check", "extra"},
	} {
		code, stdout, stderr := captureRun(t, args)
		if code != 2 || stdout != "" {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 2", name, code, stdout, stderr)
		}
		if strings.HasPrefix(name, "resolve") && !strings.Contains(stderr, "-budget-resolve requires -actual-usd and -note") {
			t.Errorf("%s: stderr %q", name, stderr)
		}
	}

	// -ai-check prints the summary and exits 0 without a database (the
	// configured PostgreSQL endpoint is not reachable).
	code, stdout, stderr := captureRun(t, []string{"-config", on, "-ai-check"})
	var s aiSummary
	if code != 0 || json.Unmarshal([]byte(stdout), &s) != nil || !s.OK || len(s.Profiles) != 11 || !s.Plans["p2-semantic-v5"].Available {
		t.Fatalf("-ai-check: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	// With AI disabled every AI command fails (1) with the disabled
	// error, again without a database.
	for name, args := range map[string][]string{
		"ai-check":          {"-config", off, "-ai-check"},
		"budget-status":     {"-config", off, "-budget-status"},
		"budget-unresolved": {"-config", off, "-budget-unresolved"},
		"budget-resolve":    {"-config", off, "-budget-resolve", "res-0123456789abcdef", "-actual-usd", "0", "-note", "never ran"},
	} {
		code, stdout, stderr := captureRun(t, args)
		if code != 1 || stdout != "" || !strings.Contains(stderr, "AI is disabled") {
			t.Errorf("%s with AI disabled: exit %d, stdout %q, stderr %q", name, code, stdout, stderr)
		}
	}
}
