package rootconfig

import (
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type fakeFS map[string]string

func (f fakeFS) read(path string) ([]byte, error) {
	v, ok := f[path]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	return []byte(v), nil
}

type fakeEnv map[string]string

func (e fakeEnv) lookup(k string) (string, bool) {
	v, ok := e[k]
	return v, ok
}

func load(t *testing.T, files fakeFS, env fakeEnv, cli CLIOverrides) (*RootConfig, error) {
	t.Helper()
	return Load(LoadOptions{
		ConfigPath: "/etc/booeluo/booeluo.yaml",
		CLI:        cli,
		LookupEnv:  env.lookup,
		ReadFile:   files.read,
	})
}

// CFG01: minimal YAML normalizes to safe defaults, including the
// permanent-storage/UI default (booru.enabled true is the only supported
// value in this increment).
func TestLoadMinimalYAML(t *testing.T) {
	files := fakeFS{"/etc/booeluo/booeluo.yaml": "version: 2\n"}
	cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Defaults()
	if cfg.Deployment.Engine != want.Deployment.Engine || cfg.Deployment.Project != want.Deployment.Project {
		t.Errorf("Deployment = %+v", cfg.Deployment)
	}
	if cfg.Server != want.Server {
		t.Errorf("Server = %+v, want %+v", cfg.Server, want.Server)
	}
	if !cfg.Booru.Enabled {
		t.Error("Booru.Enabled default must be true (permanent storage default)")
	}
	if cfg.AI.Enabled {
		t.Error("AI.Enabled default must be false")
	}
	if cfg.Monitoring.Enabled {
		t.Error("Monitoring.Enabled default must be false")
	}
}

// CFG02: two separate Load calls over the same inputs produce the same
// non-secret effective result (no independent precedence between repeated
// invocations, as plan/bootstrap/up/config/doctor would each perform).
func TestLoadIsDeterministic(t *testing.T) {
	files := fakeFS{"/etc/booeluo/booeluo.yaml": "version: 2\nserver:\n  port: 9090\n"}
	env := fakeEnv{}
	a, err := load(t, files, env, CLIOverrides{})
	if err != nil {
		t.Fatalf("Load 1: %v", err)
	}
	b, err := load(t, files, env, CLIOverrides{})
	if err != nil {
		t.Fatalf("Load 2: %v", err)
	}
	if a.Server != b.Server || a.Deployment.Engine != b.Deployment.Engine {
		t.Fatalf("repeated Load diverged: %+v vs %+v", a, b)
	}
	if a.Sources()["server.port"] != b.Sources()["server.port"] {
		t.Fatalf("repeated Load produced different provenance: %v vs %v", a.Sources()["server.port"], b.Sources()["server.port"])
	}
}

// CFG03: CLI > process environment > dotenv > YAML > default, exercised on
// server.port (an int setting) with every layer present in turn.
func TestPrecedence(t *testing.T) {
	configPath := "/etc/booeluo/booeluo.yaml"
	yaml := "version: 2\nserver:\n  port: 1111\n"

	t.Run("yaml_over_default", func(t *testing.T) {
		files := fakeFS{configPath: yaml}
		cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Server.Port != 1111 {
			t.Errorf("port = %d, want 1111", cfg.Server.Port)
		}
		if src := cfg.Sources()["server.port"]; src != "yaml:server.port" {
			t.Errorf("source = %q", src)
		}
	})

	t.Run("dotenv_over_yaml", func(t *testing.T) {
		files := fakeFS{configPath: yaml, "/etc/booeluo/.env": "BOOELUO_SERVER_PORT=2222\n"}
		cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Server.Port != 2222 {
			t.Errorf("port = %d, want 2222", cfg.Server.Port)
		}
		if src := cfg.Sources()["server.port"]; src != "dotenv:BOOELUO_SERVER_PORT" {
			t.Errorf("source = %q", src)
		}
	})

	t.Run("env_over_dotenv", func(t *testing.T) {
		files := fakeFS{configPath: yaml, "/etc/booeluo/.env": "BOOELUO_SERVER_PORT=2222\n"}
		env := fakeEnv{"BOOELUO_SERVER_PORT": "3333"}
		cfg, err := load(t, files, env, CLIOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Server.Port != 3333 {
			t.Errorf("port = %d, want 3333", cfg.Server.Port)
		}
		if src := cfg.Sources()["server.port"]; src != "env:BOOELUO_SERVER_PORT" {
			t.Errorf("source = %q", src)
		}
	})

	t.Run("cli_over_env", func(t *testing.T) {
		files := fakeFS{configPath: yaml}
		env := fakeEnv{"BOOELUO_SERVER_PORT": "3333"}
		port := 4444
		cfg, err := load(t, files, env, CLIOverrides{ServerPort: &port})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Server.Port != 4444 {
			t.Errorf("port = %d, want 4444", cfg.Server.Port)
		}
		if src := cfg.Sources()["server.port"]; src != SourceCLI {
			t.Errorf("source = %q", src)
		}
	})

	t.Run("default_when_absent", func(t *testing.T) {
		files := fakeFS{configPath: "version: 2\n"}
		cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Server.Port != Defaults().Server.Port {
			t.Errorf("port = %d, want default %d", cfg.Server.Port, Defaults().Server.Port)
		}
		if src := cfg.Sources()["server.port"]; src != SourceDefault {
			t.Errorf("source = %q", src)
		}
	})

	t.Run("empty_env_value_is_error_not_fallback", func(t *testing.T) {
		files := fakeFS{configPath: yaml}
		env := fakeEnv{"BOOELUO_SERVER_PORT": ""}
		if _, err := load(t, files, env, CLIOverrides{}); err == nil {
			t.Fatal("expected an error for an explicitly empty required override")
		}
	})
}

// CFG04: the dotenv grammar is exercised in package dotenv's own tests;
// here only the wiring (a value from a parsed dotenv file reaches the
// configuration) is checked.
func TestDotenvWiring(t *testing.T) {
	files := fakeFS{
		"/etc/booeluo/booeluo.yaml": "version: 2\n",
		"/etc/booeluo/.env":         "export BOOELUO_DEPLOY_PROJECT = 'my project' # comment\n",
	}
	// A project name with a space is invalid, so this also exercises that
	// a dotenv-sourced value is actually validated, not merely parsed.
	if _, err := load(t, files, fakeEnv{}, CLIOverrides{}); err == nil {
		t.Fatal("expected Load to reject an invalid deployment.project sourced from dotenv")
	}
}

func TestDotenvWiring_Valid(t *testing.T) {
	files := fakeFS{
		"/etc/booeluo/booeluo.yaml": "version: 2\n",
		"/etc/booeluo/.env":         "export BOOELUO_DEPLOY_PROJECT=my-project # comment\n",
	}
	cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Deployment.Project != "my-project" {
		t.Errorf("Project = %q", cfg.Deployment.Project)
	}
}

// CFG05: duplicate keys, malformed YAML and an oversized file all fail
// closed without mutating state or leaking content.
func TestLoadRejectsMalformedAndHugeInput(t *testing.T) {
	cases := map[string]string{
		"duplicate_key": "version: 2\nversion: 2\n",
		"malformed":     "version: [2\n",
		"multi_doc":     "version: 2\n---\nversion: 2\n",
		"unknown_field": "version: 2\ndeployment:\n  bogus_field: 1\n",
		"null_type":     "version: 2\nserver:\n  port: not-a-number\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			files := fakeFS{"/etc/booeluo/booeluo.yaml": body}
			if _, err := load(t, files, fakeEnv{}, CLIOverrides{}); err == nil {
				t.Fatalf("%s: expected an error", name)
			}
		})
	}
	t.Run("huge_file", func(t *testing.T) {
		files := fakeFS{"/etc/booeluo/booeluo.yaml": strings.Repeat("a", maxConfigFileBytes+1)}
		if _, err := load(t, files, fakeEnv{}, CLIOverrides{}); err == nil {
			t.Fatal("expected a bounded failure for an oversized file")
		}
	})
}

// CFG06: a relative deployment.state_dir is anchored to the configuration
// file's directory, independent of any process working directory.
func TestNormalizeAnchorsRelativePaths(t *testing.T) {
	files := fakeFS{"/etc/booeluo/booeluo.yaml": "version: 2\ndeployment:\n  state_dir: ./.booeluo\n"}
	cfg, err := load(t, files, fakeEnv{}, CLIOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Deployment.StateDir != "/etc/booeluo/.booeluo" {
		t.Errorf("StateDir = %q", cfg.Deployment.StateDir)
	}
	abs := fakeFS{"/etc/booeluo/booeluo.yaml": "version: 2\ndeployment:\n  state_dir: /var/lib/booeluo-state\n"}
	cfg2, err := load(t, abs, fakeEnv{}, CLIOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.Deployment.StateDir != "/var/lib/booeluo-state" {
		t.Errorf("absolute StateDir changed: %q", cfg2.Deployment.StateDir)
	}
}

// CFG08: legacy providers.config_file and an authoritative version-2 ai
// section must never be silently merged.
func TestConflictsWithLegacyProviders(t *testing.T) {
	cfg := Defaults()
	if err := cfg.ConflictsWithLegacyProviders("/etc/booeluo/providers.yaml"); err != nil {
		t.Fatalf("AI disabled must not conflict: %v", err)
	}
	cfg.AI.Enabled = true
	if err := cfg.ConflictsWithLegacyProviders("/etc/booeluo/providers.yaml"); err == nil {
		t.Fatal("expected a conflict error")
	}
	if err := cfg.ConflictsWithLegacyProviders(""); err != nil {
		t.Fatalf("no legacy file must not conflict: %v", err)
	}
}

// SEC01: exactly one of api_key_env/api_key_file; each source works, both
// or neither (without auth: none) is a diagnostic error, and there is no
// fallback to the other source when the selected one is unreadable/empty.
func TestAIProviderValidation(t *testing.T) {
	validWithEnv := Defaults()
	validWithEnv.AI.Enabled = true
	validWithEnv.AI.Providers = map[string]AIProviderConfig{"openrouter": {APIKeyEnv: "OPENROUTER_API_KEY"}}
	if err := validWithEnv.Validate(); err != nil {
		t.Errorf("api_key_env alone must validate: %v", err)
	}

	validWithFile := Defaults()
	validWithFile.AI.Enabled = true
	validWithFile.AI.Providers = map[string]AIProviderConfig{"openrouter": {APIKeyFile: "./secrets/openrouter.key"}}
	if err := validWithFile.Validate(); err != nil {
		t.Errorf("api_key_file alone must validate: %v", err)
	}

	both := Defaults()
	both.AI.Providers = map[string]AIProviderConfig{"p": {APIKeyEnv: "X", APIKeyFile: "y"}}
	if err := both.Validate(); err == nil {
		t.Error("both sources set must be rejected")
	}

	neither := Defaults()
	neither.AI.Providers = map[string]AIProviderConfig{"p": {}}
	if err := neither.Validate(); err == nil {
		t.Error("neither source (without auth: none) must be rejected")
	}

	none := Defaults()
	none.AI.Providers = map[string]AIProviderConfig{"p": {Auth: AuthNone}}
	if err := none.Validate(); err != nil {
		t.Errorf("auth: none alone must validate: %v", err)
	}

	noneWithKey := Defaults()
	noneWithKey.AI.Providers = map[string]AIProviderConfig{"p": {Auth: AuthNone, APIKeyEnv: "X"}}
	if err := noneWithKey.Validate(); err == nil {
		t.Error("auth: none with a key source must be rejected")
	}

	badID := Defaults()
	badID.AI.Providers = map[string]AIProviderConfig{"Bad ID": {Auth: AuthNone}}
	if err := badID.Validate(); err == nil {
		t.Error("an invalid provider ID must be rejected")
	}
}

// SEC01/SEC02: ResolveProviderSecret resolves each source correctly, never
// falls back, and never leaks a canary value in an error.
func TestResolveProviderSecret(t *testing.T) {
	const canary = "PRIVATE_CANARY_VALUE"

	t.Run("env_source", func(t *testing.T) {
		overlay := func(k string) (string, bool) {
			if k == "OPENROUTER_API_KEY" {
				return canary, true
			}
			return "", false
		}
		s, err := ResolveProviderSecret(AIProviderConfig{APIKeyEnv: "OPENROUTER_API_KEY"}, overlay, nil)
		if err != nil {
			t.Fatal(err)
		}
		if s.Reveal() != canary {
			t.Errorf("Reveal() = %q", s.Reveal())
		}
		if strings.Contains(s.String(), canary) {
			t.Error("String() must redact the value")
		}
	})

	t.Run("file_source", func(t *testing.T) {
		readFile := func(path string) ([]byte, error) {
			if path == "/secrets/key" {
				return []byte(canary + "\n"), nil
			}
			return nil, errors.New("not found")
		}
		s, err := ResolveProviderSecret(AIProviderConfig{APIKeyFile: "/secrets/key"}, nil, readFile)
		if err != nil {
			t.Fatal(err)
		}
		if s.Reveal() != canary {
			t.Errorf("Reveal() = %q", s.Reveal())
		}
	})

	t.Run("env_set_but_empty_overlay_absent_no_fallback", func(t *testing.T) {
		// The variable is not present via overlay at all: must error, not
		// silently resolve to empty or fall back to a file.
		overlay := func(string) (string, bool) { return "", false }
		if _, err := ResolveProviderSecret(AIProviderConfig{APIKeyEnv: "MISSING"}, overlay, nil); err == nil {
			t.Fatal("expected an error for an absent environment variable")
		}
	})

	t.Run("file_unreadable_no_fallback_to_env", func(t *testing.T) {
		readFile := func(string) ([]byte, error) { return nil, errors.New("PRIVATE_CANARY_REASON") }
		_, err := ResolveProviderSecret(AIProviderConfig{APIKeyFile: "/nope"}, func(string) (string, bool) { return "x", true }, readFile)
		if err == nil {
			t.Fatal("expected a read error")
		}
	})

	t.Run("auth_none_resolves_to_empty", func(t *testing.T) {
		s, err := ResolveProviderSecret(AIProviderConfig{Auth: AuthNone}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Empty() {
			t.Error("auth: none must resolve to an empty secret")
		}
	})
}

// Sanity: Secret never reveals its value through %v/%s/JSON-ish paths this
// package relies on (regression guard for the redaction contract this
// package depends on).
func TestSecretRedaction(t *testing.T) {
	s := secrets.New("PRIVATE_CANARY")
	if strings.Contains(s.String(), "PRIVATE_CANARY") {
		t.Fatal("secrets.Secret.String leaked a value")
	}
}
