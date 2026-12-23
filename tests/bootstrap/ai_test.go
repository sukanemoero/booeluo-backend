package bootstrap

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const (
	aiOverlay      = "deploy/compose.ai.yaml"
	booruOverlay   = "deploy/compose.booru.yaml"
	aiProviderPath = "/etc/booeluo/providers.yaml"
	aiKeyDirPath   = "/run/secrets/ai"
	aiArtifactRoot = "/var/lib/booeluo/artifacts"
	// Every profile, so each service of the base file and the Booru overlay
	// is rendered.
	aiAllProfiles = "bundled,bundled-postgres-booru,provision,ingestion,metadata,semantic,booru,booru-provision"
)

// aiFileRoles mount the provider file; aiKeyRoles additionally mount the
// provider key directory (migrate never does).
var (
	aiFileRoles = []string{"api", "migrate", "worker-embedding", "worker-vision"}
	aiKeyRoles  = []string{"api", "worker-embedding", "worker-vision"}
)

// mount is one rendered volume entry of a service.
type mount struct {
	kind, source, target string
	readOnly             bool
}

func mounts(doc map[string]any, svc string) []mount {
	s, _ := doc["services"].(map[string]any)[svc].(map[string]any)
	list, _ := s["volumes"].([]any)
	var out []mount
	for _, x := range list {
		m := x.(map[string]any)
		mt := mount{}
		mt.kind, _ = m["type"].(string)
		mt.source, _ = m["source"].(string)
		mt.target, _ = m["target"].(string)
		mt.readOnly, _ = m["read_only"].(bool)
		out = append(out, mt)
	}
	return out
}

func mountAt(doc map[string]any, svc, target string) (mount, bool) {
	for _, m := range mounts(doc, svc) {
		if m.target == target {
			return m, true
		}
	}
	return mount{}, false
}

// servicesMounting returns the sorted services with a mount at target.
func servicesMounting(doc map[string]any, target string) []string {
	var out []string
	for _, svc := range services(doc) {
		if _, ok := mountAt(doc, svc, target); ok {
			out = append(out, svc)
		}
	}
	sort.Strings(out)
	return out
}

// providerEnv returns the BOOELUO_PROVIDERS_* variables of a service.
func providerEnv(doc map[string]any, svc string) map[string]string {
	out := map[string]string{}
	for k, v := range serviceEnv(doc, svc) {
		if strings.HasPrefix(k, "BOOELUO_PROVIDERS_") {
			s, _ := v.(string)
			out[k] = s
		}
	}
	return out
}

func sameMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// With the AI overlay the provider file is mounted in exactly api,
// worker-vision, worker-embedding and migrate, the key directory in exactly
// the three key-reading roles, and the BOOELUO_PROVIDERS_* variables appear
// only where the contract puts them. Nothing of it reaches another
// Processing role or a Moebooru service, and the role hardening is intact.
func TestAIOverlayWiring(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	doc := renderFiles(t, e, aiAllProfiles, "deploy/compose.yaml", aiOverlay, booruOverlay)

	if got := strings.Join(servicesMounting(doc, aiProviderPath), ","); got != strings.Join(aiFileRoles, ",") {
		t.Errorf("provider file mounted in %q, want %v", got, aiFileRoles)
	}
	if got := strings.Join(servicesMounting(doc, aiKeyDirPath), ","); got != strings.Join(aiKeyRoles, ",") {
		t.Errorf("key directory mounted in %q, want %v", got, aiKeyRoles)
	}
	wantFile := filepath.Join(e.root, "deploy", "config", "providers.yaml")
	wantKeys := filepath.Join(e.secrets, "ai") // default: <secrets dir>/ai
	for _, svc := range aiFileRoles {
		m, _ := mountAt(doc, svc, aiProviderPath)
		if m.kind != "bind" || m.source != wantFile || !m.readOnly {
			t.Errorf("%s provider file mount = %+v, want read-only bind of %s", svc, m, wantFile)
		}
	}
	for _, svc := range aiKeyRoles {
		m, _ := mountAt(doc, svc, aiKeyDirPath)
		if m.kind != "bind" || m.source != wantKeys || !m.readOnly {
			t.Errorf("%s key directory mount = %+v, want read-only bind of %s", svc, m, wantKeys)
		}
	}

	file := map[string]string{"BOOELUO_PROVIDERS_ENABLED": "true", "BOOELUO_PROVIDERS_CONFIG_FILE": aiProviderPath}
	keys := map[string]string{"BOOELUO_PROVIDERS_ENABLED": "true", "BOOELUO_PROVIDERS_CONFIG_FILE": aiProviderPath,
		"BOOELUO_PROVIDERS_SECRETS_DIR": aiKeyDirPath}
	arts := map[string]string{"BOOELUO_PROVIDERS_ENABLED": "true", "BOOELUO_PROVIDERS_CONFIG_FILE": aiProviderPath,
		"BOOELUO_PROVIDERS_SECRETS_DIR": aiKeyDirPath, "BOOELUO_PROVIDERS_ARTIFACT_ROOT": aiArtifactRoot}
	wantEnv := map[string]map[string]string{"migrate": file, "api": keys, "worker-vision": arts, "worker-embedding": arts}
	for _, svc := range services(doc) {
		want := wantEnv[svc]
		if want == nil {
			want = map[string]string{}
		}
		if got := providerEnv(doc, svc); !sameMap(got, want) {
			t.Errorf("%s provider variables = %v, want %v", svc, got, want)
		}
	}

	// Derivative artifacts: read-only where a provider step reads them,
	// read-write only in worker-attributes, absent from api and migrate.
	for _, svc := range []string{"worker-vision", "worker-embedding"} {
		if m, ok := mountAt(doc, svc, aiArtifactRoot); !ok || m.kind != "volume" || m.source != "artifacts" || !m.readOnly {
			t.Errorf("%s artifacts mount = %+v (%v), want the read-only volume", svc, m, ok)
		}
	}
	if m, ok := mountAt(doc, "worker-attributes", aiArtifactRoot); !ok || m.readOnly {
		t.Errorf("worker-attributes artifacts mount = %+v (%v), want read-write", m, ok)
	}
	if got := strings.Join(servicesMounting(doc, aiArtifactRoot), ","); got != "worker-attributes,worker-embedding,worker-vision" {
		t.Errorf("artifacts mounted in %q", got)
	}

	// Only the API may hold the Booru HTTP service key for guarded
	// writeback/BFF. No AI file role receives Booru DB/admin credentials.
	// The whole secrets directory is never mounted.
	for _, svc := range aiFileRoles {
		for _, src := range secretSources(doc, svc) {
			if svc == "api" && src == "moebooru_service_api_key" {
				continue
			}
			if strings.Contains(src, "moebooru") || strings.Contains(src, "booru") {
				t.Errorf("%s mounts the Booru secret %s", svc, src)
			}
		}
		for k := range serviceEnv(doc, svc) {
			if strings.HasPrefix(k, "BOOELUO_BOORU_POSTGRES_") || strings.HasPrefix(k, "BOOELUO_BOORU_MIGRATION_") ||
				strings.HasPrefix(k, "MB_") || k == "BOOELUO_BOORU_AUTH_API_KEY" {
				t.Errorf("%s receives the Booru variable %s", svc, k)
			}
		}
	}
	for _, svc := range services(doc) {
		for _, m := range mounts(doc, svc) {
			if m.kind == "bind" && filepath.Clean(m.source) == filepath.Clean(e.secrets) {
				t.Errorf("%s mounts the whole secrets directory at %s", svc, m.target)
			}
			if strings.HasPrefix(m.source, wantKeys) && m.target != aiKeyDirPath {
				t.Errorf("%s mounts provider key material at %s", svc, m.target)
			}
		}
	}

	// Hardening of the base file is unchanged by the overlay.
	for _, svc := range aiFileRoles {
		s := doc["services"].(map[string]any)[svc].(map[string]any)
		if ro, _ := s["read_only"].(bool); !ro {
			t.Errorf("%s root file system is not read-only", svc)
		}
		if caps, _ := s["cap_drop"].([]any); len(caps) != 1 || caps[0] != "ALL" {
			t.Errorf("%s cap_drop = %v", svc, s["cap_drop"])
		}
		if so, _ := s["security_opt"].([]any); len(so) != 1 || so[0] != "no-new-privileges:true" {
			t.Errorf("%s security_opt = %v", svc, s["security_opt"])
		}
		limits, _ := s["deploy"].(map[string]any)["resources"].(map[string]any)["limits"].(map[string]any)
		if limits["memory"] == nil || limits["pids"] == nil {
			t.Errorf("%s limits = %v", svc, limits)
		}
		if s["cap_add"] != nil || s["privileged"] != nil || s["user"] != nil {
			t.Errorf("%s gained privileges: cap_add=%v privileged=%v user=%v", svc, s["cap_add"], s["privileged"], s["user"])
		}
	}

	// Explicit host paths replace the defaults; nothing has to exist to render.
	e.extraEnv["BOOELUO_AI_CONFIG_FILE"] = "/nonexistent/booeluo-ai/providers.yaml"
	e.extraEnv["BOOELUO_AI_SECRETS_DIR"] = "/nonexistent/booeluo-ai/keys"
	doc = renderFiles(t, e, "bundled,semantic", "deploy/compose.yaml", aiOverlay)
	if m, _ := mountAt(doc, "migrate", aiProviderPath); m.source != "/nonexistent/booeluo-ai/providers.yaml" {
		t.Errorf("explicit provider file: %+v", m)
	}
	if m, _ := mountAt(doc, "worker-vision", aiKeyDirPath); m.source != "/nonexistent/booeluo-ai/keys" {
		t.Errorf("explicit key directory: %+v", m)
	}
}

// Without the overlay the shared provider-reading roles explicitly disable
// AI, even if the application YAML configures it. No provider file, key
// directory or extra derivative mount exists.
func TestNoAIWithoutOverlay(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// Host variables of the switch must not leak into the base file either.
	e.extraEnv["BOOELUO_AI_ENABLED"] = "true"
	e.extraEnv["BOOELUO_AI_CONFIG_FILE"] = "/nonexistent/booeluo-ai/providers.yaml"
	e.extraEnv["BOOELUO_AI_SECRETS_DIR"] = "/nonexistent/booeluo-ai/keys"
	doc := renderFiles(t, e, aiAllProfiles, "deploy/compose.yaml", booruOverlay)
	for _, svc := range services(doc) {
		pe := providerEnv(doc, svc)
		switch svc {
		case "migrate", "api", "worker-embedding":
			if len(pe) != 1 || pe["BOOELUO_PROVIDERS_ENABLED"] != "false" {
				t.Errorf("%s does not explicitly disable providers: %v", svc, pe)
			}
		default:
			if len(pe) != 0 {
				t.Errorf("%s has unexpected provider variables: %v", svc, pe)
			}
		}
		for k := range serviceEnv(doc, svc) {
			if strings.HasPrefix(k, "BOOELUO_AI_") {
				t.Errorf("%s receives the host switch %s", svc, k)
			}
		}
		for _, m := range mounts(doc, svc) {
			if m.target == aiProviderPath || m.target == aiKeyDirPath || strings.HasPrefix(m.target, aiKeyDirPath+"/") ||
				strings.Contains(m.source, "booeluo-ai") || strings.HasSuffix(m.source, "providers.yaml") {
				t.Errorf("%s has the AI mount %+v without the overlay", svc, m)
			}
		}
	}
	if got := strings.Join(servicesMounting(doc, aiArtifactRoot), ","); got != "worker-attributes,worker-vision" {
		t.Errorf("artifacts mounted in %q without the overlay", got)
	}
	// The base file documents no ledger script any more.
	if b := readFile(t, filepath.Join(e.root, "deploy", "compose.yaml")); strings.Contains(b, "LEDGER_SCRIPT") || strings.Contains(b, "python3") {
		t.Error("deploy/compose.yaml still refers to the python campaign ledger")
	}
}

// aiMake runs make without overriding COMPOSE (the Makefile composes it, as
// for an operator) against the fake engine. dotenv is the content of the
// file standing in for the root .env ("" = no file).
func (e *env) aiMake(dotenv string, extra map[string]string, args ...string) (string, int) {
	e.t.Helper()
	envFile := filepath.Join(e.dir, "dotenv")
	if dotenv == "" {
		_ = os.Remove(envFile)
	} else if err := os.WriteFile(envFile, []byte(dotenv), 0o644); err != nil {
		e.t.Fatal(err)
	}
	cmd := exec.Command("make", append([]string{"-s", "--no-print-directory", "-C", e.root,
		"CONTAINER_ENGINE=" + e.engine, "DOTENV_FILE=" + envFile}, args...)...)
	cmd.Env = e.environ(extra)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return out.String(), ee.ExitCode()
	} else if err != nil {
		e.t.Fatal(err)
	}
	return out.String(), 0
}

// composeLine returns the dry-run line that invokes compose with verb.
func composeLine(out, verb string) string {
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "COMPOSE_PROFILES=") && strings.Contains(l, " compose ") && strings.Contains(l, " "+verb) {
			return l
		}
	}
	return ""
}

// The Makefile adds the overlay and the profile `semantic` only when
// BOOELUO_AI_ENABLED is true (environment first, then the env file), and
// rejects any other value.
func TestMakeAISwitch(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	on := map[string]string{"BOOELUO_AI_ENABLED": "true"}
	off := map[string]string{"BOOELUO_AI_ENABLED": "false"}

	cases := []struct {
		name   string
		dotenv string
		env    map[string]string
		want   bool
	}{
		{"default", "", nil, false},
		{"env file false", "BOOELUO_AI_ENABLED=false\n", nil, false},
		{"env file true", "BOOELUO_API_HOST_PORT=8080\nBOOELUO_AI_ENABLED=true\n", nil, true},
		{"env file quoted with comment", "BOOELUO_AI_ENABLED=\"true\"  # AI on\r\n", nil, true},
		{"commented out", "#BOOELUO_AI_ENABLED=true\n", nil, false},
		{"environment true", "", on, true},
		{"environment wins over env file", "BOOELUO_AI_ENABLED=true\n", off, false},
		{"environment true over env file false", "BOOELUO_AI_ENABLED=false\n", on, true},
	}
	for _, c := range cases {
		for _, target := range []string{"compose-up", "compose-down"} {
			verb := strings.TrimPrefix(target, "compose-")
			out, code := e.aiMake(c.dotenv, c.env, "-n", target)
			line := composeLine(out, verb)
			if code != 0 || line == "" {
				t.Fatalf("%s/%s: exit %d\n%s", c.name, target, code, out)
			}
			overlay := strings.Contains(line, "-f "+aiOverlay)
			semantic := strings.HasPrefix(line, "COMPOSE_PROFILES=bundled,semantic ")
			plain := strings.HasPrefix(line, "COMPOSE_PROFILES=bundled ")
			if c.want && (!overlay || !semantic) || !c.want && (overlay || !plain) {
				t.Errorf("%s/%s: AI wanted=%v, got line %q", c.name, target, c.want, line)
			}
			// The preflight is part of compose-up only when AI is enabled.
			if target == "compose-up" && strings.Contains(out, "providers.example.yaml") != c.want {
				t.Errorf("%s: provider file preflight present=%v, want %v\n%s", c.name, !c.want, c.want, out)
			}
		}
	}

	// The profile is not added twice, and an explicit empty set stays valid.
	if out, _ := e.aiMake("", on, "-n", "compose-down", "COMPOSE_PROFILES=bundled,semantic"); !strings.Contains(out, "COMPOSE_PROFILES=bundled,semantic ") {
		t.Errorf("duplicate profile:\n%s", out)
	}
	if out, _ := e.aiMake("", on, "-n", "compose-down", "COMPOSE_PROFILES="); !strings.Contains(out, "COMPOSE_PROFILES=semantic ") {
		t.Errorf("external-only topology:\n%s", out)
	}

	// Anything but true or false is refused before any target runs.
	for _, bad := range []string{"1", "yes", "TRUE", "on"} {
		out, code := e.aiMake("BOOELUO_AI_ENABLED="+bad+"\n", nil, "-n", "compose-down")
		if code == 0 || !strings.Contains(out, "BOOELUO_AI_ENABLED must be true or false") {
			t.Errorf("env file value %q: exit %d\n%s", bad, code, out)
		}
		out, code = e.aiMake("", map[string]string{"BOOELUO_AI_ENABLED": bad}, "-n", "compose-down")
		if code == 0 || !strings.Contains(out, "BOOELUO_AI_ENABLED must be true or false") {
			t.Errorf("environment value %q: exit %d\n%s", bad, code, out)
		}
	}
	if log := e.engineLog(); log != "" {
		t.Errorf("dry runs called the engine:\n%s", log)
	}
}

// The AI targets render the documented one-shot and worker commands, and
// refuse with instructions while AI is disabled.
func TestMakeAITargets(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	on := map[string]string{"BOOELUO_AI_ENABLED": "true"}
	want := map[string]string{
		"ai-check":      "run --build --rm --no-deps migrate -ai-check",
		"ai-status":     "run --rm --no-deps migrate -budget-status",
		"ai-unresolved": "run --rm --no-deps migrate -budget-unresolved",
		"ai-up":         "up -d --build --wait --wait-timeout 300 --no-deps --force-recreate api worker-embedding worker-attributes worker-vision",
	}
	for target, cmd := range want {
		out, code := e.aiMake("", on, "-n", target)
		line := composeLine(out, cmd)
		if code != 0 || line == "" || !strings.Contains(line, "-f "+aiOverlay) || !strings.HasPrefix(line, "COMPOSE_PROFILES=bundled,semantic ") {
			t.Errorf("%s: exit %d, line %q\n%s", target, code, line, out)
		}
		if strings.Contains(line, "--podman") || strings.Contains(line, "userns") {
			t.Errorf("%s uses an engine-specific flag: %s", target, line)
		}
	}
	// ai-down restores the base API/embedding and stops both semantic workers.
	if out, code := e.aiMake("", on, "-n", "ai-down"); code != 0 || !strings.Contains(out, "stop worker-attributes worker-vision") ||
		strings.Contains(composeLine(out, "up -d --build --wait"), aiOverlay) || !strings.Contains(out, "BOOELUO_AI_ENABLED=false") {
		t.Fatalf("ai-down: exit %d\n%s", code, out)
	}
	// ai-up names what it does not start.
	if out, _ := e.aiMake("", on, "-n", "ai-up"); !strings.Contains(out, "make ingestion-up") || !strings.Contains(out, "make booru-up") ||
		!strings.Contains(out, "make metadata-up") || !strings.Contains(out, "moebooru_service_api_key") {
		t.Errorf("ai-up does not state its prerequisites:\n%s", out)
	}

	// Disabled: instructions and a failure, no engine call.
	for _, target := range []string{"ai-up", "ai-down", "ai-status", "ai-unresolved"} {
		out, code := e.aiMake("", nil, target)
		if code == 0 || !strings.Contains(out, "AI is not enabled") || !strings.Contains(out, "deploy/config/providers.example.yaml") ||
			!strings.Contains(out, "BOOELUO_AI_ENABLED=true") {
			t.Errorf("%s while disabled: exit %d\n%s", target, code, out)
		}
	}
	// ai-check validates a provider file before AI is enabled: it adds the
	// overlay itself, and still needs the file.
	out, code := e.aiMake("", map[string]string{"BOOELUO_AI_CONFIG_FILE": filepath.Join(e.dir, "missing.yaml")}, "ai-check")
	if code == 0 || !strings.Contains(out, "does not exist") || !strings.Contains(out, "providers.example.yaml") {
		t.Errorf("ai-check without a provider file: exit %d\n%s", code, out)
	}
	out, code = e.aiMake("", nil, "-n", "ai-check")
	if line := composeLine(out, "run --build --rm --no-deps migrate -ai-check"); code != 0 || strings.Count(line, "-f "+aiOverlay) != 1 ||
		!strings.HasPrefix(line, "COMPOSE_PROFILES=bundled ") {
		t.Errorf("ai-check while disabled: exit %d, line %q\n%s", code, line, out)
	}
	if log := e.engineLog(); log != "" {
		t.Errorf("refused or dry runs called the engine:\n%s", log)
	}

	// Enabled and complete: the one-shot builds the current image before
	// validation, even if a previous image uses the same tag.
	file := filepath.Join(e.dir, "providers.yaml")
	if err := os.WriteFile(file, []byte("version: 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Without the stack secrets the one-shot is refused before the engine
	// runs (a missing bind source would be created as a directory).
	empty := filepath.Join(e.dir, "no-secrets")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	out, code = e.aiMake("", map[string]string{"BOOELUO_AI_ENABLED": "true", "BOOELUO_AI_CONFIG_FILE": file, "BOOELUO_SECRETS_DIR": empty}, "ai-check")
	if code == 0 || !strings.Contains(out, "make application-secrets-init") {
		t.Errorf("ai-check without stack secrets: exit %d\n%s", code, out)
	}
	if log := e.engineLog(); log != "" {
		t.Errorf("ai-check without stack secrets called the engine:\n%s", log)
	}
	secrets := filepath.Join(e.dir, "stack-secrets")
	if err := os.Mkdir(secrets, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"postgres_password", "postgres_migrator_password", "postgres_app_password", "nats_jetstream_key", "api_admin_token", "api_client_token", "moebooru_service_api_key"} {
		if err := os.WriteFile(filepath.Join(secrets, f), []byte("test-only\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command("bash", filepath.Join(e.root, "deploy", "nats-pki.sh"), "init", secrets).CombinedOutput(); err != nil {
		t.Fatalf("nats-pki init: %v\n%s", err, out)
	}
	full := map[string]string{"BOOELUO_AI_ENABLED": "true", "BOOELUO_AI_CONFIG_FILE": file, "BOOELUO_SECRETS_DIR": secrets}
	if out, code := e.aiMake("", full, "ai-check"); code != 0 {
		t.Fatalf("ai-check: exit %d\n%s", code, out)
	}
	if log := e.engineLog(); !strings.Contains(log, "-f "+aiOverlay+" run --build --rm --no-deps migrate -ai-check profiles=bundled,semantic") {
		t.Errorf("engine log:\n%s", log)
	}
	// A pre-enable check must also rebuild, without starting dependencies.
	full["BOOELUO_AI_ENABLED"] = "false"
	if out, code := e.aiMake("", full, "ai-check"); code != 0 {
		t.Fatalf("ai-check while disabled: exit %d\n%s", code, out)
	}
	if log := e.engineLog(); !strings.Contains(log, "-f "+aiOverlay+" run --build --rm --no-deps migrate -ai-check profiles=bundled\n") || len(e.upCalls()) != 0 {
		t.Errorf("pre-enable check started dependencies or did not rebuild:\n%s", log)
	}
}

// compose-up reports missing AI mounts and restores the base stack; with
// everything in place it starts with the overlay and semantic profile.
func TestAIPreflight(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	file := filepath.Join(e.dir, "providers.yaml")
	base := map[string]string{"BOOELUO_AI_ENABLED": "true", "BOOELUO_AI_CONFIG_FILE": file, "PROCESSING_DB_PREFLIGHT": "0"}
	// Infrastructure credentials are now an explicit bootstrap/restore input.
	writeSecrets(t, e.secrets, "postgres_password", "postgres_migrator_password", "postgres_app_password", "nats_jetstream_key")
	if out, err := exec.Command("bash", filepath.Join(e.root, "deploy", "nats-pki.sh"), "init", e.secrets).CombinedOutput(); err != nil {
		t.Fatalf("nats-pki init: %v\n%s", err, out)
	}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}

	out, code := e.aiMake("", base, "compose-up")
	if code == 0 || !strings.Contains(out, file+" does not exist") || !strings.Contains(out, "cp deploy/config/providers.example.yaml deploy/config/providers.yaml") {
		t.Fatalf("missing provider file: exit %d\n%s", code, out)
	}
	if err := os.WriteFile(file, []byte("version: 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	missingDir := filepath.Join(e.dir, "no-keys")
	out, code = e.aiMake("", with("BOOELUO_AI_SECRETS_DIR", missingDir), "compose-up")
	if code == 0 || !strings.Contains(out, "provider key directory "+missingDir+" does not exist") {
		t.Fatalf("missing key directory: exit %d\n%s", code, out)
	}
	if exists(missingDir) {
		t.Fatal("an explicitly selected key directory was created")
	}
	// The base API now mounts a read-only Booru service key. application-secrets-init
	// must create it add-only even when the other preflight checks fail.
	serviceKey := filepath.Join(e.secrets, "moebooru_service_api_key")
	if st, err := os.Stat(serviceKey); err != nil || st.Size() == 0 {
		t.Fatalf("service key was not initialized: %v", err)
	}
	before := readFile(t, serviceKey)
	if ups := e.upCalls(); len(ups) != 2 || strings.Contains(strings.Join(ups, "\n"), aiOverlay) {
		t.Fatalf("failed AI preflight must only start the base stack:\n%s", e.engineLog())
	}
	if err := os.WriteFile(e.log, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(e.secrets, "ai", "openrouter_api_key")
	if err := os.WriteFile(key, []byte("not-a-real-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, code = e.aiMake("", base, "compose-up")
	if code != 0 {
		t.Fatalf("compose-up: exit %d\n%s", code, out)
	}
	if readFile(t, serviceKey) != before {
		t.Fatal("compose-up changed the existing service key")
	}
	// A key the container user cannot read is reported by name, never by value.
	if !strings.Contains(out, "warning: "+key+" is not readable by the container user") ||
		!strings.Contains(out, "chmod 644 '"+key+"'") || strings.Contains(out, "not-a-real-key") {
		t.Errorf("unreadable key warning:\n%s", out)
	}
	if !strings.Contains(out, "make ingestion-up") || !strings.Contains(out, "make booru-up") ||
		!strings.Contains(out, "make metadata-up") || !strings.Contains(out, "moebooru_service_api_key") {
		t.Errorf("compose-up does not state what it leaves to the operator:\n%s", out)
	}
	ups := e.upCalls()
	if len(ups) != 1 || !strings.Contains(ups[0], "-f "+aiOverlay+" up -d --build --wait --wait-timeout 300 profiles=bundled,semantic") {
		t.Fatalf("up calls: %v", ups)
	}
	for _, s := range []string{"worker-ingestion", "worker-metadata", "moebooru", "compose.booru.yaml", "ingestion", "metadata"} {
		if strings.Contains(ups[0], s) {
			t.Errorf("compose-up enabled %q implicitly: %s", s, ups[0])
		}
	}
	if err := os.Chmod(key, 0o644); err != nil {
		t.Fatal(err)
	}
	if out, code := e.aiMake("", base, "ai-up"); code != 0 || strings.Contains(out, "warning:") {
		t.Fatalf("ai-up: exit %d\n%s", code, out)
	}
}

// secrets-init creates the default key directory once, listable by the
// container user, and never creates, changes or removes a key file.
func TestSecretsInitAIDirectory(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	dir := filepath.Join(e.secrets, "ai")
	// Independent of the switch: the directory exists before AI is enabled.
	if out, code := e.aiMake("", nil, "secrets-init"); code != 0 || !strings.Contains(out, "created "+dir) {
		t.Fatalf("secrets-init: exit %d\n%s", code, out)
	}
	st, err := os.Stat(dir)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0o755 {
		t.Fatalf("key directory: %v, %v", st, err)
	}
	if ps, err := os.Stat(e.secrets); err != nil || ps.Mode().Perm() != 0o700 {
		t.Fatalf("secrets directory is not private: %v, %v", ps, err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("secrets-init created key files: %v", entries)
	}
	key := filepath.Join(dir, "openrouter_api_key")
	if err := os.WriteFile(key, []byte("operator-key\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if out, code := e.aiMake("", map[string]string{"BOOELUO_AI_ENABLED": "true"}, "secrets-init"); code != 0 || !strings.Contains(out, dir+" exists, keeping it") {
		t.Fatalf("secrets-init rerun: exit %d\n%s", code, out)
	}
	if readFile(t, key) != "operator-key\n" {
		t.Fatal("secrets-init changed a key file")
	}
	if st, _ := os.Stat(key); st.Mode().Perm() != 0o640 {
		t.Fatalf("secrets-init changed the key mode: %v", st.Mode())
	}
	if st, _ := os.Stat(dir); st.Mode().Perm() != 0o750 {
		t.Fatalf("secrets-init changed an existing directory: %v", st.Mode())
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("key directory content changed: %v", entries)
	}
}

// Real provider material stays out of Git; only *.example placeholders and
// the committed provider template are tracked.
func TestAIFilesIgnored(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found")
	}
	root := repoRoot(t)
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		t.Skip("not a Git checkout")
	}
	ignored := func(p string) bool {
		cmd := exec.Command("git", "check-ignore", "-q", "--no-index", p)
		cmd.Dir = root
		return cmd.Run() == nil
	}
	for _, p := range []string{"deploy/config/providers.yaml", "deploy/secrets/ai/openrouter_api_key", "deploy/secrets/ai/any-name",
		"openrouter.secret", "deploy/secrets/postgres_password"} {
		if !ignored(p) {
			t.Errorf("%s is not git-ignored", p)
		}
	}
	for _, p := range []string{"deploy/config/providers.example.yaml", "deploy/secrets/ai/openrouter_api_key.example", "deploy/compose.ai.yaml"} {
		if ignored(p) {
			t.Errorf("%s is git-ignored but must be committed", p)
		}
	}
}
