package bootstrap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// repoRoot is the repository root (tests/bootstrap/../..).
func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func testEngine() string {
	if e := os.Getenv("BOOELUO_BOOTSTRAP_TEST_ENGINE"); e != "" {
		return e
	}
	return "podman"
}

// requireTools skips the test when make, bash or the engine's compose
// command are unavailable.
func requireTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"make", "bash"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found", tool)
		}
	}
	cmd := exec.Command("bash", filepath.Join(repoRoot(t), "deploy", "compose-compat.sh"), testEngine(), "compose", "version")
	if err := cmd.Run(); err != nil {
		t.Skipf("%s compose is unavailable (%v); set BOOELUO_BOOTSTRAP_TEST_ENGINE", testEngine(), err)
	}
}

// fakeEngine simulates the container engine. Compose configuration is
// delegated to the real provider; version, readiness capabilities and ps are
// read-only simulated probes, logged separately from the orchestration log.
// Only actual simulated up calls add volume names; help never creates them.
const fakeEngine = `#!/bin/sh
probe() { printf '%s profiles=%s\n' "$*" "$COMPOSE_PROFILES" >>"$FAKE_LOG.preflight"; }
case "$1" in
version) probe "$@"; exit 0 ;;
info) probe "$@"; [ -z "$FAKE_INFO_ERROR" ] || exit 125; exit 0 ;;
compose)
  shift
  case " $* " in
    *" version "*) probe compose "$@"; exit 0 ;;
    *" up --help "*) probe compose "$@"; printf '%s\n' '  --wait  Wait' '  --wait-timeout int'; exit 0 ;;
    *" config --quiet "*) probe compose "$@"; exec bash "$FAKE_ROOT/deploy/compose-compat.sh" "$FAKE_REAL" compose "$@" ;;
    *" ps -a "*) probe compose "$@"; exit 0 ;;
  esac
  for a in "$@"; do
    case "$a" in
    config) echo "compose config" >>"$FAKE_LOG"; exec bash "$FAKE_ROOT/deploy/compose-compat.sh" "$FAKE_REAL" compose "$@" ;;
    up|down|stop|rm|start|restart|create|kill|pull|run)
      echo "compose $* profiles=$COMPOSE_PROFILES" >>"$FAKE_LOG"
      if [ "$a" = up ]; then
        for s in "$@"; do case "$s" in
          postgres) echo "${FAKE_PROJECT}_postgres-data" ;;
          postgres-booru) echo "${FAKE_PROJECT}_postgres-booru-data" ;;
          nats) echo "${FAKE_PROJECT}_nats-data" ;;
        esac; done >>"$FAKE_VOLUMES"
        if [ -n "$FAKE_UP_ERROR" ]; then echo "$FAKE_UP_ERROR" >&2; exit 1; fi
      fi
      exit 0 ;;
    esac
  done
  echo "fake engine: unexpected compose call: $*" >&2; exit 99 ;;
volume)
  echo "$*" >>"$FAKE_LOG"
  [ "$2" = inspect ] || { echo "fake engine: unexpected volume call: $*" >&2; exit 99; }
  if [ -n "$FAKE_VOLUME_ERROR" ]; then echo "$FAKE_VOLUME_ERROR" >&2; exit 125; fi
  grep -qxF "$3" "$FAKE_VOLUMES" 2>/dev/null || { echo "Error: no such volume $3" >&2; exit 125; } ;;
*) echo "fake engine: unexpected call: $*" >&2; exit 99 ;;
esac
`

// env is one isolated bootstrap environment: temporary state file, secrets
// directory, fake engine and project name.
type env struct {
	t        *testing.T
	root     string
	dir      string
	state    string
	secrets  string
	log      string
	volumes  string
	engine   string
	project  string
	extraEnv map[string]string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	requireTools(t)
	dir := t.TempDir()
	e := &env{
		t: t, root: repoRoot(t), dir: dir,
		state:    filepath.Join(dir, "state", "bootstrap-state"),
		secrets:  filepath.Join(dir, "secrets"),
		log:      filepath.Join(dir, "engine.log"),
		volumes:  filepath.Join(dir, "volumes"),
		engine:   filepath.Join(dir, "fake-engine"),
		project:  "booeluo-b1boot-unit",
		extraEnv: map[string]string{},
	}
	if err := os.WriteFile(e.engine, []byte(fakeEngine), 0o755); err != nil {
		t.Fatal(err)
	}
	// The simulated engine never relabels real host files. SELinux behavior
	// is exercised separately by the bind-file unit and live host tests.
	if err := os.WriteFile(filepath.Join(dir, "getenforce"), []byte("#!/bin/sh\necho Disabled\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return e
}

// baseEnv is the parent environment without anything that could steer the
// bootstrap (BOOELUO_*, COMPOSE_*, counts, make's own variables).
func baseEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		k := kv[:strings.IndexByte(kv, '=')]
		if strings.HasPrefix(k, "BOOELUO_") || (strings.HasPrefix(k, "COMPOSE_") && k != "COMPOSE_PROVIDER") || strings.HasPrefix(k, "BOOTSTRAP_") ||
			k == "POSTGRES_INSTANCES" || k == "NATS_INSTANCES" || k == "MAKEFLAGS" || k == "MFLAGS" ||
			k == "MAKELEVEL" || k == "MAKEOVERRIDES" || k == "CONTAINER_ENGINE" || k == "COMPOSE" || k == "CHECK" {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func (e *env) environ(extra map[string]string) []string {
	real, err := exec.LookPath(testEngine())
	if err != nil {
		e.t.Fatal(err)
	}
	vars := baseEnv()
	for i, v := range vars {
		if strings.HasPrefix(v, "PATH=") {
			vars = append(vars[:i], vars[i+1:]...)
			break
		}
	}
	set := map[string]string{
		"PATH": e.dir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"BOOELUO_BOOTSTRAP_STATE": e.state,
		"BOOELUO_SECRETS_DIR":     e.secrets,
		"COMPOSE_PROJECT_NAME":    e.project,
		// Ports that cannot clash with anything; nothing is started.
		"BOOELUO_POSTGRES_HOST_PORT":       "56932",
		"BOOELUO_BOORU_POSTGRES_HOST_PORT": "56933",
		"BOOELUO_NATS_HOST_PORT":           "56922",
		"BOOELUO_API_HOST_PORT":            "56980",
		"FAKE_LOG":                         e.log,
		"FAKE_VOLUMES":                     e.volumes,
		"FAKE_REAL":                        real,
		"FAKE_ROOT":                        e.root,
		"FAKE_PROJECT":                     e.project,
	}
	for k, v := range e.extraEnv {
		set[k] = v
	}
	for k, v := range extra {
		set[k] = v
	}
	for k, v := range set {
		vars = append(vars, k+"="+v)
	}
	return vars
}

// make runs `make -s <target> <cliVars...>` with the fake engine and the
// given extra environment. It returns combined output and the exit code.
func (e *env) make(target string, extra map[string]string, cliVars ...string) (string, int) {
	e.t.Helper()
	args := append([]string{"-s", "--no-print-directory", "-C", e.root, target,
		"CONTAINER_ENGINE=" + e.engine,
		"COMPOSE=" + e.engine + " compose --env-file /dev/null -f deploy/compose.yaml",
		// Not the developer's .env: the optional AI switch
		// (BOOELUO_AI_ENABLED) must not steer these tests.
		"DOTENV_FILE=" + filepath.Join(e.dir, "no-dotenv")}, cliVars...)
	cmd := exec.Command("make", args...)
	cmd.Env = e.environ(extra)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	code := 0
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		code = ee.ExitCode()
	} else if err != nil {
		e.t.Fatal(err)
	}
	return out.String(), code
}

// script runs deploy/bootstrap.sh directly (exit codes are not wrapped by make).
func (e *env) script(action string, extra map[string]string) (string, int) {
	e.t.Helper()
	cmd := exec.Command(filepath.Join(e.root, "deploy", "bootstrap.sh"), action)
	cmd.Dir = e.root
	cmd.Env = append(e.environ(extra), "CONTAINER_ENGINE="+e.engine, "COMPOSE="+e.engine+" compose --env-file /dev/null -f deploy/compose.yaml")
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

func (e *env) engineLog() string {
	b, _ := os.ReadFile(e.log)
	return string(b)
}

func (e *env) upCalls() []string {
	var ups []string
	for _, l := range strings.Split(e.engineLog(), "\n") {
		if strings.Contains(l, " up ") {
			ups = append(ups, l)
		}
	}
	return ups
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

// externals sets placeholder external targets for the counts that start no
// local server.
func externals(pg, nats string) map[string]string {
	m := map[string]string{}
	if pg == "0" {
		m["BOOELUO_POSTGRES_HOST"] = "db.example.invalid"
	}
	if nats == "0" {
		m["BOOELUO_NATS_URL"] = "nats://nats.example.invalid:4222"
	}
	return m
}

// renderJSON returns `compose config --format json` of deploy/compose.yaml
// with the given profiles and environment (the effective topology).
func renderJSON(t *testing.T, e *env, profiles string, extra map[string]string) map[string]any {
	t.Helper()
	cmd := exec.Command("bash", "deploy/compose-compat.sh", testEngine(), "compose", "--env-file", "/dev/null", "-f", "deploy/compose.yaml", "config", "--format", "json")
	cmd.Dir = e.root
	cmd.Env = append(e.environ(extra), "COMPOSE_PROFILES="+profiles)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("compose config: %v\n%s", err, stderr.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func services(doc map[string]any) []string {
	var names []string
	for k := range doc["services"].(map[string]any) {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func serviceEnv(doc map[string]any, svc string) map[string]any {
	s := doc["services"].(map[string]any)[svc].(map[string]any)
	if m, ok := s["environment"].(map[string]any); ok {
		return m
	}
	return map[string]any{}
}

var profilesLine = regexp.MustCompile(`(?m)^  profiles:\s+(.*)$`)

func TestPlanAllTopologies(t *testing.T) {
	roles := []string{"api", "coordinator", "migrate", "outbox", "worker-embedding"}
	cases := []struct {
		pg, nats string
		profiles string
		infra    []string
		booru    string
	}{
		{"0", "0", "", nil, "external, not configured"},
		{"0", "1", "bundled-nats", []string{"nats"}, "external, not configured"},
		{"1", "0", "bundled-postgres", []string{"postgres"}, "postgres:5432 (shared local server"},
		{"1", "1", "bundled-postgres,bundled-nats", []string{"nats", "postgres"}, "postgres:5432 (shared local server"},
		{"2", "0", "bundled-postgres,bundled-postgres-booru", []string{"postgres", "postgres-booru"}, "postgres-booru:5432 (the make booru-* targets select it"},
		{"2", "1", "bundled-postgres,bundled-postgres-booru,bundled-nats", []string{"nats", "postgres", "postgres-booru"}, "postgres-booru:5432 (the make booru-* targets select it"},
	}
	for _, c := range cases {
		t.Run("pg"+c.pg+"_nats"+c.nats, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			out, code := e.make("bootstrap-plan", externals(c.pg, c.nats), "POSTGRES_INSTANCES="+c.pg, "NATS_INSTANCES="+c.nats)
			if code != 0 {
				t.Fatalf("plan exit %d:\n%s", code, out)
			}
			if !strings.Contains(out, "POSTGRES_INSTANCES="+c.pg+" (make command line)") || !strings.Contains(out, "NATS_INSTANCES="+c.nats+" (make command line)") {
				t.Errorf("counts/origin missing:\n%s", out)
			}
			m := profilesLine.FindStringSubmatch(out)
			want := c.profiles
			if want == "" {
				want = "(none: external services only)"
			}
			if m == nil || m[1] != want {
				t.Fatalf("profiles = %q, want %q\n%s", m, want, out)
			}
			for _, s := range []string{"postgres", "postgres-booru", "nats"} {
				listed := regexp.MustCompile(`(?m)^    ` + regexp.QuoteMeta(s) + `\s+(Processing|Booru|JetStream)`).MatchString(out)
				wantListed := false
				for _, i := range c.infra {
					wantListed = wantListed || i == s
				}
				if listed != wantListed {
					t.Errorf("server %s listed=%v, want %v\n%s", s, listed, wantListed, out)
				}
			}
			if !strings.Contains(out, c.booru) {
				t.Errorf("booru endpoint %q missing:\n%s", c.booru, out)
			}
			if strings.Contains(out, "REFUSED") {
				t.Errorf("unexpected refusal:\n%s", out)
			}
			// Plan is non-mutating.
			if exists(e.state) || exists(e.secrets) || len(e.upCalls()) != 0 {
				t.Fatalf("plan changed something: state=%v secrets=%v ups=%v", exists(e.state), exists(e.secrets), e.upCalls())
			}
			// Secret names only, never values.
			if c.pg == "2" && !strings.Contains(out, filepath.Join(e.secrets, "booru_postgres_password")+": will be created") {
				t.Errorf("booru secret not planned:\n%s", out)
			}
			// Effective topology: the rendered services are the roles plus
			// exactly the selected servers; the Booru server has its own
			// volume, secret and pinned image identical to postgres.
			doc := renderJSON(t, e, c.profiles, externals(c.pg, c.nats))
			wantSvcs := append(append([]string{}, roles...), c.infra...)
			sort.Strings(wantSvcs)
			if got := services(doc); strings.Join(got, ",") != strings.Join(wantSvcs, ",") {
				t.Fatalf("rendered services %v, want %v", got, wantSvcs)
			}
			if c.pg == "2" {
				svcs := doc["services"].(map[string]any)
				pg, booru := svcs["postgres"].(map[string]any), svcs["postgres-booru"].(map[string]any)
				if pg["image"] != booru["image"] || !strings.Contains(booru["image"].(string), "@sha256:") {
					t.Errorf("images differ or not pinned: %v / %v", pg["image"], booru["image"])
				}
				bj, _ := json.Marshal(booru)
				for _, want := range []string{`"source":"postgres-booru-data"`, `"source":"booru_postgres_password"`, `"published":"56933"`, `"host_ip":"127.0.0.1"`, `booru_admin`} {
					if !strings.Contains(string(bj), want) {
						t.Errorf("postgres-booru lacks %s: %s", want, bj)
					}
				}
				for _, bad := range []string{"postgres-data\"", "postgres_password\""} {
					if strings.Contains(string(bj), `"source":"`+bad) {
						t.Errorf("postgres-booru shares %s: %s", bad, bj)
					}
				}
			}
		})
	}
}

func TestInvalidCountsRejectedBeforeAnything(t *testing.T) {
	t.Parallel()
	cases := [][2]string{{"3", "1"}, {"-1", "1"}, {"", "1"}, {"one", "1"}, {"01", "1"}, {"1", "2"}, {"1", "-1"}, {"2", ""}}
	for _, c := range cases {
		for _, target := range []string{"bootstrap-plan", "bootstrap"} {
			e := newEnv(t)
			out, code := e.make(target, nil, "POSTGRES_INSTANCES="+c[0], "NATS_INSTANCES="+c[1])
			if code == 0 || !strings.Contains(out, "is not supported") || !strings.Contains(out, "nothing was changed") {
				t.Errorf("%s PG=%q NATS=%q: exit %d\n%s", target, c[0], c[1], code, out)
			}
			if exists(e.state) || exists(e.secrets) || e.engineLog() != "" || exists(e.log+".preflight") {
				t.Errorf("%s PG=%q NATS=%q touched something: state=%v secrets=%v engine=%q", target, c[0], c[1], exists(e.state), exists(e.secrets), e.engineLog())
			}
		}
	}
	// Exit status 2 from the script itself.
	e := newEnv(t)
	// (make strips surrounding blanks of command-line values; the script
	// itself rejects them.)
	for _, v := range []string{"5", " 1", "1 ", "1\n"} {
		if out, code := e.script("apply", map[string]string{"POSTGRES_INSTANCES": v}); code != 2 || e.engineLog() != "" || exists(e.log+".preflight") || exists(e.state) {
			t.Errorf("script POSTGRES_INSTANCES=%q: exit %d, want 2 without side effects\n%s", v, code, out)
		}
	}
}

func TestPrecedence(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// Default 1/1.
	out, code := e.make("bootstrap-plan", nil)
	if code != 0 || !strings.Contains(out, "POSTGRES_INSTANCES=1 (default)  NATS_INSTANCES=1 (default)") {
		t.Fatalf("default: exit %d\n%s", code, out)
	}
	// Environment beats default; command line beats environment.
	out, _ = e.make("bootstrap-plan", map[string]string{"POSTGRES_INSTANCES": "2"})
	if !strings.Contains(out, "POSTGRES_INSTANCES=2 (environment)") {
		t.Fatalf("env:\n%s", out)
	}
	out, _ = e.make("bootstrap-plan", map[string]string{"POSTGRES_INSTANCES": "2"}, "POSTGRES_INSTANCES=1")
	if !strings.Contains(out, "POSTGRES_INSTANCES=1 (make command line)") {
		t.Fatalf("cli over env:\n%s", out)
	}
	// Recorded state beats the default.
	if out, code := e.make("bootstrap", nil, "POSTGRES_INSTANCES=2"); code != 0 {
		t.Fatalf("apply: exit %d\n%s", code, out)
	}
	out, code = e.make("bootstrap-plan", nil)
	if code != 0 || !strings.Contains(out, "POSTGRES_INSTANCES=2 (recorded state)  NATS_INSTANCES=1 (recorded state)") {
		t.Fatalf("recorded: exit %d\n%s", code, out)
	}
	// .env is never read for counts: the script has no code path for
	// it, and a value there would only reach Compose's interpolation.
	if b := readFile(t, filepath.Join(e.root, "deploy", "bootstrap.sh")); strings.Contains(b, ".env\"") || strings.Contains(b, "source ") {
		t.Fatal("bootstrap.sh must not read .env or source files")
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	out, code := e.make("bootstrap", nil, "POSTGRES_INSTANCES=2", "NATS_INSTANCES=1")
	if code != 0 {
		t.Fatalf("first apply: exit %d\n%s", code, out)
	}
	state := readFile(t, e.state)
	for _, want := range []string{"version=1\n", "project=" + e.project + "\n", "postgres_instances=2\n", "nats_instances=1\n",
		"profiles=bundled-postgres,bundled-postgres-booru,bundled-nats\n", "secrets_dir=" + e.secrets + "\n"} {
		if !strings.Contains(state, want) {
			t.Errorf("state lacks %q:\n%s", want, state)
		}
	}
	if fi, _ := os.Stat(e.state); fi.Mode().Perm() != 0o600 {
		t.Errorf("state mode %v", fi.Mode().Perm())
	}
	names := []string{"postgres_password", "booru_postgres_password", "nats_jetstream_key"}
	before := map[string]string{}
	for _, n := range names {
		before[n] = readFile(t, filepath.Join(e.secrets, n))
		if strings.Contains(out, strings.TrimSpace(before[n])) {
			t.Fatalf("secret value of %s printed", n)
		}
	}
	if before["postgres_password"] == before["booru_postgres_password"] {
		t.Fatal("booru secret equals the processing secret")
	}
	ups := e.upCalls()
	if len(ups) != 1 || !strings.Contains(ups[0], "up -d --wait") || !strings.Contains(ups[0], "--no-recreate") || !strings.HasSuffix(ups[0], "postgres postgres-booru nats profiles=bundled-postgres,bundled-postgres-booru,bundled-nats") {
		t.Fatalf("up calls = %q", ups)
	}

	// Rerun with the same counts (explicit, then from the state).
	for _, cli := range [][]string{{"POSTGRES_INSTANCES=2", "NATS_INSTANCES=1"}, nil} {
		out, code = e.make("bootstrap", nil, cli...)
		if code != 0 {
			t.Fatalf("rerun %v: exit %d\n%s", cli, code, out)
		}
		if !strings.Contains(out, "exists, keeping it") || !strings.Contains(out, "unchanged") {
			t.Errorf("rerun output:\n%s", out)
		}
		for _, n := range names {
			if got := readFile(t, filepath.Join(e.secrets, n)); got != before[n] {
				t.Fatalf("secret %s rotated", n)
			}
		}
		if got := readFile(t, e.state); got != state {
			t.Fatalf("state rewritten:\n%s", got)
		}
	}
	for _, call := range e.upCalls() {
		if !strings.Contains(call, "--no-recreate") || strings.Contains(call, "--force-recreate") {
			t.Fatalf("normal bootstrap may recreate infrastructure: %s", call)
		}
	}
	if l := e.engineLog(); strings.Contains(l, " down") || strings.Contains(l, " rm") || strings.Contains(l, "volume rm") {
		t.Fatalf("destructive engine call:\n%s", l)
	}
}

func TestCountChangeRefused(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	if out, code := e.make("bootstrap", nil); code != 0 {
		t.Fatalf("apply 1/1: exit %d\n%s", code, out)
	}
	state := readFile(t, e.state)
	ups := len(e.upCalls())
	for _, change := range [][]string{{"POSTGRES_INSTANCES=2"}, {"NATS_INSTANCES=0"}, {"POSTGRES_INSTANCES=0"}} {
		out, code := e.make("bootstrap", externals(strings.TrimPrefix(change[0], "POSTGRES_INSTANCES="), strings.TrimPrefix(change[0], "NATS_INSTANCES=")), change...)
		if code == 0 || !strings.Contains(out, "REFUSED: count change: recorded POSTGRES_INSTANCES=1 NATS_INSTANCES=1") {
			t.Fatalf("%v: exit %d\n%s", change, code, out)
		}
		if readFile(t, e.state) != state || len(e.upCalls()) != ups || exists(filepath.Join(e.secrets, "booru_postgres_password")) {
			t.Fatalf("%v: refused apply changed something", change)
		}
		// The plan reports the same refusal without changing anything.
		if out, code := e.make("bootstrap-plan", externals("", ""), change...); code == 0 || !strings.Contains(out, "apply would be refused") {
			t.Fatalf("plan %v: exit %d\n%s", change, code, out)
		}
	}
	// compose-up checks the recorded topology against the environment.
	if out, code := e.make("bootstrap-check", map[string]string{"POSTGRES_INSTANCES": "2"}); code == 0 || !strings.Contains(out, "count change") {
		t.Fatalf("check: exit %d\n%s", code, out)
	}
	// An explicit transition is accepted; volumes are kept, nothing deleted.
	out, code := e.make("bootstrap", map[string]string{"BOOTSTRAP_TRANSITION": "1"}, "POSTGRES_INSTANCES=2")
	if code != 0 || !strings.Contains(out, "TRANSITION (BOOTSTRAP_TRANSITION=1)") || !strings.Contains(readFile(t, e.state), "postgres_instances=2\n") {
		t.Fatalf("transition: exit %d\n%s", code, out)
	}
	if l := e.engineLog(); strings.Contains(l, " down") || strings.Contains(l, " rm") {
		t.Fatalf("destructive engine call:\n%s", l)
	}
}

// Volumes of another Compose project (e.g. the default project `booeluo`)
// never count as this project's topology.
func TestOtherProjectVolumesIgnored(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	other := "booeluo_postgres-data\nbooeluo_postgres-booru-data\nbooeluo_nats-data\nbooeluo_staging\n"
	if err := os.WriteFile(e.volumes, []byte(other), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := e.make("bootstrap", externals("0", "0"), "POSTGRES_INSTANCES=0", "NATS_INSTANCES=0")
	if code != 0 || strings.Contains(out, "existing volume") || strings.Contains(out, "adopting") {
		t.Fatalf("foreign volumes influenced project %s: exit %d\n%s", e.project, code, out)
	}
	for _, l := range strings.Split(e.engineLog(), "\n") {
		if strings.HasPrefix(l, "volume inspect") && !strings.HasPrefix(l, "volume inspect "+e.project+"_") {
			t.Errorf("inspected a volume outside the project: %s", l)
		}
	}
	if !strings.Contains(readFile(t, e.state), "project="+e.project+"\n") {
		t.Fatal("state does not record the test project")
	}
}

func TestStateDriftRefused(t *testing.T) {
	t.Parallel()
	// Existing volumes without a state file imply a topology.
	e := newEnv(t)
	vols := e.project + "_postgres-data\n" + e.project + "_nats-data\n"
	if err := os.WriteFile(e.volumes, []byte(vols), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := e.make("bootstrap", externals("0", "1"), "POSTGRES_INSTANCES=0")
	if code == 0 || !strings.Contains(out, "existing volumes imply POSTGRES_INSTANCES=1") || exists(e.state) {
		t.Fatalf("pg0 over existing volume: exit %d\n%s", code, out)
	}
	out, code = e.make("bootstrap", nil, "POSTGRES_INSTANCES=2")
	if code == 0 || !strings.Contains(out, "existing volumes imply POSTGRES_INSTANCES=1") {
		t.Fatalf("pg2 over pg1 volumes: exit %d\n%s", code, out)
	}
	// 1/1 adopts them, but only with the secrets the volumes were
	// initialized with (a fresh random password would not match).
	out, code = e.make("bootstrap", nil)
	if code == 0 || !strings.Contains(out, "postgres_password is missing but volume "+e.project+"_postgres-data is already initialized") {
		t.Fatalf("adopt without secrets: exit %d\n%s", code, out)
	}
	writeSecrets(t, e.secrets, "postgres_password", "nats_jetstream_key")
	out, code = e.make("bootstrap", nil)
	if code != 0 || !strings.Contains(out, "adopting the existing volumes") {
		t.Fatalf("adopt: exit %d\n%s", code, out)
	}
	// A recorded server whose volume disappeared is not silently recreated.
	if err := os.WriteFile(e.volumes, []byte(e.project+"_nats-data\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code = e.make("bootstrap", nil)
	if code == 0 || !strings.Contains(out, "volume "+e.project+"_postgres-data of the recorded postgres server is missing") {
		t.Fatalf("missing volume: exit %d\n%s", code, out)
	}
	// A state file of another project is refused.
	e.project = "booeluo-b1boot-other"
	out, code = e.make("bootstrap", nil)
	if code == 0 || !strings.Contains(out, "belongs to Compose project 'booeluo-b1boot-unit'") {
		t.Fatalf("project mismatch: exit %d\n%s", code, out)
	}
	// So is a different secrets directory.
	e.project = "booeluo-b1boot-unit"
	out, code = e.make("bootstrap-plan", map[string]string{"BOOELUO_SECRETS_DIR": filepath.Join(e.dir, "other")})
	if code == 0 || !strings.Contains(out, "records secrets directory") {
		t.Fatalf("secrets dir mismatch: exit %d\n%s", code, out)
	}
}

func TestExternalTargetsAndContradictions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		cli   []string
		env   map[string]string
		wants string
	}{
		{"pg0 default host", []string{"POSTGRES_INSTANCES=0"}, nil, "effective PostgreSQL host is the bundled service 'postgres'"},
		{"pg0 module host", []string{"POSTGRES_INSTANCES=0"}, map[string]string{"BOOELUO_POSTGRES_HOST": "db.example.invalid", "BOOELUO_API_POSTGRES_HOST": "postgres"}, "api: env BOOELUO_API_POSTGRES_HOST is the bundled service 'postgres'"},
		{"nats0 default url", []string{"NATS_INSTANCES=0"}, nil, "names the bundled service 'nats' but NATS_INSTANCES=0"},
		{"nats0 one of several", []string{"NATS_INSTANCES=0"}, map[string]string{"BOOELUO_NATS_URL": "nats://a.example.invalid:4222,nats://nats:4222"}, "names the bundled service 'nats'"},
		{"pg1 external processing", nil, map[string]string{"BOOELUO_POSTGRES_HOST": "db.example.invalid"}, "use POSTGRES_INSTANCES=0 for an external Processing database"},
		{"nats1 external url", nil, map[string]string{"BOOELUO_NATS_URL": "nats://u:secretpw@broker.example.invalid:4222"}, "use NATS_INSTANCES=0 for an external broker"},
		{"pg2 external booru", []string{"POSTGRES_INSTANCES=2"}, map[string]string{"BOOELUO_BOORU_POSTGRES_HOST": "booru-db.example.invalid"}, "POSTGRES_INSTANCES=2 starts a local Booru server nobody would use"},
		{"pg1 booru server", nil, map[string]string{"BOOELUO_BOORU_POSTGRES_HOST": "postgres-booru"}, "does not start it"},
		{"processing on booru server", []string{"POSTGRES_INSTANCES=2"}, map[string]string{"BOOELUO_OUTBOX_POSTGRES_HOST": "postgres-booru"}, "the Booru server is never a Processing target"},
		{"port clash", []string{"POSTGRES_INSTANCES=2"}, map[string]string{"BOOELUO_BOORU_POSTGRES_HOST_PORT": "56932"}, "would both publish 127.0.0.1:56932"},
	}
	for _, c := range cases {
		e := newEnv(t)
		out, code := e.make("bootstrap", c.env, c.cli...)
		if code == 0 || !strings.Contains(out, c.wants) || !strings.Contains(out, "nothing was changed") {
			t.Errorf("%s: exit %d, want refusal containing %q\n%s", c.name, code, c.wants, out)
		}
		if strings.Contains(out, "secretpw") {
			t.Errorf("%s: URL credentials printed", c.name)
		}
		if exists(e.state) || exists(e.secrets) || len(e.upCalls()) != 0 {
			t.Errorf("%s: refused apply changed something", c.name)
		}
	}
	// Fully external: nothing is started, no secret is generated for the
	// external servers (a missing one is reported), state is recorded.
	e := newEnv(t)
	out, code := e.make("bootstrap", externals("0", "0"), "POSTGRES_INSTANCES=0", "NATS_INSTANCES=0")
	if code != 0 || len(e.upCalls()) != 0 || !strings.Contains(out, "nothing to start") ||
		exists(filepath.Join(e.secrets, "postgres_password")) || !strings.Contains(out, "MISSING (external credential") {
		t.Fatalf("external: exit %d ups=%v\n%s", code, e.upCalls(), out)
	}
	if !strings.Contains(readFile(t, e.state), "profiles=\n") {
		t.Fatalf("state:\n%s", readFile(t, e.state))
	}
	// compose-up/compose-down then use no bundled profile; the check
	// refuses once the external target is gone from the environment.
	if out, code := e.make("bootstrap-check", externals("0", "0")); code != 0 {
		t.Fatalf("check: exit %d\n%s", code, out)
	}
	if out, code := e.make("bootstrap-check", nil); code == 0 || !strings.Contains(out, "POSTGRES_INSTANCES=0 starts no local PostgreSQL") {
		t.Fatalf("check without externals: exit %d\n%s", code, out)
	}
}

func TestComposeTargetsUseRecordedProfiles(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// No state: unchanged default (bundled) and explicit override.
	if out, _ := e.make("compose-down", nil, "-n"); !strings.Contains(out, "COMPOSE_PROFILES=bundled ") {
		t.Fatalf("default compose-down:\n%s", out)
	}
	if out, _ := e.make("compose-down", nil, "-n", "COMPOSE_PROFILES="); !strings.Contains(out, "COMPOSE_PROFILES= ") {
		t.Fatalf("explicit empty profiles:\n%s", out)
	}
	if out, code := e.make("bootstrap", nil, "POSTGRES_INSTANCES=2"); code != 0 {
		t.Fatalf("apply: exit %d\n%s", code, out)
	}
	rec := "COMPOSE_PROFILES=bundled-postgres,bundled-postgres-booru,bundled-nats "
	for _, target := range []string{"compose-down", "compose-up"} {
		out, _ := e.make(target, nil, "-n")
		if !strings.Contains(out, rec) {
			t.Fatalf("%s does not use the recorded profiles:\n%s", target, out)
		}
		if target == "compose-up" && !strings.Contains(out, "bootstrap.sh check") {
			t.Fatalf("compose-up does not check the recorded topology:\n%s", out)
		}
	}
	// secrets-init writes into the configured secrets directory.
	if out, _ := e.make("secrets-init", nil, "-n"); !strings.Contains(out, e.secrets) {
		t.Fatalf("secrets-init dir:\n%s", out)
	}
}

// Processing roles receive only their own BOOELUO_<MODULE>_POSTGRES_* and
// never BOOELUO_BOORU_POSTGRES_* / BOOELUO_BOORU_MIGRATION_*; migrate gets no
// module override. api (read-only BFF), worker-ingestion and worker-metadata
// receive the Booru HTTP client variables (never a direct API key).
func TestProcessingEnvPassThrough(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	fields := []string{"HOST", "PORT", "DATABASE", "USER", "SCHEMA", "SSLMODE", "SSLROOTCERT", "SSLCERT", "SSLKEY",
		"SSLROOTCERT_PEM", "SSLCERT_PEM", "SSLKEY_PEM", "TLS_DIR", "CNPG_SECRET_DIR", "PASSWORD_FILE", "MAX_CONNS"}
	modules := map[string]string{"api": "API", "coordinator": "COORDINATOR", "outbox": "OUTBOX", "worker-embedding": "EMBEDDING",
		"worker-ingestion": "INGESTION", "worker-metadata": "METADATA"}
	all := []string{"API", "COORDINATOR", "OUTBOX", "EMBEDDING", "INGESTION", "METADATA"}
	booruClients := []string{"api", "worker-ingestion", "worker-metadata"}
	extra := map[string]string{}
	for _, m := range append(all, "BOORU", "BOORU_MIGRATION") {
		for _, f := range fields {
			extra["BOOELUO_"+m+"_POSTGRES_"+f] = "v-" + m + "-" + f
		}
	}
	extra["BOOELUO_BOORU_POSTGRES_PASSWORD"] = "v-booru-password"
	extra["BOOELUO_API_POSTGRES_PASSWORD"] = "v-api-password"
	client := []string{"ENABLED", "ADAPTER", "INSTANCE_ID", "ENDPOINT", "PUBLIC_URL", "AUTH_USERNAME", "AUTH_API_KEY_FILE",
		"HTTP_CONNECT_TIMEOUT", "HTTP_REQUEST_TIMEOUT", "HTTP_UPLOAD_TIMEOUT", "HTTP_MAX_UPLOAD_BYTES",
		"HTTP_MAX_ORIGINAL_BYTES", "HTTP_MAX_RESPONSE_BYTES", "TLS_CA_FILE", "TLS_SERVER_NAME"}
	for _, f := range client {
		extra["BOOELUO_BOORU_"+f] = "c-" + f
	}
	extra["BOOELUO_BOORU_AUTH_API_KEY"] = "v-direct-api-key"
	extra["BOOELUO_BOORU_TLS_CA"] = "v-direct-ca"
	doc := renderJSON(t, e, "bundled-postgres,bundled-postgres-booru,bundled-nats,ingestion,metadata", extra)
	for _, svc := range booruClients {
		if _, ok := doc["services"].(map[string]any)[svc]; !ok {
			t.Fatalf("%s not rendered with its profile", svc)
		}
	}
	for _, svc := range services(doc) {
		env := serviceEnv(doc, svc)
		for k, v := range env {
			if strings.HasPrefix(k, "BOOELUO_BOORU_") {
				name := strings.TrimPrefix(k, "BOOELUO_BOORU_")
				if !slices.Contains(booruClients, svc) || !slices.Contains(client, name) {
					t.Errorf("%s receives %s", svc, k)
				} else if v != "c-"+name {
					t.Errorf("%s: %s = %v, want passed through", svc, k, v)
				}
			}
			if s, ok := v.(string); ok && strings.Contains(s, "v-BOORU") || v == "v-booru-password" ||
				v == "v-direct-api-key" || v == "v-direct-ca" {
				t.Errorf("%s receives a Booru value in %s", svc, k)
			}
			if strings.HasSuffix(k, "_POSTGRES_PASSWORD") && k != "BOOELUO_POSTGRES_PASSWORD" {
				t.Errorf("%s receives direct password %s", svc, k)
			}
		}
		own := modules[svc]
		for _, m := range all {
			for _, f := range fields {
				k := "BOOELUO_" + m + "_POSTGRES_" + f
				v, ok := env[k]
				if m == own {
					if !ok || v != "v-"+m+"-"+f {
						t.Errorf("%s: %s = %v, want passed through", svc, k, v)
					}
				} else if ok {
					t.Errorf("%s receives foreign %s", svc, k)
				}
			}
		}
	}
	for _, svc := range booruClients {
		for _, f := range client {
			if _, ok := serviceEnv(doc, svc)["BOOELUO_BOORU_"+f]; !ok {
				t.Errorf("%s lacks BOOELUO_BOORU_%s", svc, f)
			}
		}
	}
	// Unset pass-through variables stay unset (null), so the loader sees no
	// module override by default.
	doc = renderJSON(t, e, "bundled,ingestion,metadata", nil)
	for svc, m := range modules {
		if v := serviceEnv(doc, svc)["BOOELUO_"+m+"_POSTGRES_HOST"]; v != nil {
			t.Errorf("%s: default BOOELUO_%s_POSTGRES_HOST = %v, want unset", svc, m, v)
		}
	}
	// Processing roles never mount the Booru database secret.
	for _, svc := range services(doc) {
		b, _ := json.Marshal(doc["services"].(map[string]any)[svc])
		if svc != "postgres-booru" && strings.Contains(string(b), "booru_postgres_password") {
			t.Errorf("%s mounts booru_postgres_password", svc)
		}
	}
}

// worker-ingestion: opt-in profile, one replica, the worker hardening and
// limits, staging read-only, runtime login, loopback readiness, and the
// service API key as its only Booru secret. In both overlay combinations,
// the API may mount only the service key for its read-only BFF; other
// Processing roles get no Booru secrets. Moebooru services never receive
// the Processing secrets.
func TestIngestionWorkerService(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	if svcs := services(renderJSON(t, e, "bundled", nil)); slices.Contains(svcs, "worker-ingestion") {
		t.Fatalf("worker-ingestion rendered without its profile: %v", svcs)
	}
	for _, files := range [][]string{{"deploy/compose.yaml"}, {"deploy/compose.yaml", "deploy/compose.booru.yaml"}} {
		doc := renderFiles(t, e, "bundled,booru,booru-provision,ingestion", files...)
		svc := doc["services"].(map[string]any)["worker-ingestion"].(map[string]any)
		emb := doc["services"].(map[string]any)["worker-embedding"].(map[string]any)
		if p := fmt.Sprint(svc["profiles"]); p != "[ingestion]" {
			t.Errorf("%v: profiles = %s", files, p)
		}
		if img, _ := svc["image"].(string); !strings.HasPrefix(img, "localhost/booeluo/processing-worker-ingestion:") || strings.HasSuffix(img, ":latest") {
			t.Errorf("%v: image = %s", files, img)
		}
		if b := svc["build"].(map[string]any); fmt.Sprint(b["args"]) != "map[SERVICE:worker-ingestion]" {
			t.Errorf("%v: build args = %v", files, b["args"])
		}
		for _, k := range []string{"read_only", "cap_drop", "security_opt", "restart", "healthcheck", "deploy", "stop_grace_period", "networks"} {
			if fmt.Sprint(svc[k]) != fmt.Sprint(emb[k]) {
				t.Errorf("%v: %s = %v, worker-embedding has %v", files, k, svc[k], emb[k])
			}
		}
		if r := svc["deploy"].(map[string]any)["replicas"]; r != nil && fmt.Sprint(r) != "1" {
			t.Errorf("%v: replicas = %v", files, r)
		}
		var staging bool
		for _, v := range svc["volumes"].([]any) {
			m := v.(map[string]any)
			if m["source"] == "staging" {
				staging = m["target"] == "/var/lib/booeluo/staging" && m["read_only"] == true
			}
			if m["source"] == "staging" && m["read_only"] != true {
				t.Errorf("%v: staging mounted writable", files)
			}
		}
		if !staging {
			t.Errorf("%v: staging volume not mounted read-only", files)
		}
		env := serviceEnv(doc, "worker-ingestion")
		if env["BOOELUO_HEALTH_LISTEN_ADDRESS"] != "127.0.0.1:9104" || env["BOOELUO_POSTGRES_PASSWORD_FILE"] != "/run/secrets/postgres_password" ||
			env["BOOELUO_POSTGRES_USER"] != nil {
			t.Errorf("%v: env = %v", files, env)
		}
		if got := strings.Join(secretSources(doc, "worker-ingestion"), ","); got != "moebooru_service_api_key,nats_ca_crt,nats_worker_ingestion_crt,nats_worker_ingestion_key,postgres_app_password" {
			t.Errorf("%v: worker-ingestion mounts %s", files, got)
		}
		if got := secretAt(doc, "api", "moebooru_service_api_key"); got != "moebooru_service_api_key" {
			t.Errorf("%v: api lacks the Booru service key: %q", files, got)
		}
		for name := range doc["services"].(map[string]any) {
			for _, sec := range secretSources(doc, name) {
				moebooru := strings.HasPrefix(name, "moebooru")
				switch {
				case name == "worker-ingestion":
				case name == "api" && sec == "moebooru_service_api_key":
				case !moebooru && (strings.HasPrefix(sec, "moebooru_") || strings.HasPrefix(sec, "booru_")) && !(name == "postgres-booru" && sec == "booru_postgres_password"):
					t.Errorf("%v: %s mounts %s", files, name, sec)
				case moebooru && (sec == "postgres_app_password" || sec == "postgres_migrator_password" || strings.HasPrefix(sec, "nats_") || strings.HasPrefix(sec, "api_")):
					t.Errorf("%v: %s mounts %s", files, name, sec)
				}
			}
		}
		src := doc["secrets"].(map[string]any)["moebooru_service_api_key"].(map[string]any)["file"].(string)
		if filepath.Base(src) != "moebooru_service_api_key" || !strings.HasPrefix(src, e.secrets) {
			t.Errorf("%v: moebooru_service_api_key file = %s", files, src)
		}
	}
}

// worker-metadata: opt-in profile, one replica, the hardening, limits and
// health check of worker-ingestion, runtime login, loopback readiness, no
// image input mounts, and the service API key as its only Booru secret.
// Rendering the metadata profile leaves every other service unchanged.
func TestMetadataWorkerService(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for _, p := range []string{"bundled", "bundled,ingestion"} {
		if svcs := services(renderJSON(t, e, p, nil)); slices.Contains(svcs, "worker-metadata") {
			t.Fatalf("worker-metadata rendered without its profile (%s): %v", p, svcs)
		}
	}
	for _, files := range [][]string{{"deploy/compose.yaml"}, {"deploy/compose.yaml", "deploy/compose.booru.yaml"}} {
		without := renderFiles(t, e, "bundled,booru,booru-provision,ingestion", files...)
		doc := renderFiles(t, e, "bundled,booru,booru-provision,ingestion,metadata", files...)
		svc := doc["services"].(map[string]any)["worker-metadata"].(map[string]any)
		ing := doc["services"].(map[string]any)["worker-ingestion"].(map[string]any)
		if p := fmt.Sprint(svc["profiles"]); p != "[metadata]" {
			t.Errorf("%v: profiles = %s", files, p)
		}
		if img, _ := svc["image"].(string); !strings.HasPrefix(img, "localhost/booeluo/processing-worker-metadata:") || strings.HasSuffix(img, ":latest") {
			t.Errorf("%v: image = %s", files, img)
		}
		if b := svc["build"].(map[string]any); fmt.Sprint(b["args"]) != "map[SERVICE:worker-metadata]" {
			t.Errorf("%v: build args = %v", files, b["args"])
		}
		for _, k := range []string{"read_only", "cap_drop", "security_opt", "restart", "healthcheck", "deploy", "stop_grace_period", "networks", "depends_on", "user"} {
			if fmt.Sprint(svc[k]) != fmt.Sprint(ing[k]) {
				t.Errorf("%v: %s = %v, worker-ingestion has %v", files, k, svc[k], ing[k])
			}
		}
		if r := svc["deploy"].(map[string]any)["replicas"]; r != nil && fmt.Sprint(r) != "1" {
			t.Errorf("%v: replicas = %v", files, r)
		}
		// Only the configuration file, read-only; no staging or fixture
		// mount (the worker never reads image inputs).
		vols := svc["volumes"].([]any)
		if len(vols) != 1 || vols[0].(map[string]any)["target"] != "/etc/booeluo/config.yaml" || vols[0].(map[string]any)["read_only"] != true {
			t.Errorf("%v: volumes = %v", files, vols)
		}
		env := serviceEnv(doc, "worker-metadata")
		if env["BOOELUO_HEALTH_LISTEN_ADDRESS"] != "127.0.0.1:9105" || env["BOOELUO_POSTGRES_PASSWORD_FILE"] != "/run/secrets/postgres_password" ||
			env["BOOELUO_POSTGRES_USER"] != nil {
			t.Errorf("%v: env = %v", files, env)
		}
		for _, k := range []string{"BOOELUO_METADATA_WORKER_CONCURRENCY", "BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT",
			"BOOELUO_METADATA_WORKER_RETRY_BACKOFF_BASE"} {
			if _, ok := env[k]; !ok {
				t.Errorf("%v: %s not passed through", files, k)
			}
		}
		for k := range env {
			if strings.HasPrefix(k, "BOOELUO_INGESTION_") || strings.HasPrefix(k, "BOOELUO_WORKER_") ||
				strings.HasPrefix(k, "BOOELUO_BOORU_POSTGRES_") || strings.HasPrefix(k, "BOOELUO_BOORU_MIGRATION_") {
				t.Errorf("%v: worker-metadata receives %s", files, k)
			}
		}
		if got := strings.Join(secretSources(doc, "worker-metadata"), ","); got != "moebooru_service_api_key,nats_ca_crt,nats_worker_metadata_crt,nats_worker_metadata_key,postgres_app_password" {
			t.Errorf("%v: worker-metadata mounts %s", files, got)
		}
		if got := secretAt(doc, "worker-metadata", "postgres_password"); got != "postgres_app_password" {
			t.Errorf("%v: /run/secrets/postgres_password comes from %q", files, got)
		}
		if got := secretAt(doc, "api", "moebooru_service_api_key"); got != "moebooru_service_api_key" {
			t.Errorf("%v: api lacks the Booru service key: %q", files, got)
		}
		for name := range doc["services"].(map[string]any) {
			for _, sec := range secretSources(doc, name) {
				moebooru := strings.HasPrefix(name, "moebooru")
				switch {
				case name == "worker-ingestion" || name == "worker-metadata":
				case name == "api" && sec == "moebooru_service_api_key":
				case !moebooru && (strings.HasPrefix(sec, "moebooru_") || strings.HasPrefix(sec, "booru_")) && !(name == "postgres-booru" && sec == "booru_postgres_password"):
					t.Errorf("%v: %s mounts %s", files, name, sec)
				case moebooru && (sec == "postgres_app_password" || sec == "postgres_migrator_password" || strings.HasPrefix(sec, "nats_") || strings.HasPrefix(sec, "api_")):
					t.Errorf("%v: %s mounts %s", files, name, sec)
				}
			}
		}
		// Every other service renders identically with and without the
		// metadata profile.
		for name, v := range without["services"].(map[string]any) {
			a, _ := json.Marshal(v)
			b, _ := json.Marshal(doc["services"].(map[string]any)[name])
			if !bytes.Equal(a, b) {
				t.Errorf("%v: %s changes with the metadata profile", files, name)
			}
		}
	}
	// The TLS overlay mounts the TLS directory read-only into worker-metadata.
	e.extraEnv["BOOELUO_TLS_DIR"] = filepath.Join(e.dir, "tls")
	doc := renderFiles(t, e, "bundled,metadata", "deploy/compose.yaml", "deploy/compose.tls.yaml")
	var tls bool
	for _, v := range doc["services"].(map[string]any)["worker-metadata"].(map[string]any)["volumes"].([]any) {
		m := v.(map[string]any)
		tls = tls || m["target"] == "/run/tls" && m["read_only"] == true
	}
	if !tls {
		t.Error("compose.tls.yaml does not mount /run/tls into worker-metadata")
	}
}

// writeSecrets creates non-empty secret files, as an operator restoring them
// would.
func writeSecrets(t *testing.T, dir string, names ...string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if err := os.WriteFile(filepath.Join(dir, n), []byte("restored-"+n+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// An empty secret file is refused instead of being kept forever, and a
// secret is never regenerated next to an initialized volume.
func TestSecretSafety(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	writeSecrets(t, e.secrets, "nats_jetstream_key")
	if err := os.WriteFile(filepath.Join(e.secrets, "postgres_password"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := e.make("bootstrap", nil)
	if code == 0 || !strings.Contains(out, "postgres_password exists but is empty") || len(e.upCalls()) != 0 || exists(e.state) {
		t.Fatalf("empty secret: exit %d\n%s", code, out)
	}
	// A recorded topology whose booru secret disappeared is refused.
	e2 := newEnv(t)
	if out, code := e2.make("bootstrap", nil, "POSTGRES_INSTANCES=2"); code != 0 {
		t.Fatalf("apply 2/1: exit %d\n%s", code, out)
	}
	if err := os.Remove(filepath.Join(e2.secrets, "booru_postgres_password")); err != nil {
		t.Fatal(err)
	}
	ups := len(e2.upCalls())
	out, code = e2.make("bootstrap", nil)
	if code == 0 || !strings.Contains(out, "booru_postgres_password is missing but volume "+e2.project+"_postgres-booru-data is already initialized") ||
		exists(filepath.Join(e2.secrets, "booru_postgres_password")) || len(e2.upCalls()) != ups {
		t.Fatalf("missing secret next to volume: exit %d\n%s", code, out)
	}
}

// An engine that cannot answer is an error, never "no volumes".
func TestVolumeInspectFailureAborts(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	out, code := e.make("bootstrap", map[string]string{"FAKE_VOLUME_ERROR": "Cannot connect to the engine"})
	if code == 0 || !strings.Contains(out, "cannot inspect volume") || exists(e.state) || exists(e.secrets) || len(e.upCalls()) != 0 {
		t.Fatalf("exit %d\n%s", code, out)
	}
}

// The same topology-specific gate is mandatory in normal apply and in the
// non-mutating CHECK=1 mode. The fake never delegates a mutating call.
func TestBootstrapDeploymentValidation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	out, code := e.make("bootstrap", nil, "CHECK=1", "POSTGRES_INSTANCES=2", "NATS_INSTANCES=1")
	if code != 0 || !strings.Contains(out, "Validation PASS") || !strings.Contains(out, "CHECK ONLY") {
		t.Fatalf("check-only bootstrap: exit %d\n%s", code, out)
	}
	if exists(e.state) || exists(e.secrets) || exists(e.volumes) || len(e.upCalls()) != 0 {
		t.Fatalf("check-only bootstrap changed resources:\n%s", e.engineLog())
	}
	probes := readFile(t, e.log+".preflight")
	if !strings.Contains(probes, "config --quiet profiles=bundled-postgres,bundled-postgres-booru,bundled-nats") {
		t.Fatalf("gate did not use resolved topology:\n%s", probes)
	}

	e = newEnv(t)
	out, code = e.make("bootstrap", map[string]string{"FAKE_INFO_ERROR": "1"})
	if code == 0 || !strings.Contains(out, "[FAIL] ENG-003") || !strings.Contains(out, "nothing was changed") {
		t.Fatalf("failed engine gate: exit %d\n%s", code, out)
	}
	if exists(e.state) || exists(e.secrets) || exists(e.volumes) || len(e.upCalls()) != 0 {
		t.Fatalf("failed gate reached apply:\n%s", e.engineLog())
	}

	e = newEnv(t)
	out, code = e.make("bootstrap-recover", nil, "CHECK=1")
	if code != 0 || !strings.Contains(out, "explicit recovery") || !strings.Contains(out, "CHECK ONLY") {
		t.Fatalf("check-only recovery: exit %d\n%s", code, out)
	}
	if exists(e.state) || exists(e.secrets) || exists(e.volumes) || len(e.upCalls()) != 0 {
		t.Fatalf("check-only recovery changed resources:\n%s", e.engineLog())
	}
}
