package bootstrap

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Live bootstrap run against the real container engine. Gated by
// BOOELUO_BOOTSTRAP_LIVE=1. Inputs:
//
//	BOOELUO_BOOTSTRAP_LIVE_PROJECT    Compose project prefix, must match booeluo-<name>
//	                                  and must not be the default project booeluo
//	                                  (default booeluo-b1boot); "-pg1"/"-pg2" are appended
//	BOOELUO_BOOTSTRAP_LIVE_PORT_BASE  first of six loopback host ports (default 56400)
//	BOOELUO_BOOTSTRAP_LIVE_DIR        directory for state files and secrets (default: a
//	                                  test temporary directory)
//	BOOELUO_BOOTSTRAP_TEST_ENGINE     engine CLI (default podman)
//
// Only the infrastructure servers are started (bootstrap never starts the
// roles). Each project is removed with `down -v` (its own volumes only) at
// the end, also on failure.

var liveProject = regexp.MustCompile(`^booeluo-[a-z0-9][a-z0-9-]*$`)

type live struct {
	t        *testing.T
	root     string
	engine   string
	project  string
	state    string
	secrets  string
	pgPort   int
	bPort    int
	natsPort int
}

func (l *live) env(extra ...string) []string {
	vars := append(baseEnv(),
		"COMPOSE_PROJECT_NAME="+l.project,
		"BOOELUO_BOOTSTRAP_STATE="+l.state,
		"BOOELUO_SECRETS_DIR="+l.secrets,
		"BOOELUO_POSTGRES_HOST_PORT="+strconv.Itoa(l.pgPort),
		"BOOELUO_BOORU_POSTGRES_HOST_PORT="+strconv.Itoa(l.bPort),
		"BOOELUO_NATS_HOST_PORT="+strconv.Itoa(l.natsPort),
		"BOOELUO_API_HOST_PORT="+strconv.Itoa(l.natsPort+1),
	)
	return append(vars, extra...)
}

func (l *live) run(name string, args []string, extra ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = l.root
	cmd.Env = l.env(extra...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

func (l *live) make(target string, cli ...string) (string, error) {
	args := append([]string{"-s", "--no-print-directory", "-C", l.root, target,
		"DOTENV_FILE=/dev/null", "CONTAINER_ENGINE=" + l.engine, "COMPOSE=bash deploy/compose-compat.sh " + l.engine + " compose --env-file /dev/null -f deploy/compose.yaml"}, cli...)
	return l.run("make", args)
}

func (l *live) inspect(kind, name, format string) string {
	out, err := exec.Command(l.engine, kind, "inspect", "--format", format, name).Output()
	if err != nil {
		l.t.Fatalf("%s inspect %s: %v", kind, name, err)
	}
	return strings.TrimSpace(string(out))
}

func (l *live) waitHealthy(containers []string) {
	deadline := time.Now().Add(3 * time.Minute)
	for _, c := range containers {
		for {
			h := l.inspect("container", c, "{{.State.Health.Status}}")
			if h == "healthy" {
				break
			}
			if time.Now().After(deadline) {
				l.t.Fatalf("%s health = %s", c, h)
			}
			time.Sleep(2 * time.Second)
		}
	}
}

// snapshot captures secret digests, volume creation times and container IDs.
func (l *live) snapshot(secrets, volumes, containers []string) map[string]string {
	s := map[string]string{}
	for _, n := range secrets {
		b, err := os.ReadFile(filepath.Join(l.secrets, n))
		if err != nil {
			l.t.Fatal(err)
		}
		s["secret:"+n] = fmt.Sprintf("%x", sha256.Sum256(b))
	}
	for _, v := range volumes {
		s["volume:"+v] = l.inspect("volume", v, "{{.CreatedAt}}")
	}
	for _, c := range containers {
		s["container:"+c] = l.inspect("container", c, "{{.Id}}")
	}
	return s
}

func TestBootstrapLive(t *testing.T) {
	if os.Getenv("BOOELUO_BOOTSTRAP_LIVE") != "1" {
		t.Skip("BOOELUO_BOOTSTRAP_LIVE=1 is required (starts disposable PostgreSQL/NATS containers)")
	}
	requireTools(t)
	prefix := os.Getenv("BOOELUO_BOOTSTRAP_LIVE_PROJECT")
	if prefix == "" {
		prefix = "booeluo-b1boot"
	}
	if !liveProject.MatchString(prefix) || prefix == "booeluo" {
		t.Fatalf("BOOELUO_BOOTSTRAP_LIVE_PROJECT=%q must match booeluo-<name> (never the default project)", prefix)
	}
	base := 56400
	if v := os.Getenv("BOOELUO_BOOTSTRAP_LIVE_PORT_BASE"); v != "" {
		var err error
		if base, err = strconv.Atoi(v); err != nil || base < 1024 || base > 65000 {
			t.Fatalf("BOOELUO_BOOTSTRAP_LIVE_PORT_BASE=%q", v)
		}
	}
	dir := os.Getenv("BOOELUO_BOOTSTRAP_LIVE_DIR")
	if dir == "" {
		dir = t.TempDir()
	}

	for i, pg := range []string{"1", "2"} {
		t.Run("pg"+pg, func(t *testing.T) {
			l := &live{t: t, root: repoRoot(t), engine: testEngine(), project: prefix + "-pg" + pg,
				state: filepath.Join(dir, "pg"+pg, "bootstrap-state"), secrets: filepath.Join(dir, "pg"+pg, "secrets"),
				pgPort: base + 3*i, bPort: base + 3*i + 1, natsPort: base + 3*i + 2}
			if err := os.MkdirAll(filepath.Dir(l.state), 0o700); err != nil {
				t.Fatal(err)
			}
			// Never register destructive test cleanup against existing resources.
			if exists(l.state) || exists(l.secrets) || exists(l.state+".recovery") {
				t.Fatal("test state/secrets already exist; use a unique test directory")
			}
			for _, args := range [][]string{
				{"ps", "-a", "--filter", "label=com.docker.compose.project=" + l.project, "-q"},
				{"volume", "ls", "--filter", "label=com.docker.compose.project=" + l.project, "-q"},
				{"network", "ls", "--filter", "label=com.docker.compose.project=" + l.project, "-q"},
			} {
				if out, err := l.run(l.engine, args); err != nil || strings.TrimSpace(out) != "" {
					t.Fatalf("test project must be unused: %v\n%s", err, out)
				}
			}
			t.Cleanup(func() {
				if t.Failed() {
					diag, _ := l.run("bash", []string{"deploy/collect-diagnostics.sh", l.project, "60"},
						"CONTAINER_ENGINE="+l.engine)
					t.Logf("failure diagnostics:\n%s", diag)
				}
				out, err := l.run("bash", []string{"deploy/compose-compat.sh", l.engine, "compose", "--env-file", "/dev/null", "-f", "deploy/compose.yaml", "down", "-v"},
					"COMPOSE_PROFILES=bundled-postgres,bundled-postgres-booru,bundled-nats")
				if err != nil {
					t.Errorf("cleanup of %s: %v\n%s", l.project, err, out)
				}
			})

			out, err := l.make("bootstrap-plan", "POSTGRES_INSTANCES="+pg, "NATS_INSTANCES=1")
			t.Logf("plan:\n%s", out)
			if err != nil {
				t.Fatal(err)
			}
			out, err = l.make("bootstrap", "POSTGRES_INSTANCES="+pg, "NATS_INSTANCES=1")
			t.Logf("apply:\n%s", out)
			if err != nil {
				t.Fatal(err)
			}
			applyOut := out
			containers := []string{l.project + "-postgres-1", l.project + "-nats-1"}
			volumes := []string{l.project + "_postgres-data", l.project + "_nats-data"}
			secrets := []string{"postgres_password", "postgres_migrator_password", "postgres_app_password", "nats_jetstream_key", "nats/ca.crt", "nats/server.crt", "nats/server.key"}
			if pg == "2" {
				containers = append(containers, l.project+"-postgres-booru-1")
				volumes = append(volumes, l.project+"_postgres-booru-data")
				secrets = append(secrets, "booru_postgres_password")
			}
			l.waitHealthy(containers)
			// Only the selected servers run in this project.
			ps, _ := exec.Command(l.engine, "ps", "-a", "--filter", "label=com.docker.compose.project="+l.project, "--format", "{{.Names}}").Output()
			if got := strings.Fields(string(ps)); len(got) != len(containers) {
				t.Fatalf("project containers = %v, want %v", got, containers)
			}
			before := l.snapshot(secrets, volumes, containers)

			// Rerun: same secrets, same volumes, containers not recreated.
			out, err = l.make("bootstrap")
			t.Logf("rerun:\n%s", out)
			if err != nil {
				t.Fatal(err)
			}
			// The rerun finds an existing volume: no implicit provisioning.
			if strings.Contains(out, "provision: apply") || !strings.Contains(out, "not provisioned implicitly") {
				t.Errorf("rerun provisioned implicitly or gave no hint")
			}
			l.waitHealthy(containers)
			after := l.snapshot(secrets, volumes, containers)
			for k, v := range before {
				if after[k] != v {
					t.Errorf("%s changed on rerun: %s -> %s", k, v, after[k])
				}
			}

			// A count change is refused and changes nothing.
			other := map[string]string{"1": "2", "2": "1"}[pg]
			out, err = l.make("bootstrap", "POSTGRES_INSTANCES="+other)
			t.Logf("count change:\n%s", out)
			if err == nil || !strings.Contains(out, "REFUSED: count change") {
				t.Fatalf("count change accepted: %v", err)
			}
			final := l.snapshot(secrets, volumes, containers)
			// Compare against the immediately preceding snapshot so a rerun
			// failure cannot be misattributed to a refused count change.
			for k, v := range after {
				if final[k] != v {
					t.Errorf("%s changed by the refused count change", k)
				}
			}
			if pg == "1" {
				if _, err := os.Stat(filepath.Join(l.secrets, "booru_postgres_password")); err == nil {
					t.Error("refused change created booru_postgres_password")
				}
			}

			// Simulate an interrupted first bootstrap with a separate, absent
			// state record for this disposable project. Recovery recreates only
			// infrastructure containers and preserves volumes and credentials.
			oldState := l.state
			l.state = oldState + ".recovery"
			out, err = l.make("bootstrap-recover", "POSTGRES_INSTANCES="+pg, "NATS_INSTANCES=1")
			t.Logf("recovery:\n%s", out)
			if err != nil || !strings.Contains(out, "recovering local Processing database roles") {
				t.Fatalf("recovery: %v\n%s", err, out)
			}
			l.waitHealthy(containers)
			recovered := l.snapshot(secrets, volumes, containers)
			for k, v := range before {
				if !strings.Contains(k, "container:") && recovered[k] != v {
					t.Errorf("%s changed in recovery", k)
				}
			}
			if !exists(l.state) {
				t.Fatal("recovery did not record state")
			}
			l.state = oldState

			// Separate servers: postgres-booru has only its own admin role
			// and no Processing role; postgres has no Booru role. No
			// moebooru database is created by B1.
			psql := func(c, user, db, q string) string {
				cmd := exec.Command(l.engine, "exec", c, "psql", "-h", "127.0.0.1", "-U", user, "-d", db, "-tAc", q)
				var stderr bytes.Buffer
				cmd.Stderr = &stderr // engine warnings stay out of the result
				out, err := cmd.Output()
				if err != nil {
					t.Fatalf("psql %s: %v\n%s", c, err, stderr.String())
				}
				return strings.TrimSpace(string(out))
			}
			// The new postgres volume was provisioned by bootstrap: the
			// migration and runtime roles exist and are no superusers.
			q := "SELECT string_agg(rolname || ':' || rolsuper, ',' ORDER BY rolname) FROM pg_roles WHERE rolname IN ('booeluo_processing','booeluo_migrator','booeluo_app','booru_admin','moebooru')"
			if got := psql(l.project+"-postgres-1", "booeluo_processing", "booeluo_processing", q); got != "booeluo_app:false,booeluo_migrator:false,booeluo_processing:true" {
				t.Errorf("roles on postgres = %q", got)
			}
			if !strings.Contains(applyOut, "provision: apply complete") {
				t.Errorf("first apply did not provision the roles")
			}
			if pg == "2" {
				if got := psql(l.project+"-postgres-booru-1", "booru_admin", "booru_admin", q); got != "booru_admin:true" {
					t.Errorf("roles on postgres-booru = %q", got)
				}
				if got := psql(l.project+"-postgres-booru-1", "booru_admin", "booru_admin", "SELECT count(*) FROM pg_database WHERE datname='moebooru'"); got != "0" {
					t.Errorf("moebooru database exists on postgres-booru")
				}
			}
		})
	}
}
