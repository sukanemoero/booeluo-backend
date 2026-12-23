package bootstrap

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// secretSources returns the Compose secret names a rendered service mounts.
func secretSources(doc map[string]any, svc string) []string {
	s, ok := doc["services"].(map[string]any)[svc].(map[string]any)
	if !ok {
		return nil
	}
	var out []string
	list, _ := s["secrets"].([]any)
	for _, x := range list {
		out = append(out, x.(map[string]any)["source"].(string))
	}
	sort.Strings(out)
	return out
}

// secretAt returns the source of the secret a service mounts at target name.
func secretAt(doc map[string]any, svc, target string) string {
	s, _ := doc["services"].(map[string]any)[svc].(map[string]any)
	list, _ := s["secrets"].([]any)
	for _, x := range list {
		m := x.(map[string]any)
		tg, _ := m["target"].(string)
		if tg == "" {
			tg = m["source"].(string)
		}
		if strings.TrimPrefix(tg, "/run/secrets/") == target {
			return m["source"].(string)
		}
	}
	return ""
}

func renderFiles(t *testing.T, e *env, profiles string, files ...string) map[string]any {
	t.Helper()
	args := []string{"deploy/compose-compat.sh", testEngine(), "compose", "--env-file", "/dev/null"}
	for _, f := range files {
		args = append(args, "-f", f)
	}
	args = append(args, "config", "--format", "json")
	cmd := exec.Command("bash", args...)
	cmd.Dir = e.root
	cmd.Env = append(e.environ(nil), "COMPOSE_PROFILES="+profiles)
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

// Each Processing PostgreSQL secret is mounted only where it is needed: the
// administrator secret in postgres and db-provision, the migration secret in
// migrate, the runtime secret in the long-running roles (worker-ingestion and
// worker-metadata included, which additionally get only the Booru service API
// key).
func TestProcessingCredentialSeparation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	doc := renderFiles(t, e, "bundled,provision,ingestion,metadata", "deploy/compose.yaml")
	want := map[string]string{
		"postgres":         "postgres_password",
		"nats":             "nats_ca_crt,nats_jetstream_key,nats_server_crt,nats_server_key",
		"db-provision":     "postgres_app_password,postgres_migrator_password,postgres_password",
		"migrate":          "nats_ca_crt,nats_provision_crt,nats_provision_key,postgres_migrator_password",
		"api":              "api_admin_token,api_client_token,moebooru_service_api_key,postgres_app_password",
		"coordinator":      "postgres_app_password",
		"outbox":           "nats_ca_crt,nats_outbox_crt,nats_outbox_key,postgres_app_password",
		"worker-embedding": "nats_ca_crt,nats_worker_embedding_crt,nats_worker_embedding_key,postgres_app_password",
		"worker-ingestion": "moebooru_service_api_key,nats_ca_crt,nats_worker_ingestion_crt,nats_worker_ingestion_key,postgres_app_password",
		"worker-metadata":  "moebooru_service_api_key,nats_ca_crt,nats_worker_metadata_crt,nats_worker_metadata_key,postgres_app_password",
	}
	for svc, w := range want {
		if got := strings.Join(secretSources(doc, svc), ","); got != w {
			t.Errorf("%s mounts %q, want %q", svc, got, w)
		}
	}
	if u := serviceEnv(doc, "migrate")["BOOELUO_POSTGRES_USER"]; u != "booeluo_migrator" {
		t.Errorf("migrate user = %v", u)
	}
	// Every container reads its own login password at
	// /run/secrets/postgres_password: the migration role's in migrate, the
	// runtime role's in the roles (distinct sources, see above).
	own := map[string]string{"postgres": "postgres_password", "migrate": "postgres_migrator_password",
		"api": "postgres_app_password", "coordinator": "postgres_app_password", "outbox": "postgres_app_password",
		"worker-embedding": "postgres_app_password", "worker-ingestion": "postgres_app_password",
		"worker-metadata": "postgres_app_password"}
	for svc, src := range own {
		if got := secretAt(doc, svc, "postgres_password"); got != src {
			t.Errorf("%s: /run/secrets/postgres_password comes from %q, want %q", svc, got, src)
		}
		if svc == "postgres" {
			continue
		}
		if f := serviceEnv(doc, svc)["BOOELUO_POSTGRES_PASSWORD_FILE"]; f != "/run/secrets/postgres_password" {
			t.Errorf("%s password file = %v", svc, f)
		}
	}
	for _, svc := range []string{"api", "coordinator", "outbox", "worker-embedding", "worker-ingestion", "worker-metadata"} {
		env := serviceEnv(doc, svc)
		// The user comes from the mounted config (booeluo_app) unless the
		// operator passes BOOELUO_POSTGRES_USER.
		if u := env["BOOELUO_POSTGRES_USER"]; u != nil {
			t.Errorf("%s user = %v, want unset (config)", svc, u)
		}
	}
	for _, f := range []string{"deploy/config/booeluo.compose.yaml", "deploy/config/booeluo.local.example.yaml"} {
		b := readFile(t, filepath.Join(e.root, f))
		if !strings.Contains(b, "  user: booeluo_app\n") || strings.Contains(b, "user: booeluo_processing") {
			t.Errorf("%s does not configure the runtime role", f)
		}
	}
	// db-provision is never started by `up` (profile provision only).
	if svcs := services(renderJSON(t, e, "bundled", nil)); strings.Contains(strings.Join(svcs, ","), "db-provision") {
		t.Errorf("db-provision rendered without its profile: %v", svcs)
	}
}

// The legacy overlay restores the superuser wiring, and bootstrap reports it
// loudly.
func TestLegacySuperuserOverlay(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	doc := renderFiles(t, e, "bundled", "deploy/compose.yaml", "deploy/postgres/compose.legacy-superuser.yaml")
	for _, svc := range []string{"migrate", "api", "coordinator", "outbox", "worker-embedding"} {
		env := serviceEnv(doc, svc)
		if env["BOOELUO_POSTGRES_USER"] != "booeluo_processing" || env["BOOELUO_POSTGRES_PASSWORD_FILE"] != "/run/secrets/postgres_legacy_superuser_password" {
			t.Errorf("%s legacy env = %v / %v", svc, env["BOOELUO_POSTGRES_USER"], env["BOOELUO_POSTGRES_PASSWORD_FILE"])
		}
	}
	src := doc["secrets"].(map[string]any)["postgres_legacy_superuser_password"].(map[string]any)["file"].(string)
	if filepath.Base(src) != "postgres_password" {
		t.Errorf("legacy secret file = %s", src)
	}
	cmd := exec.Command(filepath.Join(e.root, "deploy", "bootstrap.sh"), "plan")
	cmd.Dir = e.root
	cmd.Env = append(e.environ(nil), "CONTAINER_ENGINE="+e.engine,
		"COMPOSE="+e.engine+" compose -f deploy/compose.yaml -f deploy/postgres/compose.legacy-superuser.yaml")
	b, err := cmd.CombinedOutput()
	out, code := string(b), 0
	if err != nil {
		code = 1
	}
	if code != 0 || !strings.Contains(out, "warning: LEGACY SUPERUSER MODE: migrate api coordinator outbox worker-embedding") {
		t.Fatalf("legacy plan: exit %d\n%s", code, out)
	}
	// Without the overlay there is no such warning and the plan names the
	// migration and runtime roles.
	out, code = e.script("plan", nil)
	if code != 0 || strings.Contains(out, "LEGACY") || !strings.Contains(out, "migrate: booeluo_migrator [env]") ||
		!strings.Contains(out, "api: booeluo_app [config postgres.user]") {
		t.Fatalf("plan: exit %d\n%s", code, out)
	}
}

// Provisioning runs automatically only on a postgres volume the apply
// initialized; an existing volume gets the explicit hint, never a run.
func TestBootstrapProvisioningOnlyOnNewVolume(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	out, code := e.make("bootstrap", nil)
	if code != 0 {
		t.Fatalf("apply: exit %d\n%s", code, out)
	}
	runs := func() int { return strings.Count(e.engineLog(), "run --rm --no-deps -T db-provision apply") }
	if runs() != 1 || !strings.Contains(out, "role provisioning: automatic") {
		t.Fatalf("first apply: %d provisioning runs\n%s\n%s", runs(), out, e.engineLog())
	}
	for _, n := range []string{"postgres_migrator_password", "postgres_app_password"} {
		v := readFile(t, filepath.Join(e.secrets, n))
		if len(strings.TrimSpace(v)) < 32 || strings.Contains(out, strings.TrimSpace(v)) {
			t.Fatalf("secret %s missing, short or printed", n)
		}
		if v == readFile(t, filepath.Join(e.secrets, "postgres_password")) {
			t.Fatalf("secret %s equals the administrator secret", n)
		}
	}
	out, code = e.make("bootstrap", nil)
	if code != 0 || runs() != 1 || !strings.Contains(out, "not provisioned implicitly; run make processing-db-provision") {
		t.Fatalf("rerun: exit %d, %d runs\n%s", code, runs(), out)
	}

	// An adopted pre-existing volume (e.g. a P0 installation) is never
	// provisioned implicitly; missing role secrets are added (add-only).
	e2 := newEnv(t)
	if err := os.WriteFile(e2.volumes, []byte(e2.project+"_postgres-data\n"+e2.project+"_nats-data\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeSecrets(t, e2.secrets, "postgres_password", "nats_jetstream_key")
	out, code = e2.make("bootstrap", nil)
	if code != 0 || strings.Contains(e2.engineLog(), "db-provision") || !strings.Contains(out, "ADOPT_OWNER=booeluo_processing") {
		t.Fatalf("existing volume: exit %d\n%s\n%s", code, out, e2.engineLog())
	}
	if !exists(filepath.Join(e2.secrets, "postgres_app_password")) || readFile(t, filepath.Join(e2.secrets, "postgres_password")) != "restored-postgres_password\n" {
		t.Fatal("role secrets not added or administrator secret changed")
	}

	// External PostgreSQL: no role secret is generated, nothing provisioned.
	e3 := newEnv(t)
	out, code = e3.make("bootstrap", externals("0", "1"), "POSTGRES_INSTANCES=0")
	if code != 0 || exists(filepath.Join(e3.secrets, "postgres_app_password")) || strings.Contains(e3.engineLog(), "db-provision") ||
		!strings.Contains(out, "postgres_app_password: MISSING (external credential") {
		t.Fatalf("external: exit %d\n%s", code, out)
	}
}

// The Make fragment: its targets render the explicit commands, legacy mode
// warns, and an invalid switch is rejected.
func TestProcessingMakeFragment(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	mk := func(extra map[string]string, args ...string) (string, int) {
		cmd := exec.Command("make", append([]string{"-s", "--no-print-directory", "-C", e.root, "-f", "Makefile", "-f", "deploy/postgres/processing.mk",
			"CONTAINER_ENGINE=" + e.engine}, args...)...)
		cmd.Env = e.environ(extra)
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		err := cmd.Run()
		if ee, ok := err.(*exec.ExitError); ok {
			return out.String(), ee.ExitCode()
		}
		return out.String(), 0
	}
	out, code := mk(nil, "-n", "processing-db-provision", "ADOPT_OWNER=booeluo_processing")
	if code != 0 || !strings.Contains(out, "BOOELUO_PROVISION_ADOPT_OWNER='booeluo_processing'") || !strings.Contains(out, "run --rm --no-deps -T db-provision apply") {
		t.Fatalf("provision: exit %d\n%s", code, out)
	}
	out, code = mk(nil, "-n", "processing-db-check")
	if code != 0 || !strings.Contains(out, "db-provision check") {
		t.Fatalf("check: exit %d\n%s", code, out)
	}
	out, code = mk(nil, "-n", "compose-up", "BOOELUO_LEGACY_SUPERUSER=1")
	if code != 0 || !strings.Contains(out, "WARNING: BOOELUO_LEGACY_SUPERUSER=1") || !strings.Contains(out, "-f deploy/postgres/compose.legacy-superuser.yaml") {
		t.Fatalf("legacy: exit %d\n%s", code, out)
	}
	if out, code := mk(nil, "-n", "compose-up", "BOOELUO_LEGACY_SUPERUSER=yes"); code == 0 || !strings.Contains(out, "must be 1 or unset") {
		t.Fatalf("invalid legacy switch: exit %d\n%s", code, out)
	}
	if out, _ := mk(nil, "-n", "compose-up"); strings.Contains(out, "compose.legacy-superuser.yaml") || !strings.Contains(out, "db-provision check") {
		t.Fatalf("legacy overlay without the switch:\n%s", out)
	}
	// Secrets: add-only.
	if out, code := mk(nil, "processing-db-secrets"); code != 0 || !strings.Contains(out, "created") {
		t.Fatalf("secrets: exit %d\n%s", code, out)
	}
	before := readFile(t, filepath.Join(e.secrets, "postgres_app_password"))
	if out, code := mk(nil, "processing-db-secrets"); code != 0 || !strings.Contains(out, "exists, keeping it") ||
		readFile(t, filepath.Join(e.secrets, "postgres_app_password")) != before {
		t.Fatalf("secrets rerun: exit %d\n%s", code, out)
	}
}
