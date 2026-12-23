package bootstrap

import (
	"strings"
	"testing"
)

// The fake engine creates the volumes and fails its first up. The explicit
// recovery must preserve secrets, recreate only the selected infrastructure,
// provision locally without adopting a prior owner, and record state last.
func TestInterruptedBootstrapRecovery(t *testing.T) {
	e := newEnv(t)
	out, code := e.make("bootstrap", map[string]string{"FAKE_UP_ERROR": "simulated unhealthy"})
	if code == 0 || exists(e.state) || !strings.Contains(out, "make bootstrap-recover") {
		t.Fatalf("interrupted bootstrap: exit %d\n%s", code, out)
	}
	before := map[string]string{}
	for _, name := range []string{"postgres_password", "postgres_migrator_password", "postgres_app_password", "nats_jetstream_key"} {
		before[name] = readFile(t, e.secrets+"/"+name)
	}
	if strings.Contains(e.engineLog(), "db-provision apply") {
		t.Fatal("provisioned an unhealthy server")
	}
	out, code = e.make("bootstrap-recover", nil)
	if code != 0 || !exists(e.state) || !strings.Contains(out, "recovering local Processing database roles") {
		t.Fatalf("recovery: exit %d\n%s", code, out)
	}
	log := e.engineLog()
	for _, want := range []string{"--force-recreate --no-deps postgres nats", "-e PROVISION_HOST=postgres -e PROVISION_PORT=5432 -e PROVISION_ADOPT_OWNER= db-provision apply"} {
		if !strings.Contains(log, want) {
			t.Fatalf("missing %q in engine log:\n%s", want, log)
		}
	}
	if strings.Contains(log, " down") || strings.Contains(log, "volume rm") {
		t.Fatalf("destructive recovery:\n%s", log)
	}
	for name, value := range before {
		if got := readFile(t, e.secrets+"/"+name); got != value {
			t.Fatalf("recovery changed %s", name)
		}
		if strings.Contains(out, strings.TrimSpace(value)) {
			t.Fatalf("recovery printed %s", name)
		}
	}
	ups := len(e.upCalls())
	out, code = e.make("bootstrap-recover", nil)
	if code == 0 || len(e.upCalls()) != ups || !strings.Contains(out, "recorded topology already exists") {
		t.Fatalf("recovery of an established installation: exit %d\n%s", code, out)
	}
}

func TestRecoveryCannotProvisionExternalDatabase(t *testing.T) {
	e := newEnv(t)
	out, code := e.make("bootstrap-recover", externals("0", "1"), "POSTGRES_INSTANCES=0", "NATS_INSTANCES=1")
	if code != 0 || strings.Contains(e.engineLog(), "db-provision") || exists(e.secrets+"/postgres_password") {
		t.Fatalf("external recovery: exit %d\n%s", code, out)
	}
}

func TestDeploymentSharedBindLabels(t *testing.T) {
	e := newEnv(t)
	doc := renderFiles(t, e, "bundled,provision,booru,booru-provision,semantic,ingestion,metadata", "deploy/compose.yaml", "deploy/compose.ai.yaml", "deploy/compose.booru.yaml")
	services := doc["services"].(map[string]any)
	count := 0
	for name, value := range services {
		svc := value.(map[string]any)
		volumes, _ := svc["volumes"].([]any)
		for _, v := range volumes {
			mount := v.(map[string]any)
			bind, _ := mount["bind"].(map[string]any)
			if mount["type"] != "bind" {
				if bind != nil && bind["selinux"] != nil {
					t.Errorf("%s: SELinux bind option on named volume", name)
				}
				continue
			}
			count++
			if mount["read_only"] != true || bind["selinux"] != "z" || bind["create_host_path"] == true {
				t.Errorf("%s: unsafe or missing bind options: %+v", name, mount)
			}
		}
	}
	if count < 6 {
		t.Fatalf("expected actual host bind mounts, got %d", count)
	}
}
