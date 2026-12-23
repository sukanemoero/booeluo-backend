package config

import (
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

const backendsYAML = validYAML + `nats_backends:
  ai:
    url: nats://nats-b:4222
    user: ai-user
    password_file: /run/secrets/nats_ai_password
    route_revision: 2
    steps: [embedding, embed_image, index, vision]
`

func backendFS(yaml string) fakeFS {
	f := baseFS(yaml)
	f["/run/secrets/nats_ai_password"] = "ai-secret-value\n"
	return f
}

func loadBackends(t *testing.T, role Role, yaml string, env fakeEnv) (*Config, error) {
	t.Helper()
	if env == nil {
		env = fakeEnv{}
	}
	return Load(LoadOptions{Role: role, Path: "/etc/booeluo/config.yaml", LookupEnv: env.lookup, ReadFile: backendFS(yaml).read})
}

func TestNATSBackendsAbsentIsLegacy(t *testing.T) {
	cfg, err := loadRole(t, RoleOutbox, validYAML, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := cfg.RoutePlan()
	if err != nil || p.Named() || p.RouteFor("embedding") != messaging.DefaultRoute() || cfg.NATSBackend() != "default" {
		t.Fatalf("legacy plan = %+v, %v", p.Specs(), err)
	}
}

func TestNATSBackendsWorkerUsesOnlyItsBackend(t *testing.T) {
	// The top-level nats password must not even be resolvable for the
	// worker on the named backend: no inheritance, no reading.
	fs := backendFS(backendsYAML)
	delete(fs, "/run/secrets/nats_password")
	cfg, err := Load(LoadOptions{Role: RoleWorkerEmbedding, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: fs.read})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.NATSBackend() != "ai" || cfg.NATS.URL != "nats://nats-b:4222" || cfg.NATS.User != "ai-user" ||
		cfg.NATS.Password.Reveal() != "ai-secret-value" {
		t.Fatalf("worker connection = %s %s %s", cfg.NATSBackend(), cfg.NATS.URL, cfg.NATS.User)
	}
	if cfg.NATS.ConnectTimeout == 0 || cfg.NATS.MaxReconnects == 0 {
		t.Fatalf("built-in defaults not applied: %+v", cfg.NATS)
	}
	p, _ := cfg.RoutePlan()
	if r := p.RouteFor("embedding"); r.Backend != "ai" || r.Revision != 2 {
		t.Fatalf("route = %+v", r)
	}
	if r := p.RouteFor("ingestion"); r != messaging.DefaultRoute() {
		t.Fatalf("unlisted step route = %+v", r)
	}
}

func TestNATSBackendsNoPartialInheritance(t *testing.T) {
	// A backend without its own password does not inherit nats.password.
	y := strings.Replace(backendsYAML, "    password_file: /run/secrets/nats_ai_password\n", "", 1)
	_, err := loadBackends(t, RoleWorkerEmbedding, y, nil)
	if err == nil || !strings.Contains(err.Error(), "password") {
		t.Fatalf("missing backend password = %v", err)
	}
	// The default's environment variables do not apply to the backend.
	_, err = loadBackends(t, RoleWorkerEmbedding, y, fakeEnv{"BOOELUO_NATS_PASSWORD": "x"})
	if err == nil {
		t.Fatal("default env password leaked into the named backend")
	}
	// Its own variable does.
	cfg, err := loadBackends(t, RoleWorkerEmbedding, y, fakeEnv{"BOOELUO_NATS_BACKENDS_AI_PASSWORD": "from-env"})
	if err != nil || cfg.NATS.Password.Reveal() != "from-env" {
		t.Fatalf("backend env = %v", err)
	}
	// TLS material is not inherited either: a tls:// backend without its
	// own TLS block uses the system trust store, never nats.tls.
	y2 := strings.Replace(backendsYAML, "url: nats://nats-b:4222", "url: tls://nats-b:4222", 1)
	cfg, err = loadBackends(t, RoleWorkerEmbedding, y2, fakeEnv{"BOOELUO_NATS_TLS_CA_FILE": "/run/tls/ca.pem"})
	if err != nil || !cfg.NATS.TLSEnabled() || !cfg.NATS.TLS.Material.Empty() {
		t.Fatalf("backend TLS = %+v, %v", cfg.NATS.TLS, err)
	}
}

func TestNATSBackendsOutboxResolvesAll(t *testing.T) {
	cfg, err := loadBackends(t, RoleOutbox, backendsYAML, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NATS.URL != "nats://nats:4222" || cfg.NATS.Password.Reveal() != "nats-secret-value" {
		t.Fatalf("outbox default = %+v", cfg.NATS.URL)
	}
	ai, ok := cfg.NamedBackend("ai")
	if !ok || ai.Password.Reveal() != "ai-secret-value" || ai.URL != "nats://nats-b:4222" {
		t.Fatalf("outbox ai = %+v %v", ai.URL, ok)
	}
	if got := cfg.ResolvedBackends(); len(got) != 1 || got[0] != "ai" {
		t.Fatalf("resolved = %v", got)
	}
	out, err := cfg.Effective()
	if err != nil || strings.Contains(string(out), "ai-secret-value") || strings.Contains(string(out), "nats-secret-value") {
		t.Fatalf("effective leaks a secret: %v", err)
	}
}

func TestNATSBackendsCoordinatorShapeOnly(t *testing.T) {
	fs := backendFS(backendsYAML)
	delete(fs, "/run/secrets/nats_ai_password")
	cfg, err := Load(LoadOptions{Role: RoleCoordinator, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: fs.read})
	if err != nil {
		t.Fatalf("coordinator must not need backend credentials: %v", err)
	}
	if _, ok := cfg.NamedBackend("ai"); ok || cfg.NATSBackends["ai"].URL != "" {
		t.Fatal("coordinator holds an unresolved connection")
	}
	p, err := cfg.RoutePlan()
	if err != nil || p.RouteFor("vision") != (messaging.Route{Backend: "ai", Revision: 2}) {
		t.Fatalf("coordinator plan = %v", err)
	}
}

func TestNATSBackendsInvalid(t *testing.T) {
	cases := []struct{ name, yaml, want string }{
		{"default name", strings.Replace(backendsYAML, "  ai:\n", "  default:\n", 1), "must not be"},
		{"bad name", strings.Replace(backendsYAML, "  ai:\n", "  AI:\n", 1), "name must match"},
		{"no steps", strings.Replace(backendsYAML, "    steps: [embedding, embed_image, index, vision]\n", "", 1), "at least one step"},
		{"bad step", strings.Replace(backendsYAML, "[embedding, embed_image, index, vision]", "[Vision]", 1), "not a valid step"},
		{"duplicate step", backendsYAML + `  ai2:
    url: nats://nats-c:4222
    user: u
    password_file: /run/secrets/nats_ai_password
    steps: [vision]
`, "already routed"},
		{"bad revision", strings.Replace(backendsYAML, "route_revision: 2", "route_revision: -1", 1), "route_revision"},
		{"embedded credentials", strings.Replace(backendsYAML, "nats://nats-b:4222", "nats://u:p@nats-b:4222", 1), "credentials"},
		{"unknown key", strings.Replace(backendsYAML, "    route_revision: 2\n", "    route_revison: 2\n", 1), "route_revison"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := loadBackends(t, RoleOutbox, c.yaml, nil)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
			if err != nil && strings.Contains(err.Error(), "ai-secret-value") {
				t.Fatal("error leaks a secret")
			}
		})
	}
	// Ingestion and verify_stored must share a backend.
	split := strings.Replace(backendsYAML, "[embedding, embed_image, index, vision]", "[verify_stored]", 1)
	cfg := &Config{Role: RoleWorkerIngestion}
	if err := decodeStrict([]byte(split), cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.roleBackend(); err == nil || !strings.Contains(err.Error(), "two backends") {
		t.Fatalf("split role = %v", err)
	}
}

func TestNATSBackendsEmbeddingRoleStepsTogether(t *testing.T) {
	// worker-embedding hosts embedding, embed_image and index: routing
	// only one of them to a named backend splits the role.
	split := strings.Replace(backendsYAML, "[embedding, embed_image, index, vision]", "[embed_image, vision]", 1)
	if _, err := loadBackends(t, RoleWorkerEmbedding, split, nil); err == nil || !strings.Contains(err.Error(), "two backends") {
		t.Fatalf("split worker-embedding = %v", err)
	}
	if got := RoleSteps(RoleWorkerAttributes); len(got) != 3 || got[1] != "snapshot" || got[2] != "region_analyze" {
		t.Fatalf("worker-attributes steps %v", got)
	}
	if got := RoleSteps(RoleWorkerVision); len(got) != 4 || got[0] != "vision" || got[1] != "region_detect" ||
		got[2] != "compare_select" || got[3] != "compare_pair" {
		t.Fatalf("worker-vision steps %v", got)
	}
}
