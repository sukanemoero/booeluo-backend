package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
)

func TestRunFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want int
	}{
		"help":           {[]string{"-h"}, 0},
		"unknown flag":   {[]string{"-nope"}, 2},
		"no config":      {[]string{"-config", ""}, 2},
		"extra argument": {[]string{"-config", "x.yaml", "extra"}, 2},
		"missing file":   {[]string{"-config", "/nonexistent/booeluo.yaml"}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("BOOELUO_CONFIG", "")
			if got := run(tc.args); got != tc.want {
				t.Errorf("run(%q) = %d, want %d", tc.args, got, tc.want)
			}
		})
	}
}

// The lease owner is derived from a random instance ID (no host name).
func TestWorkerOwner(t *testing.T) {
	id, err := coreheartbeat.NewInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	o := coreheartbeat.LeaseOwner(string(role), id)
	if o != "worker-metadata-"+id || jobs.ValidateOwner(o) != nil {
		t.Fatalf("owner %q", o)
	}
	if host, _ := os.Hostname(); host != "" && strings.Contains(o, host) {
		t.Fatalf("owner %q contains the host name", o)
	}
}

// The role consumes the metadata consumer, named after it, and needs the
// Booru client (never the Booru database).
func TestRoleWiring(t *testing.T) {
	if natsjs.MetadataConsumer != string(role) {
		t.Fatalf("consumer %q", natsjs.MetadataConsumer)
	}
	deps := config.RoleWorkerMetadata.Dependencies()
	for _, d := range []config.Dependency{config.DependencyPostgres, config.DependencyNATS, config.DependencyBooru} {
		found := false
		for _, x := range deps {
			found = found || x == d
		}
		if !found {
			t.Fatalf("dependencies %v lack %v", deps, d)
		}
	}
	if !coreheartbeat.Optional(string(role)) {
		t.Fatal("worker-metadata must be an optional heartbeat role")
	}
}

func validConfig() *config.Config {
	return &config.Config{
		Role:     config.RoleWorkerMetadata,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 3, Password: config.NewSecret("x")},
		Booru: config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "test",
			Endpoint: "http://127.0.0.1:1", Auth: config.BooruAuthConfig{Username: "bot", APIKey: config.NewSecret("k")},
			HTTP: config.BooruHTTPConfig{ConnectTimeout: time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: time.Minute,
				MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 1 << 20}},
		Metadata: config.MetadataConfig{
			Worker: config.WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
				HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second, NakDelay: time.Second,
				DrainDeadline: 10 * time.Second, RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute}},
	}
}

// A stop signal during startup ends serve cleanly; invalid settings fail
// before any connection.
func TestServe(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serve(ctx, validConfig(), log); err != nil {
		t.Fatalf("serve = %v, want clean exit", err)
	}
	for name, tc := range map[string]struct {
		mutate func(*config.Config)
		want   string
	}{
		"wrong role":       {func(c *config.Config) { c.Role = config.RoleWorkerIngestion }, "role"},
		"shutdown":         {func(c *config.Config) { c.Shutdown.Timeout = 20 * time.Second }, "shutdown.timeout"},
		"booru disabled":   {func(c *config.Config) { c.Booru.Enabled = false }, "booru.enabled"},
		"bad runtime":      {func(c *config.Config) { c.Metadata.Worker.RenewInterval = time.Minute }, "renew interval"},
		"no concurrency":   {func(c *config.Config) { c.Metadata.Worker.Concurrency = 0 }, "concurrency"},
		"booru incomplete": {func(c *config.Config) { c.Booru.Auth.Username = "" }, "booru.auth.username"},
		"handler timeout": {func(c *config.Config) {
			c.Metadata.Worker.HandlerTimeout = c.Booru.HTTP.RequestTimeout + 2*c.Metadata.Worker.StoreTimeout
		}, "metadata.worker.handler_timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(c)
			if err := serve(context.Background(), c, log); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("serve = %v, want an error about %q", err, tc.want)
			}
		})
	}
}

func TestRuntimeOptions(t *testing.T) {
	c := validConfig()
	r := runtimeOptions(c.Metadata.Worker, "worker-metadata-x", nil)
	if r.HandlerTimeout != 2*time.Minute || r.Retry.Base != time.Second || r.Retry.Max != time.Minute || r.Concurrency != 1 ||
		r.Owner != "worker-metadata-x" {
		t.Fatalf("runtime options %+v", r)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}

type probe struct{ err error }

func (p probe) Probe(context.Context) error { return p.err }

func TestBooruCheck(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status corehealth.Status
		code   string
	}{
		{nil, corehealth.StatusOK, corehealth.CodeOK},
		{booru.ErrUnauthorized, corehealth.StatusDegraded, CodeBooruUnauthorized},
		{booru.ErrUnavailable, corehealth.StatusDegraded, CodeBooruUnavailable},
		{booru.ErrUnsupported, corehealth.StatusDegraded, CodeBooruUnavailable},
	} {
		r := booruCheck(probe{tc.err}).Check(context.Background())
		if r.Status != tc.status || r.Code != tc.code || !corehealth.CodePattern.MatchString(r.Code) {
			t.Fatalf("probe error %v: %+v", tc.err, r)
		}
	}
}

func TestWorkerLiveness(t *testing.T) {
	w := config.WorkerConfig{FetchMaxWait: 10 * time.Second, HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second}
	if got := workerLiveness(w); got != 10*time.Second+2*time.Minute+20*time.Second+30*time.Second+time.Minute {
		t.Fatalf("liveness = %s", got)
	}
}

// -print-config validates and prints the redacted configuration without
// connecting to anything.
func TestPrintConfig(t *testing.T) {
	dir := t.TempDir()
	const secret = "B4WK-SECRET-MARKER-0123"
	for name, v := range map[string]string{"pg": secret, "nats": secret, "key": secret} {
		if err := os.WriteFile(dir+"/"+name, []byte(v+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := `postgres: {host: 127.0.0.1, database: x, user: x, password_file: ` + dir + `/pg}
nats: {url: "nats://127.0.0.1:1", user: x, password_file: ` + dir + `/nats}
booru:
  enabled: true
  adapter: moebooru
  instance_id: test
  endpoint: "http://127.0.0.1:1"
  auth: {username: bot, api_key_file: ` + dir + `/key}
`
	if err := os.WriteFile(dir+"/c.yaml", []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	code := run([]string{"-config", dir + "/c.yaml", "-print-config"})
	os.Stdout = stdout
	_ = w.Close()
	out, _ := io.ReadAll(r)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, out)
	}
	if !strings.Contains(string(out), "metadata:") || strings.Contains(string(out), secret) {
		t.Fatalf("print-config output (redaction or metadata section):\n%s", out)
	}
}
