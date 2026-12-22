package config

import (
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// workerYAML returns validYAML with its worker section replaced by lines
// (each indented under worker:).
func workerYAML(lines string) string {
	base := strings.Replace(validYAML, "worker:\n  drain_deadline: 4s\n", "", 1)
	return base + "worker:\n" + lines
}

func TestWorkerConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleWorkerEmbedding, strings.Replace(validYAML, "shutdown:\n  timeout: 15s", "shutdown:\n  timeout: 30s", 1)+"", nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
		HandlerTimeout: 2 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second,
		NakDelay: 5 * time.Second, DrainDeadline: 4 * time.Second, RetryBackoffBase: 2 * time.Second,
		RetryBackoffMax: 5 * time.Minute, FixtureRoot: DefaultWorkerFixtureRoot, MaxInputBytes: 64 << 20}
	if cfg.Worker != want {
		t.Fatalf("worker defaults = %+v", cfg.Worker)
	}
	if def := defaults().Worker; def.DrainDeadline != 15*time.Second ||
		defaults().Shutdown.Timeout <= def.DrainDeadline+2*def.StoreTimeout {
		t.Fatalf("default drain deadline/shutdown timeout inconsistent: %+v", def)
	}

	section := workerYAML("  concurrency: 4\n  lease_duration: 1m\n  renew_interval: 20s\n  handler_timeout: 5m\n" +
		"  store_timeout: 6s\n  fetch_max_wait: 30s\n  nak_delay: 1s\n  drain_deadline: 2s\n" +
		"  retry_backoff_base: 1s\n  retry_backoff_max: 1m\n  fixture_root: /data/fixtures\n" +
		"  staging_root: /data/staging\n  max_input_bytes: 1048576\n")
	env := fakeEnv{
		"BOOELUO_WORKER_CONCURRENCY": "1", "BOOELUO_WORKER_NAK_DELAY": "2s",
		"BOOELUO_WORKER_FIXTURE_ROOT": "/env/fixtures", "BOOELUO_WORKER_MAX_INPUT_BYTES": "2048",
	}
	cfg, err = loadRole(t, RoleWorkerEmbedding, section, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want = WorkerConfig{Concurrency: 1, LeaseDuration: time.Minute, RenewInterval: 20 * time.Second,
		HandlerTimeout: 5 * time.Minute, StoreTimeout: 6 * time.Second, FetchMaxWait: 30 * time.Second,
		NakDelay: 2 * time.Second, DrainDeadline: 2 * time.Second, RetryBackoffBase: time.Second,
		RetryBackoffMax: time.Minute, FixtureRoot: "/env/fixtures", StagingRoot: "/data/staging", MaxInputBytes: 2048}
	if cfg.Worker != want {
		t.Fatalf("worker = %+v", cfg.Worker)
	}
	if MaxWorkerRetryBackoffMax != jobs.MaxRetryDelay {
		t.Fatal("worker retry bound diverges from internal/core/jobs")
	}

	// Other roles neither validate nor expose the worker section.
	invalid := workerYAML("  concurrency: 0\n")
	for _, role := range []Role{RoleAPI, RoleCoordinator, RoleOutbox, RoleMigrate} {
		cfg, err := loadRole(t, role, invalid, nil)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Worker != (WorkerConfig{}) {
			t.Errorf("%s: worker = %+v, want zero", role, cfg.Worker)
		}
	}

	bad := []struct {
		name, yaml string
		env        fakeEnv
		want       string
	}{
		{"concurrency zero", "  concurrency: 0\n", nil, "worker.concurrency"},
		{"concurrency above max ack pending", "  concurrency: 65\n", nil, "worker.concurrency"},
		{"lease too short", "  lease_duration: 1s\n", nil, "worker.lease_duration"},
		{"renew above half lease", "  lease_duration: 20s\n  renew_interval: 11s\n  store_timeout: 5s\n", nil, "at most half"},
		{"renew above ack wait bound", "  lease_duration: 5m\n  renew_interval: 31s\n", nil, "worker.renew_interval"},
		{"store timeout above lease - renew", "  lease_duration: 10s\n  renew_interval: 5s\n  store_timeout: 6s\n", nil, "worker.store_timeout"},
		{"handler timeout above redelivery span", "  handler_timeout: 11m\n", nil, "worker.handler_timeout"},
		{"fetch wait above max request expires", "  fetch_max_wait: 31s\n", nil, "worker.fetch_max_wait"},
		{"fetch + renew + store reach AckWait", "  drain_deadline: 4s\n  lease_duration: 2m\n  fetch_max_wait: 30s\n  renew_interval: 25s\n  store_timeout: 5s\n", nil, "must be below the consumer AckWait"},
		{"nak delay zero", "  nak_delay: 0s\n", nil, "worker.nak_delay"},
		{"drain deadline zero", "  drain_deadline: 0s\n", nil, "worker.drain_deadline"},
		{"drain beyond shutdown", "  drain_deadline: 10s\n", nil, "shutdown.timeout 15s must exceed"},
		{"backoff max below base", "  drain_deadline: 4s\n  retry_backoff_base: 10s\n  retry_backoff_max: 1s\n", nil, "worker.retry_backoff_max"},
		{"empty fixture root env", "  drain_deadline: 4s\n", fakeEnv{"BOOELUO_WORKER_FIXTURE_ROOT": ""}, "BOOELUO_WORKER_FIXTURE_ROOT is set but empty"},
		{"blank fixture root", "  drain_deadline: 4s\n  fixture_root: \" \"\n", nil, "worker.fixture_root is required"},
		{"multi-line staging root", "  drain_deadline: 4s\n  staging_root: \"a\\nb\"\n", nil, "worker.staging_root"},
		{"max input zero", "  drain_deadline: 4s\n  max_input_bytes: 0\n", nil, "worker.max_input_bytes"},
		{"bad env", "  drain_deadline: 4s\n", fakeEnv{"BOOELUO_WORKER_CONCURRENCY": "many"}, "BOOELUO_WORKER_CONCURRENCY"},
		{"too few connections", "  drain_deadline: 4s\n  concurrency: 2\n", nil, "postgres.max_conns 4 must be at least"},
		{"unknown key", "  drain_deadline: 4s\n  extra: 1\n", nil, "field extra not found"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadRole(t, RoleWorkerEmbedding, workerYAML(tt.yaml), tt.env)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}
