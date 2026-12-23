package config

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestCoordinatorConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleCoordinator, validYAML, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := CoordinatorConfig{PollInterval: time.Second, BatchSize: 64, ReclaimBatchSize: 64,
		StaleDispatchAfter: 15 * time.Minute, MaxRedispatches: 3, RetryBackoffBase: 2 * time.Second, RetryBackoffMax: 5 * time.Minute}
	if cfg.Coordinator != want {
		t.Fatalf("coordinator defaults = %+v", cfg.Coordinator)
	}
	// The coordinator requires PostgreSQL only.
	if cfg.Requires(DependencyNATS) || !reflect.DeepEqual(cfg.NATS, NATSConfig{}) || !cfg.Requires(DependencyPostgres) {
		t.Fatalf("coordinator dependencies: nats=%v postgres=%v", cfg.Requires(DependencyNATS), cfg.Requires(DependencyPostgres))
	}

	section := validYAML + "coordinator:\n  poll_interval: 250ms\n  batch_size: 10\n  reclaim_batch_size: 5\n" +
		"  stale_dispatch_after: 2m\n  max_redispatches: 0\n  retry_backoff_base: 1s\n  retry_backoff_max: 1m\n"
	env := fakeEnv{"BOOELUO_COORDINATOR_MAX_REDISPATCHES": "7", "BOOELUO_COORDINATOR_STALE_DISPATCH_AFTER": "20m"}
	cfg, err = loadRole(t, RoleCoordinator, section, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want = CoordinatorConfig{PollInterval: 250 * time.Millisecond, BatchSize: 10, ReclaimBatchSize: 5,
		StaleDispatchAfter: 20 * time.Minute, MaxRedispatches: 7, RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute}
	if cfg.Coordinator != want {
		t.Fatalf("coordinator = %+v", cfg.Coordinator)
	}

	// The upper bounds are the domain limits (single source of truth).
	if MaxCoordinatorRetryBackoffMax != jobs.MaxRetryDelay || MaxCoordinatorRedispatches != jobs.MaxRedispatches ||
		MaxCoordinatorStaleDispatchAfter != jobs.MaxStaleDispatchAfter {
		t.Fatal("coordinator bounds diverge from internal/core/jobs")
	}
	edge := validYAML + "coordinator:\n  retry_backoff_max: 24h\n  stale_dispatch_after: 24h\n  max_redispatches: 100\n"
	if cfg, err := loadRole(t, RoleCoordinator, edge, nil); err != nil || cfg.Coordinator.RetryBackoffMax != jobs.MaxRetryDelay {
		t.Fatalf("boundary values rejected: %v", err)
	}

	// Other roles neither validate nor expose the coordinator section.
	invalid := validYAML + "coordinator:\n  batch_size: 0\n"
	for _, role := range []Role{RoleAPI, RoleOutbox, RoleWorkerEmbedding, RoleMigrate} {
		cfg, err := loadRole(t, role, invalid, nil)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if cfg.Coordinator != (CoordinatorConfig{}) {
			t.Errorf("%s: coordinator = %+v, want zero", role, cfg.Coordinator)
		}
	}

	bad := []struct {
		name, yaml string
		env        fakeEnv
		want       string
	}{
		{"poll too short", "  poll_interval: 1ms\n", nil, "coordinator.poll_interval"},
		{"batch zero", "  batch_size: 0\n", nil, "coordinator.batch_size"},
		{"batch too big", "  batch_size: 1001\n", nil, "coordinator.batch_size"},
		{"reclaim batch zero", "  reclaim_batch_size: 0\n", nil, "coordinator.reclaim_batch_size"},
		{"stale too short", "  stale_dispatch_after: 5s\n", nil, "coordinator.stale_dispatch_after"},
		{"stale too long", "  stale_dispatch_after: 25h\n", nil, "coordinator.stale_dispatch_after"},
		{"negative redispatches", "  max_redispatches: -1\n", nil, "coordinator.max_redispatches"},
		{"too many redispatches", "  max_redispatches: 101\n", nil, "coordinator.max_redispatches"},
		{"backoff base too short", "  retry_backoff_base: 1ms\n", nil, "coordinator.retry_backoff_base"},
		{"backoff max below base", "  retry_backoff_base: 10s\n  retry_backoff_max: 1s\n", nil, "coordinator.retry_backoff_max"},
		{"backoff max too long", "  retry_backoff_max: 25h\n", nil, "coordinator.retry_backoff_max"},
		{"backoff max just above the domain limit", "  retry_backoff_max: 24h0m0.000000001s\n", nil, "coordinator.retry_backoff_max"},
		{"unknown key", "  extra: 1\n", nil, "field extra not found"},
		{"bad env", "  batch_size: 1\n", fakeEnv{"BOOELUO_COORDINATOR_BATCH_SIZE": "many"}, "BOOELUO_COORDINATOR_BATCH_SIZE"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadRole(t, RoleCoordinator, validYAML+"coordinator:\n"+tt.yaml, tt.env)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}
