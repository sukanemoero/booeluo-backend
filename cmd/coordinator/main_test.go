package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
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

func validConfig() *config.Config {
	return &config.Config{
		Role:     config.RoleCoordinator,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 1, Password: config.NewSecret("x")},
		Coordinator: config.CoordinatorConfig{PollInterval: time.Second, BatchSize: 8, ReclaimBatchSize: 4,
			StaleDispatchAfter: 15 * time.Minute, MaxRedispatches: 3, RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute},
	}
}

func TestOptions(t *testing.T) {
	o := options(validConfig().Coordinator, nil)
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	if o.BatchSize != 8 || o.ReclaimBatchSize != 4 || o.Redispatch.StaleAfter != 15*time.Minute ||
		o.Redispatch.MaxRedispatches != 3 || o.Retry.Base != time.Second || o.Retry.Max != time.Minute {
		t.Fatalf("options = %+v", o)
	}
}

// A stop signal during startup (modelled by a canceled signal context)
// ends serve cleanly, before any dependency is reached.
func TestServeCanceledDuringStartup(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serve(ctx, validConfig(), log); err != nil {
		t.Fatalf("serve = %v, want clean exit", err)
	}

	// Invalid options and a foreign role are failures, before any dependency.
	bad := validConfig()
	bad.Coordinator.BatchSize = 0
	if err := serve(context.Background(), bad, log); err == nil {
		t.Fatal("invalid coordinator options accepted")
	}
	other := validConfig()
	other.Role = config.RoleOutbox
	if err := serve(context.Background(), other, log); err == nil {
		t.Fatal("foreign role accepted")
	}
}

// Any configuration that passes config validation is accepted by the
// coordinator module (the retry, stale and redispatch upper bounds come from
// internal/core/jobs), and just beyond the boundary config rejects it.
func TestConfigBoundaryAcceptedByModule(t *testing.T) {
	yaml := "postgres:\n  host: 127.0.0.1\n  database: x\n  user: x\n" +
		"coordinator:\n  retry_backoff_base: 1h\n  retry_backoff_max: %s\n  stale_dispatch_after: 24h\n  max_redispatches: 100\n"
	load := func(max string) (*config.Config, error) {
		return config.Load(config.LoadOptions{Role: config.RoleCoordinator, Path: "/c.yaml",
			LookupEnv: func(k string) (string, bool) {
				if k == "BOOELUO_POSTGRES_PASSWORD" {
					return "x", true
				}
				return "", false
			},
			ReadFile: func(string) ([]byte, error) { return []byte(fmt.Sprintf(yaml, max)), nil }})
	}
	cfg, err := load("24h")
	if err != nil {
		t.Fatalf("boundary config: %v", err)
	}
	if cfg.Coordinator.RetryBackoffMax != jobs.MaxRetryDelay {
		t.Fatalf("retry_backoff_max = %s", cfg.Coordinator.RetryBackoffMax)
	}
	if err := options(cfg.Coordinator, nil).Validate(); err != nil {
		t.Fatalf("module rejects a validated configuration: %v", err)
	}
	if _, err := load("24h0m0.000000001s"); err == nil {
		t.Fatal("retry_backoff_max beyond jobs.MaxRetryDelay accepted by config")
	}
}
