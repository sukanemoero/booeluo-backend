package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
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
	ia, err := coreheartbeat.NewInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	ib, _ := coreheartbeat.NewInstanceID()
	a, b := coreheartbeat.LeaseOwner("worker-embedding", ia), coreheartbeat.LeaseOwner("worker-embedding", ib)
	if a == b || a != "worker-embedding-"+ia || jobs.ValidateOwner(a) != nil {
		t.Fatalf("owners %q %q", a, b)
	}
	if host, _ := os.Hostname(); host != "" && strings.Contains(a, host) {
		t.Fatalf("owner %q contains the host name", a)
	}
}

func validConfig() *config.Config {
	return &config.Config{
		Role:     config.RoleWorkerEmbedding,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 3, Password: config.NewSecret("x")},
		Worker: config.WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
			HandlerTimeout: time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second, NakDelay: time.Second,
			DrainDeadline: 10 * time.Second, RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute,
			FixtureRoot: "/nonexistent", MaxInputBytes: 1 << 20},
	}
}

// A stop signal during startup (canceled signal context) ends serve
// cleanly; configuration errors are failures.
func TestServe(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serve(ctx, validConfig(), log); err != nil {
		t.Fatalf("serve = %v, want clean exit", err)
	}

	short := validConfig()
	short.Shutdown.Timeout = 15 * time.Second
	if err := serve(context.Background(), short, log); err == nil || !strings.Contains(err.Error(), "shutdown.timeout") {
		t.Fatalf("short shutdown timeout: %v", err)
	}
	wrongRole := validConfig()
	wrongRole.Role = config.RoleOutbox
	if err := serve(context.Background(), wrongRole, log); err == nil {
		t.Fatal("wrong role accepted")
	}
	// A missing fixture root fails startup before any connection.
	if err := serve(context.Background(), validConfig(), log); err == nil || !strings.Contains(err.Error(), "input roots") {
		t.Fatalf("missing fixture root: %v", err)
	}
}

// An unusable input root is reported by its own setting, so the operator
// knows which of the two mounts is wrong.
func TestCheckInputRootsNamesTheSetting(t *testing.T) {
	dir := t.TempDir()
	if err := checkInputRoots(config.WorkerConfig{FixtureRoot: dir}); err != nil {
		t.Fatalf("empty fixture root, no staging root: %v", err)
	}
	for want, w := range map[string]config.WorkerConfig{
		"BOOELUO_WORKER_FIXTURE_ROOT": {FixtureRoot: "/nonexistent", StagingRoot: dir},
		"BOOELUO_WORKER_STAGING_ROOT": {FixtureRoot: dir, StagingRoot: "/nonexistent"},
	} {
		if err := checkInputRoots(w); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("checkInputRoots = %v, want %s", err, want)
		}
	}
}

type profiles map[string]jobs.Profile

func (p profiles) Get(_ context.Context, id string) (jobs.Profile, error) {
	if v, ok := p[id]; ok {
		return v, nil
	}
	return jobs.Profile{}, fmt.Errorf("%w: profile", jobs.ErrNotFound)
}

func TestVerifyProfile(t *testing.T) {
	ctx := context.Background()
	want := mock.Profile()
	if err := verifyProfile(ctx, profiles{want.ID: want}, want); err != nil {
		t.Fatal(err)
	}
	if err := verifyProfile(ctx, profiles{}, want); !errors.Is(err, jobs.ErrNotFound) || !strings.Contains(err.Error(), "-seed-profiles") {
		t.Fatalf("missing profile: %v", err)
	}
	other := want
	other.Dimension = 16
	if err := verifyProfile(ctx, profiles{want.ID: other}, want); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("different profile: %v", err)
	}
}
