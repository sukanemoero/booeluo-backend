package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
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

func TestClaimOwner(t *testing.T) {
	a, err := claimOwner()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := claimOwner()
	if a == b || !strings.HasPrefix(a, "outbox-") || len(a) > 128 || strings.ContainsAny(a, " \n") {
		t.Fatalf("owners %q %q", a, b)
	}
}

// A stop signal during startup (modelled by a canceled signal context)
// ends serve cleanly, before any dependency is reached.
func TestServeCanceledDuringStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.Config{
		Role:     config.RoleOutbox,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 1, Password: config.NewSecret("x")},
		Outbox: config.OutboxConfig{PublishTimeout: time.Second},
	}
	if err := serve(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatalf("serve = %v, want clean exit", err)
	}

	// Configuration errors are still failures.
	if err := serve(context.Background(), &config.Config{Shutdown: config.ShutdownConfig{Timeout: time.Second},
		Outbox: config.OutboxConfig{PublishTimeout: time.Second}}, slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil {
		t.Fatal("invalid shutdown timeout accepted")
	}
}
