package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/health"
)

// The -healthcheck flag probes the configured loopback readiness listener:
// exit 1 without a listener or when nothing answers, 0 when it is ready.
func TestHealthcheckFlag(t *testing.T) {
	dir := t.TempDir()
	pw := filepath.Join(dir, "pw")
	if err := os.WriteFile(pw, []byte("test-only\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "c.yaml")
	yaml := "postgres:\n  host: 127.0.0.1\n  database: x\n  user: x\n  password_file: " + pw + "\n"
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BOOELUO_CONFIG", "")
	if got := run([]string{"-config", cfgPath, "-healthcheck"}); got != 1 {
		t.Fatalf("without listener = %d, want 1", got)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	t.Setenv("BOOELUO_HEALTH_LISTEN_ADDRESS", addr)
	if got := run([]string{"-config", cfgPath, "-healthcheck"}); got != 1 {
		t.Fatalf("nothing listening = %d, want 1", got)
	}

	hs, err := health.ListenRole(addr, slog.New(slog.NewTextHandler(io.Discard, nil)), nil,
		[]corehealth.Registration{{Checker: corehealth.CheckFunc("ok", func(context.Context) corehealth.Result { return corehealth.OK() }), Required: true}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- hs.Run(ctx) }()
	defer func() { cancel(); <-done }()
	if got := run([]string{"-config", cfgPath, "-healthcheck"}); got != 0 {
		t.Fatalf("ready listener = %d, want 0", got)
	}
}

func TestCoordinatorLiveness(t *testing.T) {
	if got := coordinatorLiveness(config.CoordinatorConfig{PollInterval: time.Second}); got != 2*time.Minute {
		t.Fatalf("liveness = %s", got)
	}
	if got := coordinatorLiveness(config.CoordinatorConfig{PollInterval: time.Minute}); got != 10*time.Minute {
		t.Fatalf("liveness = %s", got)
	}
}
