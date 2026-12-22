package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
)

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

func validConfig() *config.Config {
	return &config.Config{
		Role:     config.RoleWorkerAttributes,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 3, Password: config.NewSecret("x")},
		Booru: config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "test",
			Endpoint: "http://127.0.0.1:1", Auth: config.BooruAuthConfig{Username: "bot", APIKey: config.NewSecret("k")},
			HTTP: config.BooruHTTPConfig{ConnectTimeout: time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: time.Minute,
				MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 1 << 20}},
		Attributes: config.AttributesConfig{Worker: config.WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second,
			RenewInterval: 10 * time.Second, HandlerTimeout: 3 * time.Minute, StoreTimeout: 5 * time.Second,
			FetchMaxWait: 10 * time.Second, NakDelay: time.Second, DrainDeadline: 10 * time.Second,
			RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute, MaxInputBytes: 1 << 20}},
		Security: config.SecurityConfig{MaxBytes: 16 << 20, MaxPixels: 16 << 20, MaxDimension: 16384, MaxFrames: 1,
			Decoder: config.DecoderConfig{Timeout: 30 * time.Second, MemoryBytes: 3 << 30, CPUSeconds: 30, Concurrency: 1, Isolation: "best_effort"}},
	}
}

func TestServeSettings(t *testing.T) {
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
		"wrong role":     {func(c *config.Config) { c.Role = config.RoleWorkerMetadata }, "role"},
		"shutdown":       {func(c *config.Config) { c.Shutdown.Timeout = 15 * time.Second }, "shutdown.timeout"},
		"booru disabled": {func(c *config.Config) { c.Booru.Enabled = false }, "booru.enabled"},
		"handler budget": {func(c *config.Config) { c.Security.Decoder.Timeout = 2 * time.Minute }, "handler_timeout"},
	} {
		c := validConfig()
		tc.mutate(c)
		if err := serve(context.Background(), c, log); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: serve = %v, want %q", name, err, tc.want)
		}
	}
}
