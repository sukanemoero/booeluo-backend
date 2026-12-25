package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
	coreheartbeat "github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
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
	if o != "worker-ingestion-"+id || jobs.ValidateOwner(o) != nil {
		t.Fatalf("owner %q", o)
	}
	if host, _ := os.Hostname(); host != "" && strings.Contains(o, host) {
		t.Fatalf("owner %q contains the host name", o)
	}
}

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

func validConfig(t *testing.T) *config.Config {
	return &config.Config{
		Role:     config.RoleWorkerIngestion,
		Shutdown: config.ShutdownConfig{Timeout: 30 * time.Second},
		Health:   config.HealthConfig{HeartbeatInterval: 10 * time.Second, StaleAfter: 30 * time.Second, Retention: 24 * time.Hour},
		Postgres: config.PostgresConfig{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Schema: "public", SSLMode: "disable",
			MaxConns: 3, Password: config.NewSecret("x")},
		Booru: config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "test",
			Endpoint: "http://127.0.0.1:1", Auth: config.BooruAuthConfig{Username: "bot", APIKey: config.NewSecret("k")},
			HTTP: config.BooruHTTPConfig{ConnectTimeout: time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: time.Minute,
				MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 1 << 20}},
		Ingestion: config.IngestionConfig{VisibilityWindow: 30 * time.Second, MaxSends: 3,
			Worker: config.WorkerConfig{Concurrency: 1, LeaseDuration: 30 * time.Second, RenewInterval: 10 * time.Second,
				HandlerTimeout: 5 * time.Minute, StoreTimeout: 5 * time.Second, FetchMaxWait: 10 * time.Second, NakDelay: time.Second,
				DrainDeadline: 10 * time.Second, RetryBackoffBase: time.Second, RetryBackoffMax: time.Minute,
				StagingRoot: t.TempDir(), MaxInputBytes: 1 << 20}},
		Security: config.SecurityConfig{ClamAV: config.ClamAVConfig{Network: "tcp", Address: "127.0.0.1:1",
			ConnectTimeout: 5 * time.Second, ScanTimeout: time.Minute, StreamMaxBytes: 32 << 20},
			Decoder: config.DecoderConfig{Timeout: 30 * time.Second}},
	}
}

// A stop signal during startup ends serve cleanly; invalid settings fail
// before any connection.
func TestServe(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serve(ctx, validConfig(t), log); err != nil {
		t.Fatalf("serve = %v, want clean exit", err)
	}
	for name, tc := range map[string]struct {
		mutate func(*config.Config)
		want   string
	}{
		"wrong role":      {func(c *config.Config) { c.Role = config.RoleWorkerEmbedding }, "role"},
		"shutdown":        {func(c *config.Config) { c.Shutdown.Timeout = 15 * time.Second }, "shutdown.timeout"},
		"no staging root": {func(c *config.Config) { c.Ingestion.Worker.StagingRoot = "" }, "staging_root"},
		"missing staging": {func(c *config.Config) { c.Ingestion.Worker.StagingRoot = "/nonexistent/staging" }, "staging root"},
		"missing staging names the setting": {func(c *config.Config) { c.Ingestion.Worker.StagingRoot = "/nonexistent/staging" },
			`ingestion.worker.staging_root: "/nonexistent/staging" does not exist`},
		"no window":        {func(c *config.Config) { c.Ingestion.VisibilityWindow = 0 }, "visibility_window"},
		"no sends":         {func(c *config.Config) { c.Ingestion.MaxSends = 0 }, "max_sends"},
		"booru disabled":   {func(c *config.Config) { c.Booru.Enabled = false }, "booru.enabled"},
		"bad runtime":      {func(c *config.Config) { c.Ingestion.Worker.RenewInterval = time.Minute }, "renew interval"},
		"booru incomplete": {func(c *config.Config) { c.Booru.Auth.Username = "" }, "booru.auth.username"},
		// No room to verify after a full-length upload: a startup error.
		"handler timeout equals upload + request": {func(c *config.Config) {
			c.Ingestion.Worker.HandlerTimeout = c.Booru.HTTP.UploadTimeout + c.Booru.HTTP.RequestTimeout
		}, "ingestion.worker.handler_timeout"},
		"handler timeout below upload": {func(c *config.Config) {
			c.Booru.HTTP.UploadTimeout = 10 * time.Minute
		}, "booru.http.upload_timeout + booru.http.request_timeout"},
		// The security gate runs before the upload within the same attempt.
		"handler timeout below gate": {func(c *config.Config) {
			c.Security.ClamAV.ScanTimeout = 4 * time.Minute
		}, "security gate budget"},
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig(t)
			tc.mutate(c)
			if err := serve(context.Background(), c, log); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("serve = %v, want an error about %q", err, tc.want)
			}
		})
	}
}

func TestHandlerOptions(t *testing.T) {
	c := validConfig(t)
	o := handlerOptions(c, nil, nil)
	if o.VisibilityWindow != 30*time.Second || o.MaxSends != 3 || o.UploadTimeout != time.Minute {
		t.Fatalf("options %+v", o)
	}
	r := runtimeOptions(c.Ingestion.Worker, "worker-ingestion-x", nil)
	if r.HandlerTimeout != 5*time.Minute || r.Retry.Base != time.Second {
		t.Fatalf("runtime options %+v", r)
	}
}

func TestStagedInputs(t *testing.T) {
	dir := t.TempDir()
	data := []byte("\x89PNG\r\n\x1a\nnot really")
	if err := os.MkdirAll(filepath.Join(dir, "ab"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ab", "cd.png"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	in, err := openStagedInputs(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	c := jobs.AssetContent{SourceType: jobs.SourceStagedUpload, StorageRef: "ab/cd.png", Size: int64(len(data)), SHA256: sha256.Sum256(data)}
	got, err := in.Read(context.Background(), c)
	if err != nil || string(got) != string(data) {
		t.Fatalf("read = %q, %v", got, err)
	}
	bad := c
	bad.SHA256[0] ^= 1
	if _, err := in.Read(context.Background(), bad); !errors.Is(err, jobs.ErrInputMismatch) {
		t.Fatalf("mismatch = %v", err)
	}
	for _, st := range []jobs.SourceType{jobs.SourceStagedMock, jobs.SourceFixture} {
		other := c
		other.SourceType = st
		if _, err := in.Read(context.Background(), other); !errors.Is(err, jobs.ErrInputUnavailable) {
			t.Fatalf("%s input = %v", st, err)
		}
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
	} {
		r := booruCheck(probe{tc.err}).Check(context.Background())
		if r.Status != tc.status || r.Code != tc.code || !corehealth.CodePattern.MatchString(r.Code) {
			t.Fatalf("probe error %v: %+v", tc.err, r)
		}
	}
}

func TestWorkerLiveness(t *testing.T) {
	w := config.WorkerConfig{FetchMaxWait: 10 * time.Second, HandlerTimeout: 5 * time.Minute, StoreTimeout: 5 * time.Second}
	if got := workerLiveness(w, time.Minute); got != 10*time.Second+5*time.Minute+time.Minute+20*time.Second+30*time.Second+time.Minute {
		t.Fatalf("liveness = %s", got)
	}
}
