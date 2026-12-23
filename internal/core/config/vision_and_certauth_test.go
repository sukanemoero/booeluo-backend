package config

import (
	"testing"
)

func TestPostgresValidateAllowsPasswordlessCertAuth(t *testing.T) {
	p := PostgresConfig{
		Host:     "postgres",
		Port:     5432,
		Database: "booeluo_processing",
		User:     "booeluo_app",
		Schema:   "public",
		SSLMode:  "verify-full",
		MaxConns: 10,
		TLS: TLSMaterial{
			Cert: []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"),
			Key:  NewSecret("-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n"),
		},
	}
	if errs := p.validate(); len(errs) != 0 {
		t.Fatalf("expected passwordless verify-full cert-auth to validate, got %v", errs)
	}

	p.SSLMode = "require"
	if errs := p.validate(); len(errs) == 0 {
		t.Fatalf("expected sslmode=require without password to fail validation")
	}
}

func TestVisionRoleModuleMapping(t *testing.T) {
	host := "vision-db"
	cfg := Config{
		Role: RoleWorkerVision,
		Vision: VisionConfig{
			Postgres: PostgresOverride{Host: &host},
		},
	}
	path, env, ov := cfg.roleModule()
	if path != "vision.postgres" || env != "VISION" || ov.Host == nil || *ov.Host != host {
		t.Fatalf("unexpected vision roleModule: path=%q env=%q host=%v", path, env, ov.Host)
	}
}
