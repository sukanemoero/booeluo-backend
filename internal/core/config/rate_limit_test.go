package config

import (
	"strings"
	"testing"
)

func TestAPIRateLimitConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil || cfg.API.RateLimitRPM != 600 {
		t.Fatalf("default: %v %v", cfg, err)
	}
	yaml := strings.Replace(validYAML, "api:\n", "api:\n  rate_limit_rpm: 240\n", 1)
	cfg, err = loadRole(t, RoleAPI, yaml, nil)
	if err != nil || cfg.API.RateLimitRPM != 240 {
		t.Fatalf("YAML: %v %v", cfg, err)
	}
	cfg, err = loadRole(t, RoleAPI, yaml, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": "0"})
	if err != nil || cfg.API.RateLimitRPM != 0 {
		t.Fatalf("explicit disable: %v %v", cfg, err)
	}
	for _, v := range []string{"-1", "600001", "bad", ""} {
		if _, err := loadRole(t, RoleAPI, validYAML, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": v}); err == nil {
			t.Fatalf("accepted %q", v)
		}
	}
	cfg, err = loadRole(t, RoleCoordinator, validYAML, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": "240"})
	if err != nil || cfg.API.RateLimitRPM != 0 {
		t.Fatalf("API setting leaked to other role: %v %v", cfg, err)
	}
}

func TestIngressRejectsNativeTLS(t *testing.T) {
	env := fakeEnv{"BOOELUO_API_PLAIN_HTTP_ONLY": "true", "BOOELUO_API_TLS_CERT_FILE": "/run/tls/api.pem", "BOOELUO_API_TLS_KEY_FILE": "/run/tls/api.key"}
	if _, err := loadRole(t, RoleAPI, validYAML, env); err == nil || !strings.Contains(err.Error(), "plain_http_only") {
		t.Fatalf("native TLS silently accepted: %v", err)
	}
	delete(env, "BOOELUO_API_TLS_CERT_FILE")
	delete(env, "BOOELUO_API_TLS_KEY_FILE")
	if _, err := loadRole(t, RoleAPI, validYAML, env); err != nil {
		t.Fatalf("plain upstream: %v", err)
	}
}
