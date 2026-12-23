package config

import (
	"strings"
	"testing"
)

func TestAPIRateLimitConfig(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil || cfg.API.RateLimitRPM != 600 {
		t.Fatalf("default rate_limit_rpm = %d, err = %v", cfg.API.RateLimitRPM, err)
	}
	yaml := strings.Replace(validYAML, "api:\n", "api:\n  rate_limit_rpm: 240\n", 1)
	cfg, err = loadRole(t, RoleAPI, yaml, nil)
	if err != nil || cfg.API.RateLimitRPM != 240 {
		t.Fatalf("YAML rate_limit_rpm = %d, err = %v", cfg.API.RateLimitRPM, err)
	}
	cfg, err = loadRole(t, RoleAPI, yaml, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": "0"})
	if err != nil || cfg.API.RateLimitRPM != 0 {
		t.Fatalf("explicit disable = %d, err = %v", cfg.API.RateLimitRPM, err)
	}
	for _, v := range []string{"-1", "600001", "bad", ""} {
		if _, err := loadRole(t, RoleAPI, validYAML, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": v}); err == nil {
			t.Fatalf("accepted invalid BOOELUO_API_RATE_LIMIT_RPM=%q", v)
		}
	}
	cfg, err = loadRole(t, RoleCoordinator, validYAML, fakeEnv{"BOOELUO_API_RATE_LIMIT_RPM": "240"})
	if err != nil || cfg.API.RateLimitRPM != 0 {
		t.Fatalf("API rate_limit_rpm leaked to coordinator: %d, err=%v", cfg.API.RateLimitRPM, err)
	}
}
