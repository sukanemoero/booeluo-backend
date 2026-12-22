package config

import (
	"os"
	"strings"
	"testing"
)

func TestFederationIntegratedModeForbidsStaticFallbackAndCoreAudience(t *testing.T) {
	integratedYAML := `
postgres:
  host: pg.internal
  port: 5432
  database: booeluo
  user: booeluo_app
  password_file: /run/secrets/pg_pw
federation:
  mode: integrated
  oidc:
    issuer: https://security.internal:18443/realms/booeluo
    jwks_url: https://security.internal:18443/realms/booeluo/protocol/openid-connect/certs
    audience: backend-api
    admin_scopes: [backend.jobs.admin]
    transport:
      mode: native_tls
      ca_file: /run/tls/security-ca.pem
  delegation:
    enabled: true
    issuer: https://security.internal:18443/realms/booeluo
    token_url: https://security.internal:18443/realms/booeluo/protocol/openid-connect/token
    jwks_url: https://security.internal:18443/realms/booeluo/protocol/openid-connect/certs
    required_spiffe_san: spiffe://security.example.internal/workload/backend
    transport:
      mode: native_tls
      ca_file: /run/tls/security-ca.pem
      cert_file: /run/tls/workload.crt
      key_file: /run/tls/workload.key
  openbao:
    enabled: true
    address: https://openbao.internal:18200
    cert_role: backend-provider-reader
    kv_mount: secret
    kv_prefix: providers
    allowed_refs: [security:openai_prod]
    pinned_versions:
      security:openai_prod: 2
    transport:
      mode: explicit_proxy
      proxy_url: http://127.0.0.1:15001
      ca_file: /run/tls/vault-ca.pem
      cert_file: /run/tls/workload.crt
      key_file: /run/tls/workload.key
  core:
    enabled: true
    base_url: https://core.internal:8443
    transport:
      mode: native_tls
      ca_file: /run/tls/core-ca.pem
api:
  listen_address: 127.0.0.1:8080
`
	files := map[string][]byte{
		"/etc/booeluo/config.yaml": []byte(integratedYAML),
		"/run/secrets/pg_pw":       []byte("pg-secret-password-0123456789abcdef\n"),
	}
	read := func(p string) ([]byte, error) {
		b, ok := files[p]
		if !ok {
			return nil, os.ErrNotExist
		}
		return b, nil
	}
	cfg, err := Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: read})
	if err != nil {
		t.Fatalf("valid integrated config rejected: %v", err)
	}
	if !cfg.Federation.IsIntegrated() || len(cfg.API.Principals) != 0 {
		t.Fatalf("unexpected integrated config: %+v", cfg.Federation)
	}

	// Reject Core-only audience ("core-api") for Backend API.
	badAud := strings.Replace(integratedYAML, "audience: backend-api", "audience: core-api", 1)
	files["/etc/booeluo/config.yaml"] = []byte(badAud)
	if _, err := Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: read}); err == nil || !strings.Contains(err.Error(), "core-api") {
		t.Fatalf("core-api audience accepted for Backend: %v", err)
	}

	// Reject static admin bearer principal fallback in integrated mode.
	withStatic := integratedYAML + "  principals:\n    - name: admin\n      role: admin\n      token: " + testAdminToken + "\n"
	files["/etc/booeluo/config.yaml"] = []byte(withStatic)
	if _, err := Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: read}); err == nil || !strings.Contains(err.Error(), "static api.principals") {
		t.Fatalf("static admin fallback accepted in integrated mode: %v", err)
	}

	// Reject plaintext http Core URL.
	badHTTP := strings.Replace(integratedYAML, "https://core.internal:8443", "http://core.internal:8443", 1)
	files["/etc/booeluo/config.yaml"] = []byte(badHTTP)
	if _, err := Load(LoadOptions{Role: RoleAPI, Path: "/etc/booeluo/config.yaml", LookupEnv: fakeEnv{}.lookup, ReadFile: read}); err == nil || !strings.Contains(err.Error(), "https") {
		t.Fatalf("http Core URL accepted: %v", err)
	}
}
