package rootconfig

import (
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// ResolveProviderSecret resolves the credential a provider configuration
// references, without ever reading it unless explicitly asked (plan/config
// never call this automatically; see CONFIGURATION.md section 7: "plan is
// read-only ... no automatic credentials probe").
//
// AuthNone returns an empty Secret and no error: an explicitly unauthenticated
// provider has no credential to resolve. Otherwise exactly one of
// APIKeyEnv/APIKeyFile is set (enforced by Validate); the env source is
// looked up through overlay (process environment over the already-parsed
// dotenv map, absent-vs-empty preserved, CONFIGURATION.md section 5); the
// file source has no fallback if it is missing, unreadable or empty. Errors
// never include the resolved value and name only the configured source
// (environment variable name or file path), never its content.
func ResolveProviderSecret(p AIProviderConfig, overlay func(string) (string, bool), readFile func(string) ([]byte, error)) (secrets.Secret, error) {
	if p.Auth == AuthNone {
		if p.APIKeyEnv != "" || p.APIKeyFile != "" {
			return secrets.Secret{}, fmt.Errorf("auth: none conflicts with a credential source")
		}
		return secrets.Secret{}, nil
	} else if p.Auth != AuthDefault {
		return secrets.Secret{}, fmt.Errorf("unsupported authentication mode")
	}
	if readFile == nil {
		readFile = func(path string) ([]byte, error) { return secrets.ReadFileLimited(path, secrets.MaxLineBytes) }
	}
	switch {
	case p.APIKeyEnv != "" && p.APIKeyFile != "":
		return secrets.Secret{}, fmt.Errorf("exactly one of api_key_env or api_key_file must be set")
	case p.APIKeyEnv != "":
		if overlay == nil {
			return secrets.Secret{}, fmt.Errorf("%s: no environment lookup available", p.APIKeyEnv)
		}
		v, ok := overlay(p.APIKeyEnv)
		if !ok {
			return secrets.Secret{}, fmt.Errorf("%s is not set", p.APIKeyEnv)
		}
		norm, err := secrets.Normalize([]byte(v), secrets.ModeLine)
		if err != nil {
			return secrets.Secret{}, fmt.Errorf("%s: %w", p.APIKeyEnv, err)
		}
		return secrets.New(norm), nil
	case p.APIKeyFile != "":
		raw, err := readFile(p.APIKeyFile)
		if err != nil {
			return secrets.Secret{}, fmt.Errorf("could not read api_key_file")
		}
		norm, err := secrets.Normalize(raw, secrets.ModeLine)
		if err != nil {
			return secrets.Secret{}, fmt.Errorf("api_key_file: %w", err)
		}
		return secrets.New(norm), nil
	default:
		return secrets.Secret{}, fmt.Errorf("no credential source configured")
	}
}
