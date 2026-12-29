package federation

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// ErrCredentialVersionConflict indicates an OpenBao KV v2 CAS mismatch when
// writing a credential bundle.
var ErrCredentialVersionConflict = errors.New("federation: credential version conflict")

var (
	authHeaderNameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{1,63}$`)
	modelCodeRe      = regexp.MustCompile(`^[a-zA-Z0-9_./:-]{1,120}$`)
	ollamaBadPathRe  = regexp.MustCompile(`/(?:api(?:/.*)?|v[0-9]+(?:/.*)?)$`)
)

var forbiddenAuthHeaders = map[string]bool{
	"authorization":           true,
	"proxy-authorization":     true,
	"proxy-authenticate":      true,
	"proxy-connection":        true,
	"connection":              true,
	"keep-alive":              true,
	"te":                      true,
	"trailer":                 true,
	"transfer-encoding":       true,
	"upgrade":                 true,
	"host":                    true,
	"content-length":          true,
	"content-type":            true,
	"content-encoding":        true,
	"accept":                  true,
	"accept-encoding":         true,
	"expect":                  true,
	"cookie":                  true,
	"set-cookie":              true,
	"forwarded":               true,
	"x-real-ip":               true,
	"via":                     true,
	"origin":                  true,
	"referer":                 true,
	"user-agent":              true,
	"x-csrf-token":            true,
	"x-xsrf-token":            true,
	"x-core-bearer-token":     true,
	"x-core-delegation-token": true,
	"x-core-resource-id":      true,
}

var forbiddenAuthHeaderPrefixes = []string{"sec-", "proxy-", "x-forwarded-", "cf-"}

var secretSettingKeys = map[string]bool{
	"api_key": true, "secret": true, "password": true, "private_key": true,
	"client_key": true, "token": true, "pem": true, "authorization": true,
}

// ValidateAuthHeaderName enforces strict syntax and denylist rules for
// api_key_header mode, matching Core and Frontend identically.
func ValidateAuthHeaderName(name string) error {
	if !authHeaderNameRe.MatchString(name) {
		return fmt.Errorf("%w: invalid auth_header_name syntax", ErrInvalidSnapshot)
	}
	lower := strings.ToLower(name)
	if forbiddenAuthHeaders[lower] {
		return fmt.Errorf("%w: auth_header_name %q is reserved", ErrInvalidSnapshot, name)
	}
	for _, prefix := range forbiddenAuthHeaderPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return fmt.Errorf("%w: auth_header_name %q uses reserved prefix", ErrInvalidSnapshot, name)
		}
	}
	return nil
}

func containsSecretKey(v any) bool {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if secretSettingKeys[strings.ToLower(k)] {
				return true
			}
			if containsSecretKey(val) {
				return true
			}
		}
	case []any:
		for _, item := range x {
			if containsSecretKey(item) {
				return true
			}
		}
	}
	return false
}

func isJSONIntInRange(v any, minVal, maxVal int64) bool {
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
		return false
	}
	n := int64(f)
	return n >= minVal && n <= maxVal
}

func isJSONNumInRange(v any, minVal, maxVal float64) bool {
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return false
	}
	return f >= minVal && f <= maxVal
}

func isValidOptionalString(v any, minLen, maxLen int) bool {
	s, ok := v.(string)
	if !ok || len(s) < minLen || len(s) > maxLen || strings.TrimSpace(s) == "" {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func isValidStringList(v any, allowed []string) bool {
	list, ok := v.([]any)
	if !ok || len(list) > len(allowed) {
		return false
	}
	seen := make(map[string]bool, len(list))
	for _, item := range list {
		s, ok := item.(string)
		if !ok || !slices.Contains(allowed, s) || seen[s] {
			return false
		}
		seen[s] = true
	}
	return true
}

func validateParametersMap(v any, maxTokensCeiling int64) error {
	m, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("%w: parameters must be an object", ErrInvalidSnapshot)
	}
	for k, val := range m {
		switch k {
		case "temperature":
			if !isJSONNumInRange(val, 0, 2) {
				return fmt.Errorf("%w: temperature out of bounds", ErrInvalidSnapshot)
			}
		case "top_p":
			if !isJSONNumInRange(val, 0, 1) || val.(float64) == 0 {
				return fmt.Errorf("%w: top_p out of bounds", ErrInvalidSnapshot)
			}
		case "max_output_tokens":
			if !isJSONIntInRange(val, 1, maxTokensCeiling) {
				return fmt.Errorf("%w: max_output_tokens out of bounds", ErrInvalidSnapshot)
			}
		default:
			return fmt.Errorf("%w: unexpected parameter key %q", ErrInvalidSnapshot, k)
		}
	}
	return nil
}

// ValidateRegistrySettings validates Connection, Model, Profile, or Strategy
// settings against the shared cross-service contract.
func ValidateRegistrySettings(kind string, rawBytes json.RawMessage, allowLoopbackHTTP bool) error {
	var raw map[string]any
	if err := json.Unmarshal(rawBytes, &raw); err != nil || raw == nil {
		return fmt.Errorf("%w: invalid %s settings JSON", ErrInvalidSnapshot, kind)
	}
	if containsSecretKey(raw) {
		return fmt.Errorf("%w: secret key forbidden in %s settings", ErrInvalidSnapshot, kind)
	}
	switch kind {
	case "connection":
		return validateConnectionSettingsMap(raw, allowLoopbackHTTP)
	case "model":
		return validateModelSettingsMap(raw)
	case "profile":
		return validateProfileSettingsMap(raw)
	case "strategy":
		return validateStrategySettingsMap(raw)
	default:
		return fmt.Errorf("%w: unknown registry kind %q", ErrInvalidSnapshot, kind)
	}
}

func validateConnectionSettingsMap(raw map[string]any, allowLoopbackHTTP bool) error {
	allowedKeys := map[string]bool{
		"protocol": true, "endpoint": true, "credential_ref": true, "credential_version": true,
		"provider": true, "dialect": true, "auth": true, "auth_header_name": true,
		"tls_policy_ref": true, "tls_ca_ref": true, "tls_client_cert_ref": true,
		"tls_client_key_ref": true, "tls_policy_version": true, "endpoint_policy": true,
		"connect_timeout_seconds": true, "read_timeout_seconds": true, "max_request_bytes": true,
		"rate_limit_rpm": true, "max_concurrency": true, "budget_usd_daily": true,
		"zero_data_retention": true, "routing": true, "capabilities": true,
		"enabled": true, "schema_version": true,
	}
	for k := range raw {
		if !allowedKeys[k] {
			return fmt.Errorf("%w: unexpected connection setting key %q", ErrInvalidSnapshot, k)
		}
	}
	proto, _ := raw["protocol"].(string)
	endpoint, _ := raw["endpoint"].(string)
	if len(endpoint) == 0 || len(endpoint) > 512 {
		return fmt.Errorf("%w: invalid connection endpoint", ErrInvalidSnapshot)
	}
	if proto == "http-json" {
		if !allowLoopbackHTTP {
			return fmt.Errorf("%w: loopback HTTP is disabled", ErrInvalidSnapshot)
		}
		if raw["endpoint_policy"] == "public" {
			return fmt.Errorf("%w: loopback HTTP cannot have public endpoint_policy", ErrInvalidSnapshot)
		}
		for _, k := range []string{"credential_ref", "credential_version", "auth_header_name", "tls_policy_ref", "tls_policy_version", "tls_ca_ref", "tls_client_cert_ref", "tls_client_key_ref"} {
			if _, exists := raw[k]; exists {
				return fmt.Errorf("%w: HTTP cannot carry %s", ErrInvalidSnapshot, k)
			}
		}
		if a, exists := raw["auth"]; exists && a != "none" {
			return fmt.Errorf("%w: HTTP cannot use credential auth %v", ErrInvalidSnapshot, a)
		}
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery ||
			(u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") {
			return fmt.Errorf("%w: HTTP requires an unauthenticated loopback endpoint", ErrInvalidSnapshot)
		}
	} else if proto == "https-json" {
		u, err := url.Parse(endpoint)
		if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("%w: connection endpoint must be an HTTPS URL", ErrInvalidSnapshot)
		}
		credRef, _ := raw["credential_ref"].(string)
		if _, err := ParseCredentialRef(credRef); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidSnapshot, err)
		}
		authMode := "bearer"
		if a, exists := raw["auth"]; exists {
			s, ok := a.(string)
			if !ok || (s != "bearer" && s != "api_key_header") {
				return fmt.Errorf("%w: invalid connection auth mode", ErrInvalidSnapshot)
			}
			authMode = s
		}
		if authMode == "api_key_header" {
			hn, ok := raw["auth_header_name"].(string)
			if !ok {
				return fmt.Errorf("%w: api_key_header requires auth_header_name", ErrInvalidSnapshot)
			}
			if err := ValidateAuthHeaderName(hn); err != nil {
				return err
			}
		} else if _, exists := raw["auth_header_name"]; exists {
			return fmt.Errorf("%w: auth_header_name is only valid for api_key_header auth", ErrInvalidSnapshot)
		}
	} else {
		return fmt.Errorf("%w: unsupported connection protocol %q", ErrInvalidSnapshot, proto)
	}

	if v, exists := raw["schema_version"]; exists && !isJSONIntInRange(v, 1, 1) {
		return fmt.Errorf("%w: unsupported connection schema_version", ErrInvalidSnapshot)
	}
	if v, exists := raw["provider"]; exists {
		s, ok := v.(string)
		if !ok || !slices.Contains([]string{"openai_compatible", "openrouter", "groq", "litellm", "ollama", "vllm", "custom"}, s) {
			return fmt.Errorf("%w: invalid provider", ErrInvalidSnapshot)
		}
	}
	if v, exists := raw["dialect"]; exists {
		s, ok := v.(string)
		if !ok || (s != "openai_v1" && s != "ollama_native") {
			return fmt.Errorf("%w: unsupported dialect %v", ErrInvalidSnapshot, v)
		}
	}
	if v, exists := raw["endpoint_policy"]; exists && v != "public" && v != "private_approved" {
		return fmt.Errorf("%w: invalid endpoint_policy", ErrInvalidSnapshot)
	}
	for _, refKey := range []string{"tls_policy_ref", "tls_ca_ref", "tls_client_cert_ref", "tls_client_key_ref"} {
		if v, exists := raw[refKey]; exists {
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("%w: invalid %s", ErrInvalidSnapshot, refKey)
			}
			if _, err := ParseCredentialRef(s); err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidSnapshot, err)
			}
		}
	}
	_, hasCert := raw["tls_client_cert_ref"]
	_, hasKey := raw["tls_client_key_ref"]
	if hasCert != hasKey {
		return fmt.Errorf("%w: partial mTLS client certificate/key reference", ErrInvalidSnapshot)
	}
	if v, exists := raw["credential_version"]; exists && !isJSONIntInRange(v, 1, 1_000_000) {
		return fmt.Errorf("%w: invalid credential_version", ErrInvalidSnapshot)
	}
	if v, exists := raw["tls_policy_version"]; exists && !isJSONIntInRange(v, 1, 1_000_000) {
		return fmt.Errorf("%w: invalid tls_policy_version", ErrInvalidSnapshot)
	}
	if v, exists := raw["enabled"]; exists {
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("%w: enabled must be boolean", ErrInvalidSnapshot)
		}
	}
	if v, exists := raw["zero_data_retention"]; exists {
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("%w: zero_data_retention must be boolean", ErrInvalidSnapshot)
		}
	}
	allCaps := []string{"chat", "embeddings", "image_generation", "vision", "speech_to_text", "text_to_speech", "content_rating", "regions", "rerank"}
	if v, exists := raw["capabilities"]; exists && !isValidStringList(v, allCaps) {
		return fmt.Errorf("%w: invalid capabilities", ErrInvalidSnapshot)
	}
	if raw["dialect"] == "ollama_native" {
		if raw["provider"] != "ollama" {
			return fmt.Errorf("%w: ollama_native requires provider ollama", ErrInvalidSnapshot)
		}
		if proto == "https-json" && raw["auth"] != nil && raw["auth"] != "bearer" {
			return fmt.Errorf("%w: ollama_native HTTPS only supports bearer auth", ErrInvalidSnapshot)
		}
		if u, err := url.Parse(endpoint); err == nil && ollamaBadPathRe.MatchString(u.Path) {
			return fmt.Errorf("%w: ollama_native endpoint must omit /api or /v1 suffix", ErrInvalidSnapshot)
		}
		if caps, exists := raw["capabilities"]; exists && !isValidStringList(caps, []string{"chat", "vision", "embeddings", "content_rating", "regions"}) {
			return fmt.Errorf("%w: unsupported ollama_native capability", ErrInvalidSnapshot)
		}
		if raw["zero_data_retention"] == true {
			return fmt.Errorf("%w: ollama_native does not support zero_data_retention", ErrInvalidSnapshot)
		}
	}
	if v, exists := raw["max_request_bytes"]; exists && !isJSONIntInRange(v, 1024, 16_777_216) {
		return fmt.Errorf("%w: max_request_bytes out of bounds", ErrInvalidSnapshot)
	}
	if v, exists := raw["connect_timeout_seconds"]; exists && !isJSONIntInRange(v, 1, 30) {
		return fmt.Errorf("%w: connect_timeout_seconds out of bounds", ErrInvalidSnapshot)
	}
	if v, exists := raw["read_timeout_seconds"]; exists && !isJSONIntInRange(v, 1, 120) {
		return fmt.Errorf("%w: read_timeout_seconds out of bounds", ErrInvalidSnapshot)
	}
	if v, exists := raw["rate_limit_rpm"]; exists && !isJSONIntInRange(v, 1, 100_000) {
		return fmt.Errorf("%w: rate_limit_rpm out of bounds", ErrInvalidSnapshot)
	}
	if v, exists := raw["max_concurrency"]; exists && !isJSONIntInRange(v, 1, 256) {
		return fmt.Errorf("%w: max_concurrency out of bounds", ErrInvalidSnapshot)
	}
	if v, exists := raw["budget_usd_daily"]; exists && !isJSONNumInRange(v, 0, 1_000_000) {
		return fmt.Errorf("%w: budget_usd_daily out of bounds", ErrInvalidSnapshot)
	}
	if routing, exists := raw["routing"]; exists {
		if raw["provider"] != "openrouter" {
			return fmt.Errorf("%w: routing only supported for openrouter", ErrInvalidSnapshot)
		}
		if !validSnapshotRouting(routing) {
			return fmt.Errorf("%w: invalid connection routing policy", ErrInvalidSnapshot)
		}
		if rm, ok := routing.(map[string]any); ok && raw["zero_data_retention"] == true && rm["zdr"] == false {
			return fmt.Errorf("%w: zero_data_retention conflicts with routing.zdr=false", ErrInvalidSnapshot)
		}
	}
	return nil
}

func validateModelSettingsMap(raw map[string]any) error {
	allowedKeys := map[string]bool{
		"schema_version": true, "model_code": true, "display_name": true, "upstream_revision": true,
		"capabilities": true, "modalities": true, "embedding_dimensions": true, "context_window": true,
		"max_output_tokens": true, "default_params": true, "pricing": true, "vector_space_id": true,
		"preprocessing_version": true, "content_rating_contract": true, "routing": true, "truncate": true,
	}
	for k := range raw {
		if !allowedKeys[k] {
			return fmt.Errorf("%w: unexpected model setting key %q", ErrInvalidSnapshot, k)
		}
	}
	code, ok := raw["model_code"].(string)
	if !ok || !modelCodeRe.MatchString(code) {
		return fmt.Errorf("%w: invalid model_code", ErrInvalidSnapshot)
	}
	if v, exists := raw["schema_version"]; exists && !isJSONIntInRange(v, 1, 1) {
		return fmt.Errorf("%w: invalid model schema_version", ErrInvalidSnapshot)
	}
	for _, pair := range []struct {
		key string
		max int
	}{
		{"display_name", 120}, {"upstream_revision", 120}, {"vector_space_id", 120},
		{"preprocessing_version", 64}, {"content_rating_contract", 64},
	} {
		if v, exists := raw[pair.key]; exists && !isValidOptionalString(v, 1, pair.max) {
			return fmt.Errorf("%w: invalid model %s", ErrInvalidSnapshot, pair.key)
		}
	}
	allCaps := []string{"chat", "embeddings", "image_generation", "vision", "speech_to_text", "text_to_speech", "content_rating", "regions", "rerank"}
	hasEmbed := false
	if v, exists := raw["capabilities"]; exists {
		if !isValidStringList(v, allCaps) {
			return fmt.Errorf("%w: invalid model capabilities", ErrInvalidSnapshot)
		}
		for _, item := range v.([]any) {
			if item == "embeddings" {
				hasEmbed = true
			}
		}
	}
	if v, exists := raw["modalities"]; exists && !isValidStringList(v, []string{"text", "image", "audio", "video"}) {
		return fmt.Errorf("%w: invalid model modalities", ErrInvalidSnapshot)
	}
	if v, exists := raw["embedding_dimensions"]; exists {
		if !hasEmbed || !isJSONIntInRange(v, 1, 65_536) {
			return fmt.Errorf("%w: invalid embedding_dimensions", ErrInvalidSnapshot)
		}
	}
	if v, exists := raw["truncate"]; exists {
		if _, ok := v.(bool); !ok || !hasEmbed {
			return fmt.Errorf("%w: invalid truncate setting", ErrInvalidSnapshot)
		}
	}
	ceiling := int64(1_048_576)
	if v, exists := raw["context_window"]; exists {
		if !isJSONIntInRange(v, 1, 1_048_576) {
			return fmt.Errorf("%w: invalid context_window", ErrInvalidSnapshot)
		}
		ceiling = int64(v.(float64))
	}
	maxOut := ceiling
	if v, exists := raw["max_output_tokens"]; exists {
		if !isJSONIntInRange(v, 1, ceiling) {
			return fmt.Errorf("%w: invalid max_output_tokens", ErrInvalidSnapshot)
		}
		maxOut = int64(v.(float64))
	}
	if dp, exists := raw["default_params"]; exists {
		if err := validateParametersMap(dp, maxOut); err != nil {
			return err
		}
	}
	if pr, exists := raw["pricing"]; exists {
		pm, ok := pr.(map[string]any)
		if !ok || len(pm) == 0 {
			return fmt.Errorf("%w: pricing must be a non-empty object", ErrInvalidSnapshot)
		}
		for k, v := range pm {
			switch k {
			case "input_per_1m_usd", "output_per_1m_usd", "image_per_1m_usd", "request_usd":
				if !isJSONNumInRange(v, 0, 10_000) {
					return fmt.Errorf("%w: invalid pricing %s", ErrInvalidSnapshot, k)
				}
			case "currency":
				if v != "USD" {
					return fmt.Errorf("%w: pricing currency must be USD", ErrInvalidSnapshot)
				}
			case "provenance":
				if !isValidOptionalString(v, 1, 120) {
					return fmt.Errorf("%w: invalid pricing provenance", ErrInvalidSnapshot)
				}
			default:
				return fmt.Errorf("%w: unexpected pricing key %q", ErrInvalidSnapshot, k)
			}
		}
	}
	if routing, exists := raw["routing"]; exists && !validSnapshotRouting(routing) {
		return fmt.Errorf("%w: invalid model routing policy", ErrInvalidSnapshot)
	}
	return nil
}

func validateProfileSettingsMap(raw map[string]any) error {
	allowedKeys := map[string]bool{
		"schema_version": true, "workflow_contract": true, "workflow_version": true,
		"overrides": true, "search_config": true,
	}
	for k := range raw {
		if !allowedKeys[k] {
			return fmt.Errorf("%w: unexpected profile setting key %q", ErrInvalidSnapshot, k)
		}
	}
	if v, exists := raw["schema_version"]; exists && !isJSONIntInRange(v, 1, 1) {
		return fmt.Errorf("%w: invalid profile schema_version", ErrInvalidSnapshot)
	}
	contract := ""
	if v, exists := raw["workflow_contract"]; exists {
		s, ok := v.(string)
		if !ok || (s != "analysis" && s != "search") {
			return fmt.Errorf("%w: invalid workflow_contract", ErrInvalidSnapshot)
		}
		contract = s
	}
	if v, exists := raw["workflow_version"]; exists {
		if contract == "" || !isJSONIntInRange(v, 1, 1) {
			return fmt.Errorf("%w: invalid workflow_version", ErrInvalidSnapshot)
		}
	}
	if ov, exists := raw["overrides"]; exists {
		if err := validateParametersMap(ov, 1_048_576); err != nil {
			return err
		}
	}
	if sc, exists := raw["search_config"]; exists {
		if contract != "search" {
			return fmt.Errorf("%w: search_config requires workflow_contract=search", ErrInvalidSnapshot)
		}
		sm, ok := sc.(map[string]any)
		if !ok {
			return fmt.Errorf("%w: search_config must be an object", ErrInvalidSnapshot)
		}
		for k, v := range sm {
			switch k {
			case "target_representation":
				s, ok := v.(string)
				if !ok || !slices.Contains([]string{"embedding", "semantic", "affective", "subject", "region_embedding", "enriched"}, s) {
					return fmt.Errorf("%w: invalid target_representation", ErrInvalidSnapshot)
				}
			case "query_modalities":
				if !isValidStringList(v, []string{"text", "image"}) {
					return fmt.Errorf("%w: invalid query_modalities", ErrInvalidSnapshot)
				}
			case "default_top_k":
				if !isJSONIntInRange(v, 1, 100) {
					return fmt.Errorf("%w: invalid default_top_k", ErrInvalidSnapshot)
				}
			case "rerank":
				rm, ok := v.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: rerank config must be an object", ErrInvalidSnapshot)
				}
				var candLim, retLim int64
				for rk, rv := range rm {
					switch rk {
					case "enabled":
						if _, ok := rv.(bool); !ok {
							return fmt.Errorf("%w: rerank.enabled must be boolean", ErrInvalidSnapshot)
						}
					case "candidate_limit":
						if !isJSONIntInRange(rv, 1, 128) {
							return fmt.Errorf("%w: invalid rerank.candidate_limit", ErrInvalidSnapshot)
						}
						candLim = int64(rv.(float64))
					case "return_limit":
						if !isJSONIntInRange(rv, 1, 100) {
							return fmt.Errorf("%w: invalid rerank.return_limit", ErrInvalidSnapshot)
						}
						retLim = int64(rv.(float64))
					case "failure_policy":
						if rv != "required" && rv != "optional" {
							return fmt.Errorf("%w: invalid rerank.failure_policy", ErrInvalidSnapshot)
						}
					default:
						return fmt.Errorf("%w: unexpected rerank key %q", ErrInvalidSnapshot, rk)
					}
				}
				if candLim > 0 && retLim > 0 && retLim > candLim {
					return fmt.Errorf("%w: rerank.return_limit exceeds candidate_limit", ErrInvalidSnapshot)
				}
			default:
				return fmt.Errorf("%w: unexpected search_config key %q", ErrInvalidSnapshot, k)
			}
		}
	}
	return nil
}

func validateStrategySettingsMap(raw map[string]any) error {
	allowedKeys := map[string]bool{
		"semantics_version": true, "timeout_seconds": true, "max_attempts": true,
		"selection": true, "retry_backoff_ms": true, "max_concurrency": true, "budget_tokens": true,
	}
	for k := range raw {
		if !allowedKeys[k] {
			return fmt.Errorf("%w: unexpected strategy setting key %q", ErrInvalidSnapshot, k)
		}
	}
	if !isJSONIntInRange(raw["semantics_version"], 1, 1) || !isJSONIntInRange(raw["timeout_seconds"], 1, 120) {
		return fmt.Errorf("%w: invalid strategy required fields", ErrInvalidSnapshot)
	}
	if v, exists := raw["max_attempts"]; exists && !isJSONIntInRange(v, 1, 5) {
		return fmt.Errorf("%w: invalid max_attempts", ErrInvalidSnapshot)
	}
	if v, exists := raw["retry_backoff_ms"]; exists && !isJSONIntInRange(v, 0, 60_000) {
		return fmt.Errorf("%w: invalid retry_backoff_ms", ErrInvalidSnapshot)
	}
	if v, exists := raw["max_concurrency"]; exists && !isJSONIntInRange(v, 1, 16) {
		return fmt.Errorf("%w: invalid max_concurrency", ErrInvalidSnapshot)
	}
	if v, exists := raw["budget_tokens"]; exists && !isJSONIntInRange(v, 1, 1_048_576) {
		return fmt.Errorf("%w: invalid budget_tokens", ErrInvalidSnapshot)
	}
	if v, exists := raw["selection"]; exists && v != "ordered" && v != "primary_only" {
		return fmt.Errorf("%w: invalid selection", ErrInvalidSnapshot)
	}
	return nil
}
