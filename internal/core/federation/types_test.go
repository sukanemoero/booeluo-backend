package federation

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func validSnapshot() ExecutionSnapshot {
	depModel := int64(20)
	depConn := int64(10)
	depProfile := int64(30)
	reqTrue := true
	return ExecutionSnapshot{
		SchemaVersion:      1,
		StrategyResourceID: 4,
		StrategyRevisionID: 40,
		JobID:              "job-0001",
		SnapshotID:         "sha256:" + strings.Repeat("a", 64),
		Precedence:         []string{"connection", "model", "profile", "binding"},
		EffectiveBindings: []EffectiveBinding{
			{ModelRevisionID: 20, Role: "vision", Priority: 0, Required: &reqTrue},
		},
		Revisions: []RegistryRevision{
			{ID: 10, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:provider_key_1"}`)},
			{ID: 20, ResourceID: 2, Kind: "model", Settings: json.RawMessage(`{"model_code":"qwen-vl"}`), DependencyID: &depConn},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []Binding{{ModelRevisionID: depModel, Role: "vision", Priority: 0}}},
			{ID: 40, ResourceID: 4, Kind: "strategy", Settings: json.RawMessage(`{"semantics_version":1,"timeout_seconds":60}`), DependencyID: &depProfile},
		},
	}
}

func TestParseCredentialRef(t *testing.T) {
	name, err := ParseCredentialRef("security:openai_prod-1")
	if err != nil || name != "openai_prod-1" {
		t.Fatalf("got %q, %v", name, err)
	}
	for _, bad := range []string{
		"",
		"security:",
		"vault:key",
		"security:../escape",
		"security:a/b",
		"security:a?version=1",
		"security:" + strings.Repeat("a", 97),
		"security:bad space",
	} {
		if _, err := ParseCredentialRef(bad); !errors.Is(err, ErrInvalidCredentialRef) {
			t.Errorf("accepted bad credential_ref %q: %v", bad, err)
		}
	}
}

func TestSubjectKeyIsolation(t *testing.T) {
	k1, err := SubjectKey("https://sec.a/realms/booeluo", "user-1")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := SubjectKey("https://sec.b/realms/booeluo", "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if k1 == k2 {
		t.Fatal("same subject across different issuers collided")
	}
	if len(k1) != 69 || !strings.HasPrefix(k1, "oidc:") {
		t.Fatalf("unexpected key format: %q", k1)
	}
	if _, err := SubjectKey("", "u"); err == nil {
		t.Fatal("empty issuer accepted")
	}
}

func TestExecutionSnapshotValidation(t *testing.T) {
	s := validSnapshot()
	if err := s.Validate(); err != nil {
		t.Fatalf("valid snapshot rejected: %v", err)
	}
	refs, err := s.CredentialRefs()
	if err != nil || len(refs) != 1 || refs[0] != "security:provider_key_1" {
		t.Fatalf("refs = %v, %v", refs, err)
	}

	// Reject plaintext HTTP endpoint in connection settings.
	badHTTP := validSnapshot()
	badHTTP.Revisions[0].Settings = json.RawMessage(`{"protocol":"https-json","endpoint":"http://provider.internal/v1","credential_ref":"security:k1"}`)
	if err := badHTTP.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("http endpoint accepted: %v", err)
	}

	// Reject raw secret key embedded in connection settings.
	badSecret := validSnapshot()
	badSecret.Revisions[0].Settings = json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:k1","api_key":"sk-leak"}`)
	if err := badSecret.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("embedded api_key accepted: %v", err)
	}

	// Reject missing target strategy revision.
	badStrategy := validSnapshot()
	badStrategy.StrategyRevisionID = 999
	if err := badStrategy.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("missing target strategy revision accepted: %v", err)
	}
}

func TestSnapshotAcceptsOnlyTypedProviderRouting(t *testing.T) {
	s := validSnapshot()
	s.Revisions[0].Settings = json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:k1","schema_version":1,"provider":"openrouter","routing":{"only":["venice/fp8"],"require_parameters":true,"data_collection":"deny"},"zero_data_retention":true}`)
	s.Revisions[1].Settings = json.RawMessage(`{"model_code":"qwen/demo:free","routing":{"only":["venice/fp8"],"zdr":true}}`)
	if err := s.Validate(); err != nil {
		t.Fatalf("valid routed snapshot rejected: %v", err)
	}
	for _, routing := range []string{
		`{"only":[]}`, `{"zdr":"true"}`, `{"api_key":"synthetic"}`,
		`{"allow_fallbacks":true}`, `{"only":["nvidia","nvidia"]}`,
	} {
		bad := validSnapshot()
		bad.Revisions[0].Settings = json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:k1","routing":` + routing + `}`)
		if !errors.Is(bad.Validate(), ErrInvalidSnapshot) {
			t.Fatalf("invalid connection routing accepted: %s", routing)
		}
		bad = validSnapshot()
		bad.Revisions[1].Settings = json.RawMessage(`{"model_code":"demo","routing":` + routing + `}`)
		if !errors.Is(bad.Validate(), ErrInvalidSnapshot) {
			t.Fatalf("invalid model routing accepted: %s", routing)
		}
	}
}

func TestDirectProfileSnapshotRootAndPins(t *testing.T) {
	direct := func() ExecutionSnapshot {
		s := validSnapshot()
		s.SchemaVersion = 2
		s.StrategyResourceID, s.StrategyRevisionID = 0, 0
		s.RootKind, s.RootResourceID, s.RootRevisionID = "profile", 3, 30
		s.Revisions = s.Revisions[:3]
		return s
	}
	s := direct()
	if err := s.Validate(); err != nil {
		t.Fatalf("direct profile snapshot rejected: %v", err)
	}
	kind, resource, revision, err := s.RootIdentity()
	if err != nil || kind != "profile" || resource != 3 || revision != 30 {
		t.Fatalf("unexpected root: %s %d/%d %v", kind, resource, revision, err)
	}
	legacy := validSnapshot()
	if err := legacy.Validate(); err != nil {
		t.Fatalf("legacy strategy snapshot rejected: %v", err)
	}
	for _, mutate := range []func(*ExecutionSnapshot){
		func(v *ExecutionSnapshot) { v.RootKind = "strategy" },
		func(v *ExecutionSnapshot) { v.RootRevisionID = 999 },
		func(v *ExecutionSnapshot) { v.StrategyRevisionID = 40 },
		func(v *ExecutionSnapshot) { v.EffectiveBindings[0].ModelRevisionID = 999 },
		func(v *ExecutionSnapshot) { v.EffectiveBindings[0].Role = "rerank" },
		func(v *ExecutionSnapshot) { v.Revisions[1].DependencyID = nil },
		func(v *ExecutionSnapshot) { v.Revisions = append(v.Revisions, v.Revisions[0]) },
		func(v *ExecutionSnapshot) { v.Revisions = append(v.Revisions, RegistryRevision{ID: 99, ResourceID: 99, Kind: "profile", Settings: json.RawMessage(`{}`)}) },
	} {
		bad := direct()
		mutate(&bad)
		if !errors.Is(bad.Validate(), ErrInvalidSnapshot) {
			t.Fatalf("invalid direct profile accepted: %+v", bad)
		}
	}
}

func TestConnectionEndpointPolicyValidation(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{`"public"`, true}, {`"private_approved"`, true}, {`"anything"`, false}, {`null`, false}, {`{}`, false},
	} {
		rev := RegistryRevision{Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://api.example.invalid/v1","credential_ref":"security:demo","endpoint_policy":` + tc.value + `}`)}
		if err := ValidateRegistryConnection(rev); (err == nil) != tc.valid {
			t.Fatalf("policy %s: %v", tc.value, err)
		}
	}
}
