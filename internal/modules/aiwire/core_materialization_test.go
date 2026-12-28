package aiwire

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func directMaterializationFixture() federation.StoredSnapshot {
	conn, model, embeddingModel := int64(10), int64(20), int64(21)
	temp, max := 0.1, 512
	bindings := []federation.Binding{
		{Role: "vision", ModelRevisionID: model},
		{Role: "content_rating", ModelRevisionID: model},
		{Role: "embedding", ModelRevisionID: embeddingModel},
		{Role: "semantic", ModelRevisionID: embeddingModel},
	}
	eff := make([]federation.EffectiveBinding, len(bindings))
	for i, b := range bindings {
		eff[i] = federation.EffectiveBinding{Role: b.Role, ModelRevisionID: b.ModelRevisionID}
	}
	eff[1].EffectiveParameters = federation.Parameters{Temperature: &temp, MaxOutputTokens: &max}
	return federation.StoredSnapshot{
		JobID: "fixture", CoreResourceID: 3, CoreRevisionID: 30,
		Snapshot: federation.ExecutionSnapshot{
			SchemaVersion: 2, RootKind: "profile", RootResourceID: 3, RootRevisionID: 30,
			JobID: "fixture", SnapshotID: "sha256:" + strings.Repeat("a", 64),
			Revisions: []federation.RegistryRevision{
				{ID: conn, ResourceID: 1, Kind: "connection", CredentialVersion: 3, Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://openrouter.example.invalid/api/v1","credential_ref":"security:demo","credential_version":3,"provider":"openrouter","dialect":"openai_v1","capabilities":["vision","embeddings"],"routing":{"only":["venice/fp8","google-ai-studio"],"data_collection":"deny"}}`)},
				{ID: model, ResourceID: 2, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"qwen/demo","capabilities":["vision"],"modalities":["text","image"],"max_output_tokens":1024,"content_rating_contract":"v2","preprocessing_version":"conditional-v2","routing":{"only":["venice/fp8"]}}`)},
				{ID: embeddingModel, ResourceID: 4, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"google/demo","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":1536,"vector_space_id":"legacy-space","preprocessing_version":"conditional-v2","routing":{"only":["google-ai-studio"]}}`)},
				{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: bindings},
			},
			EffectiveBindings: eff,
		},
	}
}

func TestCoreMaterializationMatchesRuntimeWithoutSecrets(t *testing.T) {
	snap := directMaterializationFixture()
	seen := map[string]bool{}
	for _, role := range []string{"vision", "content_rating", "embedding", "semantic"} {
		m, err := CompileCoreBinding(snap, role)
		if err != nil { t.Fatalf("%s: %v", role, err) }
		if err := m.Profile.Validate(); err != nil { t.Fatal(err) }
		if seen[m.Profile.ID] { t.Fatal("distinct roles share one execution profile") }
		seen[m.Profile.ID] = true
		rb, err := ResolveSnapshotBinding(snap, role, map[string]federation.SecretMaterial{"security:demo": {Version: 3, Value: secrets.New("synthetic-key")}}, &http.Client{}, nil)
		if err != nil { t.Fatal(err) }
		if m.Profile.Fingerprint() != rb.Profile.Fingerprint() { t.Fatal("offline and runtime profiles differ") }
		if strings.Contains(m.Profile.Params, "synthetic-key") || strings.Contains(m.Profile.Params, "security:demo") { t.Fatal("secret reference leaked into execution params") }
		if role == "embedding" || role == "semantic" {
			if m.Space == nil || m.Member == nil || m.Space.ID == "legacy-space" || m.Member.ProfileID != m.Profile.ID {
				t.Fatal("vector identity not pinned to compiled role")
			}
		}
	}
	m, err := CompileCoreBinding(snap, "vision")
	if err != nil { t.Fatal(err) }
	changed := snap
	changed.Snapshot = snap.Snapshot
	changed.Snapshot.EffectiveBindings = append([]federation.EffectiveBinding(nil), snap.Snapshot.EffectiveBindings...)
	temp := 0.7
	changed.Snapshot.EffectiveBindings[0].EffectiveParameters.Temperature = &temp
	n, err := CompileCoreBinding(changed, "vision")
	if err != nil || n.Profile.ID == m.Profile.ID { t.Fatalf("changed effective parameters reused execution identity: %v", err) }
	changed = snap
	changed.JobID, changed.Snapshot.JobID = "another-job", "another-job"
	n, err = CompileCoreBinding(changed, "vision")
	if err != nil || n.Profile.ID != m.Profile.ID { t.Fatalf("job id changed immutable profile identity: %v", err) }
}

func TestCompileCoreReprocessPlanPinsProfiles(t *testing.T) {
	snap := directMaterializationFixture()
	plan, mats, err := CompileCoreReprocessPlan(snap, jobs.P2VisionStep)
	if err != nil { t.Fatal(err) }
	if len(mats) != 2 { t.Fatalf("vision and declared semantic rebuild required, got %d", len(mats)) }
	if err := plan.Validate(); err != nil { t.Fatal(err) }
	for _, m := range mats {
		found := false
		for _, step := range plan.Steps { if step.ProfileID == m.Profile.ID { found = true } }
		if !found { t.Fatalf("materialized role %s not in immutable plan", m.Role) }
	}
	if _, _, err := CompileCoreReprocessPlan(snap, jobs.P2RegionDetectStep); err == nil {
		t.Fatal("missing required binding accepted")
	}
}

func TestCoreNativeOllamaCompilationAndCredentiallessLoopback(t *testing.T){
    snap:=directMaterializationFixture()
    snap.Snapshot.Revisions[0].CredentialVersion=0
    snap.Snapshot.Revisions[0].Settings=json.RawMessage(`{"protocol":"http-json","endpoint":"http://127.0.0.1:11434","provider":"ollama","dialect":"ollama_native","capabilities":["vision","embeddings"]}`)
    snap.Snapshot.Revisions[1].Settings=json.RawMessage(`{"model_code":"fixture:vision","capabilities":["vision"],"modalities":["text","image"],"max_output_tokens":1024,"preprocessing_version":"conditional-v2"}`)
    snap.Snapshot.Revisions[2].Settings=json.RawMessage(`{"model_code":"fixture:embed","capabilities":["embeddings"],"modalities":["text"],"embedding_dimensions":1536}`)
    if err:=snap.Snapshot.Validate();err!=nil{t.Fatal(err)}
    refs,err:=snap.Snapshot.CredentialRefs();if err!=nil||len(refs)!=0{t.Fatalf("credential refs: %v %v",refs,err)}
    pins,err:=snap.Snapshot.CredentialVersionPins();if err!=nil||len(pins)!=0{t.Fatalf("credential pins: %v %v",pins,err)}
    for _,role:=range []string{"vision","content_rating","semantic"}{
        m,err:=CompileCoreBinding(snap,role);if err!=nil{t.Fatalf("%s: %v",role,err)}
        rb,err:=ResolveSnapshotBinding(snap,role,nil,&http.Client{},nil)
        if err!=nil||rb.Profile.Fingerprint()!=m.Profile.Fingerprint()||!strings.Contains(m.Profile.Params,"ollama-native.v1"){t.Fatalf("native pin %s: %v",role,err)}
    }
    if _,err:=CompileCoreBinding(snap,"embedding");err==nil{t.Fatal("native image embedding accepted")}
    for _,bad:=range []string{
        `{"protocol":"http-json","endpoint":"http://192.0.2.1:11434","provider":"ollama","dialect":"ollama_native"}`,
        `{"protocol":"http-json","endpoint":"http://127.0.0.1:11434","credential_ref":"security:key","provider":"ollama","dialect":"ollama_native"}`,
        `{"protocol":"http-json","endpoint":"http://127.0.0.1:11434","tls_policy_ref":"security:key","provider":"ollama","dialect":"ollama_native"}`,
    }{
        snap.Snapshot.Revisions[0].Settings=json.RawMessage(bad)
        if snap.Snapshot.Validate()==nil{t.Fatal("unsafe loopback snapshot accepted")}
    }
}
