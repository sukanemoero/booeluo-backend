package aiwire

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

type queryPinStub struct{ consent bool }

func (p queryPinStub) PinImageQuery(_ context.Context, _ string, src federation.NativeMediaSource) (postgres.ImageQueryPin, error) {
	if !p.consent {
		return postgres.ImageQueryPin{}, transfer.ErrNotApproved
	}
	return postgres.ImageQueryPin{AssetID: "10000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, Source: src}, nil
}

type queryResultQueue struct{ *memSearchTaskQueue }

func (q queryResultQueue) Wait(_ context.Context, id string, _ time.Duration) (postgres.CoreSearchTask, error) {
	task := q.tasks[id]
	task.State = "succeeded"
	task.ResultJSON = []byte(`{"vector":[0.5,0.5,0.5,0.5]}`)
	return task, nil
}

func TestImageQueryRequiresConsentAndBindsExactSourceBeforeEnqueue(t *testing.T) {
	conn := int64(10)
	graph := federation.RuntimeContext{
		SchemaVersion: 1, Kind: "profile", ResourceID: 21, RevisionID: 42,
		Revisions: []federation.RegistryRevision{
			{ID: 10, ResourceID: 7, Kind: "connection", Settings: json.RawMessage(`{"dialect":"openai_v1","protocol":"http-json","auth":"none","endpoint":"http://127.0.0.1:8010/v1","capabilities":["embeddings"]}`)},
			{ID: 11, ResourceID: 8, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"image-embed-v1","modalities":["image"],"capabilities":["embeddings"],"embedding_dimensions":4}`)},
			{ID: 42, ResourceID: 21, Kind: "profile", Settings: json.RawMessage(`{"workflow_contract":"search","search_config":{"query_modalities":["image"]}}`), Bindings: []federation.Binding{{Role: "query_embedding", ModelRevisionID: 11}}},
		},
		EffectiveBindings: []federation.EffectiveBinding{{Role: "query_embedding", ModelRevisionID: 11}},
	}
	src := federation.NativeMediaSource{SchemaVersion: 1, PostID: 102, IngestionID: "11111111-1111-4111-8111-111111111102", MediaRevision: 1, SHA256: strings.Repeat("c", 64), MD5: strings.Repeat("c", 32), FileSize: 100, ContentType: "image/png", VerifiedAt: time.Now().UTC()}
	q := queryResultQueue{newMemSearchTaskQueue()}
	store := &memSnapshotStore{snaps: map[string]federation.StoredSnapshot{}}
	exec := NewCoreSearchTaskExecutor(&stubSearchAcquirer{store: store, graph: graph}, q, "")
	owner, err := federation.SubjectKey("https://sec.example", "alice")
	if err != nil {
		t.Fatal(err)
	}
	bound := ""
	bind := func(_ context.Context, s federation.StoredSnapshot, received federation.NativeMediaSource, tok secrets.Secret) error {
		if !jobs.ValidTraceID(s.JobID) || !src.Same(received) || len(q.tasks) != 0 || tok.Empty() {
			t.Fatal("unsafe binding")
		}
		bound = s.JobID
		return nil
	}
	run := func() ([]float32, error) {
		return exec.EmbedImageQuery(context.Background(), owner, graph, "query_embedding", src, secrets.New("synthetic-token"))
	}
	exec.EnableImageQueries(queryPinStub{false}, bind)
	if _, err := run(); !errors.Is(err, transfer.ErrNotApproved) || len(store.snaps) != 0 || len(q.tasks) != 0 {
		t.Fatalf("unapproved image reached admission: %v", err)
	}
	exec.EnableImageQueries(queryPinStub{true}, bind)
	if v, err := run(); err != nil || len(v) != 4 || bound == "" || len(q.tasks) != 1 {
		t.Fatalf("query failed: %v", err)
	}
	for _, task := range q.tasks {
		var pin postgres.ImageQueryPin
		if task.SnapshotJobID != bound || task.Kind != "embed_image" || strings.Contains(string(task.PayloadJSON), "synthetic-token") ||
			json.Unmarshal(task.PayloadJSON, &pin) != nil || !pin.Source.Same(src) {
			t.Fatal("unexpected task contents")
		}
	}
	graph.Revisions[2].Settings = json.RawMessage(`{"workflow_contract":"search","search_config":{"query_modalities":["text"]}}`)
	if _, err := run(); err == nil || len(q.tasks) != 1 {
		t.Fatal("text-only policy accepted image")
	}
}
