package postgres

import (
    "crypto/sha256"
    "encoding/json"
    "strings"
    "testing"

    "github.com/sukanemoero/booeluo-backend/internal/core/federation"
    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
    "github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
    "github.com/sukanemoero/booeluo-backend/internal/core/storage"
    "github.com/sukanemoero/booeluo-backend/internal/core/transfer"
    "github.com/sukanemoero/booeluo-backend/internal/core/vectors"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// No provider calls: prove the grant receipt alone cannot expose a runnable
// job, and failed materialization rolls back all newly registered identities.
func TestIntegrationCoreReprocessAdmission(t *testing.T) {
    f := newStorageFixture(t)
    ctx := testCtx(t)
    const issuer = "https://security.internal/realms/booeluo"
    const subject = "core-admission-user"
    owner, err := federation.SubjectKey(issuer, subject)
    if err != nil { t.Fatal(err) }
    const data = "synthetic-stored-bytes"
    up, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/core-admission.png", data), uploadBuilder(owner, "core-upload"))
    if err != nil || !created { t.Fatalf("upload: %v %v", created, err) }
    steps, err := f.jobs.Steps(ctx, up.ID)
    if err != nil || len(steps) != 1 { t.Fatalf("storage plan: %v %v", steps, err) }
    lease := f.lease(t, steps[0])
    op, _, err := f.store.Open(ctx, lease, storage.Input{AssetID: up.AssetID, AssetRevision: 1, Instance: testInstance, UploadSHA256: sha256.Sum256([]byte(data)), UploadSize: int64(len(data)), MediaType: "image/png"})
    if err != nil { t.Fatal(err) }
    if _, err := f.store.MarkSending(ctx, lease, op.ID, 3); err != nil { t.Fatal(err) }
    f.observed(t, lease, op.ID, 41)
    if _, err := f.store.CompleteStored(ctx, lease, op.ID, stored(41, data)); err != nil { t.Fatal(err) }
    req := jobs.ReprocessRequest{Principal: owner, AssetID: up.AssetID, Revision: 1, Generation: up.AssetGeneration, Target: jobs.P2EmbedImageStep, Key: "core-reprocess"}
    id := jobs.CoreReprocessJobID(owner, req.Key)
    conn, model := int64(10), int64(20)
    binding := federation.Binding{Role: "embedding", ModelRevisionID: model}
    snap := federation.ExecutionSnapshot{
        SchemaVersion: 2, RootKind: "profile", RootResourceID: 3, RootRevisionID: 30,
        JobID: id, SnapshotID: "sha256:" + strings.Repeat("d", 64),
        Revisions: []federation.RegistryRevision{
            {ID: conn, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.example.invalid/v1","credential_ref":"security:key","provider":"openrouter","routing":{"only":["google-ai-studio"]}}`)},
            {ID: model, ResourceID: 2, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"google/demo","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":1536}`)},
            {ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{binding}},
        },
        EffectiveBindings: []federation.EffectiveBinding{{Role: "embedding", ModelRevisionID: model}},
    }
    receipt := federation.StoredSnapshot{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, SnapshotID: snap.SnapshotID, SubjectIssuer: issuer, SubjectID: subject, GrantJTI: "core-admission-test", WorkloadIdentity: "spiffe://security.example.internal/workload/backend", Snapshot: snap}
    pr := jobs.Profile{ID: "core-" + strings.Repeat("a", 56), Capability: jobs.CapabilityEmbedding, Provider: "openrouter", Model: "google/demo", ModelRevision: "20", Connection: "core-conn-1", Dimension: 1536, PreprocessingFingerprint: "remote-whole-1536", ContractVersion: "openrouter-embeddings.v1", Params: `{"core_connection_revision_id":10,"core_model_revision_id":20,"core_root_resource_id":3,"core_root_revision_id":30}`}
    space := vectors.Space{ID: pr.ID, Dimension: pr.Dimension, Metric: vectors.Cosine, Normalization: vectors.NormNone, Description: "synthetic"}
    member := vectors.Member{SpaceID: space.ID, ProfileID: pr.ID, Role: vectors.RoleBoth, Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}
    version, _ := jobs.ReprocessVersion(req.Target)
    plan, err := jobs.PlanWithBindings(version, jobs.SemanticBindings{Embedding: pr.ID})
    if err != nil { t.Fatal(err) }
    prepared := federation.PreparedReprocess{Snapshot: receipt, Plan: plan, Bindings: []federation.MaterializedBinding{{Role: "embedding", Profile: pr, Space: &space, Member: &member}}}
    assertAbsent := func() {
        t.Helper()
        if n := f.count(t, "SELECT count(*) FROM jobs WHERE id = $1", id); n != 0 { t.Fatal("partial job") }
        if n := f.count(t, "SELECT count(*) FROM provider_profiles WHERE id = $1", pr.ID); n != 0 { t.Fatal("partial profile") }
        if n := f.count(t, "SELECT count(*) FROM vector_spaces WHERE id = $1", space.ID); n != 0 { t.Fatal("partial space") }
    }
    _, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 30)
    wantErr(t, err, transfer.ErrNotApproved)
    if _, _, err := NewTransferStore(f.pool).Approve(ctx, knowledge.Viewer{Principal: owner}, req.AssetID, "synthetic consent"); err != nil { t.Fatal(err) }
    if _, replay, err := f.jobs.ReserveCoreReprocess(ctx, req, 3, 30); err != nil || replay { t.Fatalf("reserve: %v %v", replay, err) }
    _, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 31)
    wantErr(t, err, jobs.ErrConflict)
    changed := req
    changed.Target = jobs.P2VisionStep
    _, _, err = f.jobs.ReserveCoreReprocess(ctx, changed, 3, 30)
    wantErr(t, err, jobs.ErrConflict)
    _, _, err = f.jobs.CreateReprocess(ctx, req)
    wantErr(t, err, jobs.ErrConflict)
    _, _, err = f.jobs.CreateCoreReprocess(ctx, req, prepared)
    wantErr(t, err, federation.ErrSnapshotNotFound)
    assertAbsent()
    ss := NewCoreSnapshotStore(f.pool)
    attempt, err := ss.RecordAttemptStart(ctx, federation.RedemptionAttempt{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, GrantJTI: receipt.GrantJTI, SubjectIssuer: issuer, SubjectID: subject})
    if err != nil { t.Fatal(err) }
    if err := ss.CommitSnapshot(ctx, attempt, receipt); err != nil { t.Fatal(err) }
    if _, err := NewTransferStore(f.pool).Revoke(ctx, knowledge.Viewer{Principal: owner}, req.AssetID); err != nil { t.Fatal(err) }
    _, _, err = f.jobs.CreateCoreReprocess(ctx, req, prepared)
    wantErr(t, err, transfer.ErrNotApproved)
    assertAbsent()
    if _, _, err := NewTransferStore(f.pool).Approve(ctx, knowledge.Viewer{Principal: owner}, req.AssetID, "synthetic consent"); err != nil { t.Fatal(err) }
    _, _, err = f.jobs.CreateCoreReprocess(ctx, req, prepared)
    wantErr(t, err, jobs.ErrInvalidArgument)
    assertAbsent()
    budgetAccount(t, f.pool, pr.Connection, budget.AccountSpec{CapUSD: "1.00"})
    // Fail after registering the profile and space, when adding an invalid
    // vector membership. Both inserts must be rolled back.
    bad := prepared
    invalid := member
    invalid.Scopes = nil
    bad.Bindings = []federation.MaterializedBinding{{Role: "embedding", Profile: pr, Space: &space, Member: &invalid}}
    _, _, err = f.jobs.CreateCoreReprocess(ctx, req, bad)
    if err == nil { t.Fatal("invalid vector membership accepted") }
    assertAbsent()
    job, created, err := f.jobs.CreateCoreReprocess(ctx, req, prepared)
    if err != nil || !created || job.ID != id { t.Fatalf("admission: %+v %v %v", job, created, err) }
    got, err := NewProfileStore(f.pool).Get(ctx, pr.ID)
    if err != nil || got.Fingerprint() != pr.Fingerprint() { t.Fatalf("profile mismatch: %v", err) }
    vs := NewVectorStore(f.pool)
    _, fp, err := vs.Space(ctx, space.ID)
    if err != nil || fp != space.Fingerprint() { t.Fatalf("space mismatch: %v", err) }
    if _, err := vs.Member(ctx, space.ID, pr.ID); err != nil { t.Fatal(err) }
    replay, created, err := f.jobs.CreateCoreReprocess(ctx, req, prepared)
    if err != nil || created || replay.ID != id { t.Fatalf("replay: %+v %v %v", replay, created, err) }
    accepted, replayed, err := f.jobs.ReserveCoreReprocess(ctx, req, 3, 30)
    if err != nil || !replayed || accepted.ID != id { t.Fatalf("reserve replay: %v %v", replayed, err) }
    foreign := req
    foreign.Principal = "another-user"
    _, _, err = f.jobs.CreateCoreReprocess(ctx, foreign, prepared)
    wantErr(t, err, jobs.ErrNotFound)
    // Observation comes from the exact immutable execution profile and the
    // caller's own job, not merely a matching model name or connection.
    diagnostics:=NewCoreRuntimeStatusStore(f.pool)
    graph:=federation.RuntimeContext{ResourceID:1,RevisionID:10,Kind:"connection"}
    observed,err:=diagnostics.Observe(ctx,owner,graph)
    if err!=nil||observed.State!="not_observed"{t.Fatalf("initial observation: %+v %v",observed,err)}
    steps,err=f.jobs.Steps(ctx,job.ID);if err!=nil{t.Fatal(err)}
    var providerStep string
    for _,step:=range steps{if step.ProfileID==pr.ID{providerStep=step.ID;break}}
    if providerStep==""{t.Fatal("missing fixture provider step")}
    requestStore:=NewProviderRequestStore(f.pool)
    rec:=budget.RequestRecord{Capability:jobs.CapabilityEmbedding,RequestClass:"embedding.image",Connection:pr.Connection,
        Dialect:"openrouter",ProfileID:pr.ID,Model:pr.Model,LogicalID:"diagnostic-fixture",LedgerAttempt:1,
        ReservationRef:"diagnostic-fixture-reservation",EstimatedUSD:"0.001",ReservedUSD:"0.001",
        InputDigest:sha256.Sum256([]byte("fixture")),JobID:job.ID,StepID:providerStep,Attempt:1,FencingToken:1}
    rid,err:=requestStore.Begin(ctx,rec);if err!=nil{t.Fatal(err)}
    if err=requestStore.Finish(ctx,rid,budget.RequestResult{State:budget.StateFailed,HTTPStatus:401,FailureClass:jobs.ClassBlockedAuthPaymentConfig,ErrorCode:"auth",CostStatus:budget.CostNone,Settlement:"failed"});err!=nil{t.Fatal(err)}
    observed,err=diagnostics.Observe(ctx,owner,graph)
    if err!=nil||observed.State!="failed"||observed.HTTPStatus!=401||observed.ObservedAt==nil{t.Fatalf("exact observation: %+v %v",observed,err)}
    for _,other:=range []struct{principal string;revision int64}{{"foreign",10},{owner,11}}{
        graph.RevisionID=other.revision
        observed,err=diagnostics.Observe(ctx,other.principal,graph)
        if err!=nil||observed.State!="not_observed"{t.Fatalf("foreign/stale observation: %+v %v",observed,err)}
    }
    state,err:=diagnostics.BudgetPresence(ctx,1)
    if err!=nil||state!="configured"{t.Fatalf("budget presence: %s %v",state,err)}
    state,err=diagnostics.BudgetPresence(ctx,999)
    if err!=nil||state!="missing"{t.Fatalf("missing budget: %s %v",state,err)}
}
