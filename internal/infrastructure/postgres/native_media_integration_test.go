package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationNativeMediaLinkNeverAdmitsWork(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	links := NewNativeMediaLinkStore(f.pool)
	owner, _ := federation.SubjectKey("https://security.invalid/realms/booeluo", "alice")
	other, _ := federation.SubjectKey("https://security.invalid/realms/booeluo", "bob")
	src := federation.NativeMediaSource{SchemaVersion: 1, PostID: 42, IngestionID: "11111111-1111-4111-8111-111111111111", MediaRevision: 1,
		SHA256: strings.Repeat("a", 64), MD5: strings.Repeat("b", 32), FileSize: 123, ContentType: "image/png", VerifiedAt: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)}
	if _, _, err := links.ResolveNativeMedia(ctx, owner, src, false); !errors.Is(err, federation.ErrNativeMediaUnlinked) {
		t.Fatalf("read before link: %v", err)
	}
	link, created, err := links.ResolveNativeMedia(ctx, owner, src, true)
	if err != nil || !created || !jobs.ValidTraceID(link.AssetID) || link.AnalysisReady || !link.Source.Same(src) {
		t.Fatalf("link: %+v %v %v", link, created, err)
	}
	replay, created, err := links.ResolveNativeMedia(ctx, owner, src, true)
	if err != nil || created || replay.AssetID != link.AssetID {
		t.Fatalf("replay: %+v %v %v", replay, created, err)
	}
	read, created, err := links.ResolveNativeMedia(ctx, owner, src, false)
	if err != nil || created || read.AssetID != link.AssetID {
		t.Fatalf("read: %+v %v", read, err)
	}
	if _, _, err := links.ResolveNativeMedia(ctx, other, src, true); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("foreign owner: %v", err)
	}
	changed := src
	changed.SHA256 = strings.Repeat("c", 64)
	if _, _, err := links.ResolveNativeMedia(ctx, owner, changed, true); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("changed digest: %v", err)
	}
	changed = src
	changed.PostID = 43
	if _, _, err := links.ResolveNativeMedia(ctx, owner, changed, true); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("duplicate ingestion: %v", err)
	}
	asset, err := f.assets.Get(ctx, link.AssetID)
	if err != nil || asset.Content.SourceType != jobs.SourceCoreNative || asset.Content.SourceType.Staged() {
		t.Fatalf("native asset: %+v %v", asset, err)
	}
	if _, _, err := f.assets.Register(ctx, asset.Content); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("generic register bypass: %v", err)
	}
	nj, err := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: owner, Scope: "POST/v1/jobs", IdempotencyKey: "native-fixture", AssetID: link.AssetID, AssetRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.jobs.Create(ctx, nj); !errors.Is(err, jobs.ErrPlanSourceMismatch) && !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("native job was not refused: %v", err)
	}
	for _, query := range []string{
		"SELECT count(*) FROM jobs WHERE asset_id=$1",
		"SELECT count(*) FROM asset_storage WHERE asset_id=$1",
		"SELECT count(*) FROM booru_upload_operations WHERE asset_id=$1",
		"SELECT count(*) FROM asset_transfer_approvals WHERE asset_id=$1",
	} {
		var n int
		if err := f.pool.QueryRow(ctx, query, link.AssetID).Scan(&n); err != nil || n != 0 {
			t.Fatalf("unexpected side effect %s: %d %v", query, n, err)
		}
	}
	var count int
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM assets WHERE source_type='core_native'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate or partial asset: %d %v", count, err)
	}
	if err := f.assets.InvalidateRevision(ctx, link.AssetID, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := links.ResolveNativeMedia(ctx, owner, src, true); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("invalidated link revived: %v", err)
	}
}

// Run the actual native admission and fenced database result path with a
// synthetic redeemed receipt and synthetic model observations. No external
// provider, Booru upload, or fabricated storage row is involved.
func TestIntegrationNativeProfileVisionCommit(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	issuer, subject := "https://security.invalid/realms/booeluo", "native-vision"
	owner, _ := federation.SubjectKey(issuer, subject)
	src := federation.NativeMediaSource{SchemaVersion: 1, PostID: 42, IngestionID: "11111111-1111-4111-8111-111111111111", MediaRevision: 1,
		SHA256: strings.Repeat("a", 64), MD5: strings.Repeat("b", 32), FileSize: 123, ContentType: "image/png", VerifiedAt: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)}
	links := NewNativeMediaLinkStore(f.pool)
	link, _, err := links.ResolveNativeMedia(ctx, owner, src, true)
	if err != nil {
		t.Fatal(err)
	}
	req := jobs.ReprocessRequest{Principal: owner, AssetID: link.AssetID, Revision: 1, Generation: link.Generation, Target: jobs.P2VisionStep, Key: "native-vision"}
	id := jobs.CoreReprocessJobID(owner, req.Key)
	conn, model := int64(10), int64(20)
	snap := federation.ExecutionSnapshot{SchemaVersion: 2, RootKind: "profile", RootResourceID: 3, RootRevisionID: 30, JobID: id, SnapshotID: "sha256:" + strings.Repeat("d", 64),
		Revisions: []federation.RegistryRevision{
			{ID: conn, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.example.invalid/v1","credential_ref":"security:key","provider":"openrouter"}`)},
			{ID: model, ResourceID: 2, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"fixture/vision","capabilities":["vision"],"modalities":["text","image"]}`)},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{Role: "vision", ModelRevisionID: model}}},
		}, EffectiveBindings: []federation.EffectiveBinding{{Role: "vision", ModelRevisionID: model}}}
	receipt := federation.StoredSnapshot{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, SnapshotID: snap.SnapshotID, SubjectIssuer: issuer, SubjectID: subject, GrantJTI: "native-vision-fixture", WorkloadIdentity: "spiffe://security.example.internal/workload/backend", Snapshot: snap}
	pr := jobs.Profile{ID: "core-" + strings.Repeat("a", 56), Capability: jobs.CapabilityVision, Provider: "openrouter", Model: "fixture/vision", ModelRevision: "20", Connection: "core-conn-1", PreprocessingFingerprint: "remote-whole-1536", ContractVersion: "v1", Params: "{}"}
	version, _ := jobs.ReprocessVersion(req.Target)
	plan, err := jobs.PlanWithBindings(version, jobs.SemanticBindings{Vision: pr.ID})
	if err != nil {
		t.Fatal(err)
	}
	prepared := federation.PreparedReprocess{Snapshot: receipt, Plan: plan, Bindings: []federation.MaterializedBinding{{Role: "vision", Profile: pr}}, NativeSource: &src}
	_, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 30)
	wantErr(t, err, transfer.ErrNotApproved)
	viewer := knowledge.Viewer{Principal: owner}
	if _, _, err = NewTransferStore(f.pool).Approve(ctx, viewer, link.AssetID, "fixture consent"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 30); err != nil {
		t.Fatal(err)
	}
	ss := NewCoreSnapshotStore(f.pool)
	attempt, err := ss.RecordAttemptStart(ctx, federation.RedemptionAttempt{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, GrantJTI: receipt.GrantJTI, SubjectIssuer: issuer, SubjectID: subject})
	if err != nil {
		t.Fatal(err)
	}
	if err = ss.CommitSnapshot(ctx, attempt, receipt); err != nil {
		t.Fatal(err)
	}
	budgetAccount(t, f.pool, pr.Connection, budget.AccountSpec{CapUSD: "1.00"})
	wrong := prepared
	changed := src
	changed.SHA256 = strings.Repeat("b", 64)
	wrong.NativeSource = &changed
	_, _, err = f.jobs.CreateCoreReprocess(ctx, req, wrong)
	wantErr(t, err, jobs.ErrInputInvalidated)
	job, created, err := f.jobs.CreateCoreReprocess(ctx, req, prepared)
	if err != nil || !created {
		t.Fatalf("native admission: %v %v", created, err)
	}
	actual, err := ss.NativeMediaForJob(ctx, job.ID)
	if err != nil || actual == nil || !actual.Same(src) {
		t.Fatalf("native dispatch pin: %v %v", actual, err)
	}
	r := &branchRun{fixture: f, sched: NewSchedulerStore(f.pool), job: job}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2VerifyStoredStep}) {
		t.Fatalf("first queue: %v", got)
	}
	stored, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep)))
	if err != nil {
		t.Fatal(err)
	}
	if stored.NativePostID != src.PostID || stored.BooruPostID != "" {
		t.Fatalf("incorrect storage provenance: %+v", stored)
	}
	ref := stored.Ref
	r.queueDue(t)
	al := r.claimQueued(t, r.static(t, jobs.P2AttributesStep))
	attrs := NewAttributesStore(f.pool)
	target, err := attrs.Target(ctx, al)
	if err != nil || !target.Native || target.Ref != ref {
		t.Fatalf("native attributes target: %+v %v", target, err)
	}
	m := coreattr.Measurement{Source: ref, AlgorithmVersion: "luma.v1", ExifOrientation: 1, OrientedWidth: 100, OrientedHeight: 300,
		AspectNum: 1, AspectDen: 3, AspectRatio: 1.0 / 3.0, Orientation: coreattr.Portrait, AlphaMode: coreattr.AlphaOpaque,
		OpaqueFraction: 1, Color: coreattr.ColorSRGB, Brightness: &coreattr.Brightness{Mean: 0.01, Median: 0.01, P05: 0, P95: 0.03, StdDev: 0.01}}
	cls := coreattr.Classification{PolicyVersion: "attributes-policy.v1-provisional", Brightness: coreattr.Dark, Orientation: coreattr.Portrait, TechnicalTags: []string{"tech_portrait", "tech_dark"}}
	if _, err = attrs.Complete(ctx, al, coreattr.Result{Measurement: m, Classification: cls}); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	vl := r.claimQueued(t, r.static(t, jobs.P2VisionStep))
	sem := NewSemanticStore(f.pool)
	observation := evidence.Observation{Subject: ref, Kind: evidence.KindCaption, SourceKind: evidence.SourceModel, SourceRef: pr.ID, Value: json.RawMessage(`{"caption":"a synthetic test image","untrusted_text":true}`), ScoreKind: evidence.ScoreNone}
	bad := observation
	bad.Subject.StoredSHA256[0] ^= 1
	if err = sem.CompleteObservations(ctx, vl, []LinkedObservation{{Observation: bad}}); err == nil {
		t.Fatal("wrong digest accepted")
	}
	if err = sem.CompleteObservations(ctx, vl, []LinkedObservation{{Observation: observation}}); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	sl := r.claimQueued(t, r.static(t, jobs.P2SnapshotStep))
	obs, err := sem.ActiveObservations(ctx, link.AssetID, 1)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(obs))
	for _, o := range obs {
		ids = append(ids, o.ID)
	}
	// Synthetic fusion payload exercises immutable snapshot FK/lease pins.
	result, err := sem.CommitSnapshot(ctx, &sl, knowledge.SnapshotCommit{Ref: ref, PolicyVersion: "native-fixture.v1", ObservationIDs: ids, Content: json.RawMessage(`{"caption":null}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.steps.CompleteStepWith(ctx, sl, func(_ context.Context, _ pgx.Tx, _ jobs.Job, _ jobs.Step) (StepResult, error) {
		return StepResult{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	read, err := links.NativeSnapshot(ctx, owner, link)
	if err != nil || read.ID != result.Snapshot.ID {
		t.Fatalf("native result: %+v %v", read, err)
	}
	if _, err = links.NativeSnapshot(ctx, "foreign", link); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("foreign read: %v", err)
	}
	if r.jobState(t) != jobs.StateSucceeded {
		t.Fatal("native job did not finish")
	}
	if f.count(t, "SELECT count(*) FROM analysis_source_digests WHERE asset_id=$1 AND source_kind='core_native'", link.AssetID) != 1 {
		t.Fatal("missing native digest anchor")
	}
	for _, table := range []string{"asset_storage", "booru_upload_operations"} {
		if f.count(t, "SELECT count(*) FROM "+table+" WHERE asset_id=$1", link.AssetID) != 0 {
			t.Fatal("legacy storage fabricated")
		}
	}
}

func seedNativeWholeImage(t *testing.T, f *fixture, second bool) (string, federation.NativeMediaLink, federation.MaterializedBinding, string) {
	t.Helper()
	ctx := testCtx(t)
	issuer, subject := "https://security.invalid/realms/booeluo", "native-image"
	owner, _ := federation.SubjectKey(issuer, subject)
	src := federation.NativeMediaSource{SchemaVersion: 1, PostID: 42, IngestionID: "11111111-1111-4111-8111-111111111111", MediaRevision: 1,
		SHA256: strings.Repeat("a", 64), MD5: strings.Repeat("b", 32), FileSize: 123, ContentType: "image/png", VerifiedAt: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)}
	if second {
		src.PostID = 43
		src.IngestionID = "22222222-2222-4222-8222-222222222222"
		src.SHA256 = strings.Repeat("c", 64)
		src.MD5 = strings.Repeat("d", 32)
	}
	links := NewNativeMediaLinkStore(f.pool)
	link, _, err := links.ResolveNativeMedia(ctx, owner, src, true)
	if err != nil {
		t.Fatal(err)
	}
	req := jobs.ReprocessRequest{Principal: owner, AssetID: link.AssetID, Revision: 1, Generation: link.Generation, Target: jobs.P2EmbedImageStep, Key: src.IngestionID}
	id := jobs.CoreReprocessJobID(owner, req.Key)
	conn, model := int64(10), int64(20)
	snap := federation.ExecutionSnapshot{SchemaVersion: 2, RootKind: "profile", RootResourceID: 3, RootRevisionID: 30, JobID: id, SnapshotID: "sha256:" + strings.Repeat("d", 64),
		Revisions: []federation.RegistryRevision{
			{ID: conn, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.example.invalid/v1","credential_ref":"security:key","provider":"openrouter"}`)},
			{ID: model, ResourceID: 2, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"fixture/embedding","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":2}`)},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{Role: "embedding", ModelRevisionID: model}}},
		}, EffectiveBindings: []federation.EffectiveBinding{{Role: "embedding", ModelRevisionID: model}}}
	receipt := federation.StoredSnapshot{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, SnapshotID: snap.SnapshotID, SubjectIssuer: issuer, SubjectID: subject, GrantJTI: src.IngestionID, WorkloadIdentity: "spiffe://security.example.internal/workload/backend", Snapshot: snap}
	pr := jobs.Profile{ID: "core-" + strings.Repeat("a", 56), Capability: jobs.CapabilityEmbedding, Provider: "openrouter", Model: "fixture/embedding", ModelRevision: "20", Connection: "core-conn-1", PreprocessingFingerprint: "remote-whole-1536", ContractVersion: "openrouter-embeddings.v1", Dimension: 2, Params: `{"core_binding_role":"embedding","core_root_resource_id":3,"core_root_revision_id":30}`}
	space := vectors.Space{ID: pr.ID, Dimension: 2, Metric: vectors.Cosine, Normalization: vectors.NormNone}
	member := vectors.Member{SpaceID: pr.ID, ProfileID: pr.ID, Role: vectors.RoleBoth, Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}
	version, _ := jobs.ReprocessVersion(req.Target)
	plan, err := jobs.PlanWithBindings(version, jobs.SemanticBindings{Embedding: pr.ID})
	if err != nil {
		t.Fatal(err)
	}
	prepared := federation.PreparedReprocess{Snapshot: receipt, Plan: plan, Bindings: []federation.MaterializedBinding{{Role: "embedding", Profile: pr, Space: &space, Member: &member}}, NativeSource: &src}
	_, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 30)
	wantErr(t, err, transfer.ErrNotApproved)
	viewer := knowledge.Viewer{Principal: owner}
	if _, _, err = NewTransferStore(f.pool).Approve(ctx, viewer, link.AssetID, "fixture consent"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = f.jobs.ReserveCoreReprocess(ctx, req, 3, 30); err != nil {
		t.Fatal(err)
	}
	ss := NewCoreSnapshotStore(f.pool)
	attempt, err := ss.RecordAttemptStart(ctx, federation.RedemptionAttempt{JobID: id, CoreResourceID: 3, CoreRevisionID: 30, GrantJTI: receipt.GrantJTI, SubjectIssuer: issuer, SubjectID: subject})
	if err != nil {
		t.Fatal(err)
	}
	if err = ss.CommitSnapshot(ctx, attempt, receipt); err != nil {
		t.Fatal(err)
	}
	budgetAccount(t, f.pool, pr.Connection, budget.AccountSpec{CapUSD: "1.00"})
	wrong := prepared
	changed := src
	changed.SHA256 = strings.Repeat("b", 64)
	wrong.NativeSource = &changed
	_, _, err = f.jobs.CreateCoreReprocess(ctx, req, wrong)
	wantErr(t, err, jobs.ErrInputInvalidated)
	job, created, err := f.jobs.CreateCoreReprocess(ctx, req, prepared)
	if err != nil || !created {
		t.Fatalf("native admission: %v %v", created, err)
	}
	actual, err := ss.NativeMediaForJob(ctx, job.ID)
	if err != nil || actual == nil || !actual.Same(src) {
		t.Fatalf("native dispatch pin: %v %v", actual, err)
	}
	r := &branchRun{fixture: f, sched: NewSchedulerStore(f.pool), job: job}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2VerifyStoredStep}) {
		t.Fatalf("first queue: %v", got)
	}
	stored, err := f.steps.CompleteVerifyStored(ctx, r.claimQueued(t, r.static(t, jobs.P2VerifyStoredStep)))
	if err != nil {
		t.Fatal(err)
	}
	if stored.NativePostID != src.PostID || stored.BooruPostID != "" {
		t.Fatalf("incorrect storage provenance: %+v", stored)
	}
	ref := stored.Ref
	r.queueDue(t)
	al := r.claimQueued(t, r.static(t, jobs.P2AttributesStep))
	attrs := NewAttributesStore(f.pool)
	target, err := attrs.Target(ctx, al)
	if err != nil || !target.Native || target.Ref != ref {
		t.Fatalf("native attributes target: %+v %v", target, err)
	}
	m := coreattr.Measurement{Source: ref, AlgorithmVersion: "luma.v1", ExifOrientation: 1, OrientedWidth: 100, OrientedHeight: 300,
		AspectNum: 1, AspectDen: 3, AspectRatio: 1.0 / 3.0, Orientation: coreattr.Portrait, AlphaMode: coreattr.AlphaOpaque,
		OpaqueFraction: 1, Color: coreattr.ColorSRGB, Brightness: &coreattr.Brightness{Mean: 0.01, Median: 0.01, P05: 0, P95: 0.03, StdDev: 0.01}}
	cls := coreattr.Classification{PolicyVersion: "attributes-policy.v1-provisional", Brightness: coreattr.Dark, Orientation: coreattr.Portrait, TechnicalTags: []string{"tech_portrait", "tech_dark"}}
	pp := corecontent.PreprocessProfile{ID: "whole-jpeg-1536.v1", Kind: corecontent.KindWhole, AlgorithmVersion: "fixture.v1", Params: json.RawMessage(`{}`)}
	artifact := corecontent.Artifact{Source: ref, PreprocessProfile: pp.ID, Transform: corecontent.Transform{SourceWidth: 100, SourceHeight: 300, ExifOrientation: 1, OutputWidth: 100, OutputHeight: 300}, MediaType: "image/jpeg", SHA256: sha256.Sum256([]byte("synthetic derivative")), Size: 20, StorageRef: "fixture/derivative.jpg"}
	if _, err = attrs.Complete(ctx, al, coreattr.Result{Measurement: m, Classification: cls, Profiles: []corecontent.PreprocessProfile{pp}, Artifacts: []corecontent.Artifact{artifact}}); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	vl := r.claimQueued(t, r.static(t, jobs.P2EmbedImageStep))
	artifacts, err := attrs.Artifacts(ctx, job.AssetID, 1)
	if err != nil || len(artifacts) != 1 {
		t.Fatalf("native derivative: %+v %v", artifacts, err)
	}
	vs := NewVectorStore(f.pool)
	e := vectors.Embedding{SpaceID: space.ID, ProfileID: pr.ID, Input: vectors.Input{Scope: vectors.ScopeFull, Source: &ref, ArtifactID: artifacts[0].ID}, Vector: []float32{0.8, 0.6}}
	if err = vs.CompleteVector(ctx, vl, e); err != nil {
		t.Fatal(err)
	}
	sv, err := vs.JobStepVector(ctx, job, jobs.P2EmbedImageStep)
	if err != nil {
		t.Fatal(err)
	}
	native, err := vs.CheckNativeIndex(ctx, job, sv.VectorID, sv.SpaceID)
	if err != nil || !native {
		t.Fatalf("native index: %v %v", native, err)
	}
	if native, err = vs.CheckNativeIndex(ctx, job, sv.VectorID, "other"); native || !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("wrong space: %v %v", native, err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{jobs.P2IndexStep}) {
		t.Fatalf("index queue: %v", got)
	}
	r.complete(t, r.static(t, jobs.P2IndexStep), StepResult{Output: json.RawMessage(`{"index_scope":"core_native_direct"}`)})
	if r.jobState(t) != jobs.StateSucceeded {
		t.Fatal("native image job did not finish")
	}
	return owner, link, prepared.Bindings[0], artifacts[0].ID
}

func TestIntegrationNativeProfileWholeImageCommit(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	owner, link, binding, artifactID := seedNativeWholeImage(t, f, false)
	links := NewNativeMediaLinkStore(f.pool)
	src := link.Source
	vs := NewVectorStore(f.pool)
	job, err := f.jobs.Get(ctx, jobs.CoreReprocessJobID(owner, src.IngestionID))
	if err != nil {
		t.Fatal(err)
	}
	sv, err := vs.JobStepVector(ctx, job, jobs.P2EmbedImageStep)
	if err != nil {
		t.Fatal(err)
	}
	search := federation.NativeSimilarityRequest{ResourceID: 3, RevisionID: 30, Role: "embedding", TopK: 20}
	candidates, more, err := links.NativeSimilarityCandidates(ctx, owner, src, search, binding)
	if err != nil || more || len(candidates) != 0 {
		t.Fatalf("valid origin only: %+v %v %v", candidates, more, err)
	}
	if _, _, err = links.NativeSimilarityCandidates(ctx, "oidc:"+strings.Repeat("b", 64), src, search, binding); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("foreign origin: %v", err)
	}
	if _, err = f.pool.Exec(ctx, "UPDATE artifacts SET lifecycle='invalidated' WHERE id=$1", artifactID); err != nil {
		t.Fatal(err)
	}
	if _, err = vs.CheckNativeIndex(ctx, job, sv.VectorID, sv.SpaceID); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("invalidated artifact: %v", err)
	}
	if _, _, err = links.NativeSimilarityCandidates(ctx, owner, src, search, binding); !errors.Is(err, federation.ErrNativeVectorMissing) {
		t.Fatalf("invalidated image searchable: %v", err)
	}
	for _, table := range []string{"asset_storage", "booru_upload_operations"} {
		if f.count(t, "SELECT count(*) FROM "+table+" WHERE asset_id=$1", link.AssetID) != 0 {
			t.Fatal("legacy storage fabricated")
		}
	}
}
