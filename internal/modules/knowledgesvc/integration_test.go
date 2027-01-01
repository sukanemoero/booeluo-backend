package knowledgesvc_test

// Integration tests of the retrieval, rerank, semantic, graph and Atlas
// modules over a real PostgreSQL + pgvector. Skipped unless
// BOOELUO_TEST_POSTGRES_DSN is set. Each test creates its own schema,
// applies the embedded migrations (0019 is retrieval), seeds stored
// revisions and synthetic vectors/observations (no external calls), and
// drops the schema afterwards.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
	rrmock "github.com/sukanemoero/booeluo-backend/internal/modules/rerank/mock"
	embmock "github.com/sukanemoero/booeluo-backend/internal/modules/retrieval/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	t.Parallel()
	ctx := ctxT(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "kn_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		if _, err := admin.Exec(c, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		_ = admin.Close(c)
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pc.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	m, err := postgres.NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

type env struct {
	t      *testing.T
	ctx    context.Context
	pool   *pgxpool.Pool
	vs     *postgres.VectorStore
	sem    *postgres.SemanticStore
	emb    *embmock.Embedder
	rr     *rrmock.Reranker
	facade *knowledgesvc.Facade
	policy semantic.Policy
}

var (
	admin   = knowledge.Viewer{Principal: "admin", Admin: true}
	client  = knowledge.Viewer{Principal: "client"}
	client2 = knowledge.Viewer{Principal: "client2"}
)

func basePolicy() semantic.Policy {
	return semantic.Policy{Version: "fusion.v1", AcceptComputedUnscored: true, Thresholds: map[evidence.ScoreKind]semantic.Threshold{
		evidence.ScoreModelConfidence: {Value: 0.7}, evidence.ScoreTaggerProbability: {Value: 0.35}}}
}

func newEnv(t *testing.T) *env {
	pool := testPool(t)
	e := &env{t: t, ctx: ctxT(t), pool: pool, vs: postgres.NewVectorStore(pool), sem: postgres.NewSemanticStore(pool),
		emb: &embmock.Embedder{Fixed: map[string][]float32{"cat": {1, 0, 0, 0}, "sky": {0, 1, 0, 0}}},
		rr:  &rrmock.Reranker{Caps: rerank.Capabilities{TextToText: true}}, policy: basePolicy()}
	e.rebuildFacade()
	ps := postgres.NewProfileStore(pool)
	for _, p := range []jobs.Profile{
		{ID: "emb-both", Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "p1"},
		{ID: "emb-query", Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m-q", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "p1"},
		{ID: "emb-doc", Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m-d", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "p1"},
		{ID: "emb-other", Capability: jobs.CapabilityEmbedding, Provider: "other", Model: "m", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "p1"},
		{ID: "rr-mock", Capability: jobs.CapabilityRerank, Provider: "mock", Model: "rr", ModelRevision: "1", PreprocessingFingerprint: "none"},
	} {
		if _, err := ps.Register(e.ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, sp := range []vectors.Space{
		{ID: "s4", Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone},
		{ID: "s4b", Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone},
	} {
		if _, err := e.vs.CreateSpace(e.ctx, sp); err != nil {
			t.Fatal(err)
		}
	}
	all := []vectors.InputScope{vectors.ScopeFull, vectors.ScopeRegion, vectors.ScopeText, vectors.ScopeEnriched}
	for _, m := range []vectors.Member{
		{SpaceID: "s4", ProfileID: "emb-both", Role: vectors.RoleBoth, Scopes: all},
		{SpaceID: "s4", ProfileID: "emb-query", Role: vectors.RoleQuery, Scopes: []vectors.InputScope{vectors.ScopeText}},
		{SpaceID: "s4", ProfileID: "emb-doc", Role: vectors.RoleDocument, Scopes: []vectors.InputScope{vectors.ScopeFull}},
		{SpaceID: "s4b", ProfileID: "emb-other", Role: vectors.RoleBoth, Scopes: all},
	} {
		if _, err := e.vs.AddMember(e.ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func (e *env) rebuildFacade() {
	sem, err := semantic.New(e.sem, e.policy)
	if err != nil {
		e.t.Fatal(err)
	}
	f, err := knowledgesvc.NewPostgres(e.pool, knowledgesvc.Ports{QueryEmbedder: e.emb, Reranker: e.rr}, e.policy, graph.Options{MinPoints: 5})
	if err != nil {
		e.t.Fatal(err)
	}
	f.Semantic = sem
	e.facade = f
}

// seedAsset creates an active asset with one stored revision.
func (e *env) seedAsset(owner string) content.RevisionRef {
	e.t.Helper()
	var key [8]byte
	_, _ = rand.Read(key[:])
	sum := sha256.Sum256(key[:])
	var ref content.RevisionRef
	err := e.pool.QueryRow(e.ctx, `INSERT INTO assets (source_type, source_key, owner_principal) VALUES ('staged_mock', $1, $2)
		RETURNING id::text, generation`, hex.EncodeToString(key[:]), owner).Scan(&ref.AssetID, &ref.Generation)
	if err != nil {
		e.t.Fatal(err)
	}
	ref.Revision, ref.StoredSHA256 = 1, sum
	var post string
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref) VALUES ($1, 1, $2, 10, $3)`,
			[]any{ref.AssetID, sum[:], "staged/" + ref.AssetID}},
		{`INSERT INTO booru_instances (id, kind) VALUES ('test', 'moebooru') ON CONFLICT DO NOTHING`, nil},
	} {
		if _, err := e.pool.Exec(e.ctx, q.sql, q.args...); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO booru_posts (booru_instance_id, external_post_id)
		VALUES ('test', (SELECT coalesce(max(external_post_id), 0) + 1 FROM booru_posts)) RETURNING id::text`).Scan(&post); err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO asset_storage (asset_id, asset_revision, booru_instance_id, state, booru_post_id,
		    upload_sha256, upload_size, media_type, stored_sha256, stored_size, booru_md5, transformed, provenance, verified_at)
		VALUES ($1, 1, 'test', 'stored', $2, $3, 10, 'image/png', $3, 10, $4, false, 'created', now())`,
		ref.AssetID, post, sum[:], hex.EncodeToString(sum[:16])); err != nil {
		e.t.Fatal(err)
	}
	return ref
}

func (e *env) vector(space, profile string, ref content.RevisionRef, scope vectors.InputScope, snapshot string, v ...float32) string {
	e.t.Helper()
	in := vectors.Input{Scope: scope, Source: &ref, SnapshotID: snapshot}
	id, _, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: space, ProfileID: profile, Input: in, Vector: v})
	if err != nil {
		e.t.Fatalf("import embedding: %v", err)
	}
	return id
}

func (e *env) observe(ref content.RevisionRef, kind evidence.Kind, src evidence.SourceKind, value any, sk evidence.ScoreKind, score *float64) string {
	e.t.Helper()
	raw, _ := json.Marshal(value)
	id, err := e.sem.ImportObservation(e.ctx, evidence.Observation{Subject: ref, Kind: kind, SourceKind: src, SourceRef: "src-" + string(src),
		Value: raw, ScoreKind: sk, RawScore: score}, nil)
	if err != nil {
		e.t.Fatalf("observe: %v", err)
	}
	return id
}

func f64(x float64) *float64 { return &x }

func assets(set knowledge.CandidateSet) []string {
	var out []string
	for _, c := range set.Candidates {
		out = append(out, c.AssetID)
	}
	return out
}

func TestSearchCompatibilityFiltersAndCandidateSets(t *testing.T) {
	e := newEnv(t)
	a1, a2, a3 := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client")
	b1 := e.seedAsset("client2")
	e.vector("s4", "emb-both", a1, vectors.ScopeFull, "", 1, 0, 0, 0)
	v2 := e.vector("s4", "emb-both", a2, vectors.ScopeFull, "", 0.9, 0.2, 0, 0)
	e.vector("s4", "emb-doc", a3, vectors.ScopeFull, "", 0.5, 0.5, 0, 0)
	e.vector("s4", "emb-both", b1, vectors.ScopeFull, "", 1, 0.05, 0, 0)
	// Same dimension, different space: must never be returned for s4.
	e.vector("s4b", "emb-other", a3, vectors.ScopeFull, "", 1, 0, 0, 0)

	text := knowledge.TextSearch{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"}, Text: "cat", TopK: 10}
	res, err := e.facade.SearchText(e.ctx, client, text)
	if err != nil {
		t.Fatal(err)
	}
	if got := assets(res.Set); !slices.Equal(got, []string{a1.AssetID, a2.AssetID, a3.AssetID}) {
		t.Fatalf("client text search = %v", got)
	}
	if c := res.Set.Candidates[0].Components[0]; c.Distance > 1e-6 || c.Metric != vectors.Cosine || c.Scope != vectors.ScopeFull {
		t.Fatalf("component %+v", c)
	}
	adm, err := e.facade.SearchText(e.ctx, admin, text)
	if err != nil || !slices.Contains(assets(adm.Set), b1.AssetID) {
		t.Fatalf("admin search %v %v", assets(adm.Set), err)
	}
	// Query text is never stored.
	var leaked int
	if err := e.pool.QueryRow(e.ctx, `SELECT count(*) FROM retrieval_candidate_sets WHERE spaces::text LIKE '%cat%' OR params::text LIKE '%cat%'`).Scan(&leaked); err != nil || leaked != 0 {
		t.Fatalf("query text stored: %d %v", leaked, err)
	}
	// Role compatibility, not equal dimensions.
	for _, bad := range []knowledge.SpaceRef{{SpaceID: "s4", QueryProfileID: "emb-doc"}, {SpaceID: "s4", QueryProfileID: "emb-other"}} {
		if _, err := e.facade.SearchText(e.ctx, client, knowledge.TextSearch{Space: bad, Text: "cat"}); !errors.Is(err, knowledge.ErrIncompatibleSpace) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
	e.emb.Fixed["wrongdim"] = []float32{1, 0, 0}
	if _, err := e.facade.SearchText(e.ctx, client, knowledge.TextSearch{Space: text.Space, Text: "wrongdim"}); !errors.Is(err, knowledge.ErrIncompatibleSpace) {
		t.Errorf("wrong dimension: %v", err)
	}
	// Image origin: self excluded; origin vector must be role both.
	img, err := e.facade.SearchImage(e.ctx, client, knowledge.ImageSearch{SpaceID: "s4", AssetID: a1.AssetID, TopK: 5})
	if err != nil {
		t.Fatal(err)
	}
	if got := assets(img.Set); !slices.Equal(got, []string{a2.AssetID, a3.AssetID}) || img.Set.OriginAssetID != a1.AssetID {
		t.Fatalf("image search = %v", got)
	}
	if _, err := e.facade.SearchImage(e.ctx, client, knowledge.ImageSearch{SpaceID: "s4", AssetID: a3.AssetID}); !errors.Is(err, knowledge.ErrIncompatibleSpace) {
		t.Errorf("document-only origin: %v", err)
	}
	if _, err := e.facade.SearchImage(e.ctx, client, knowledge.ImageSearch{SpaceID: "s4", AssetID: b1.AssetID}); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("other owner's origin: %v", err)
	}
	// Hybrid: RRF over ranks, raw distances per component.
	hy, err := e.facade.SearchHybrid(e.ctx, client, knowledge.HybridSearch{Text: knowledge.TextSearch{Space: text.Space, Text: "sky"},
		Image: knowledge.ImageSearch{SpaceID: "s4", AssetID: a1.AssetID}, TopK: 5})
	if err != nil {
		t.Fatal(err)
	}
	if hy.Set.Fusion != "rrf" || len(hy.Set.Spaces) != 2 || hy.Set.Candidates[0].FusionScore == nil {
		t.Fatalf("hybrid %+v", hy.Set)
	}

	// Lifecycle filters: invalidated vector, deleted asset, unstored revision.
	if _, err := e.pool.Exec(e.ctx, `UPDATE embedding_vectors SET lifecycle = 'invalidated' WHERE id = $1`, v2); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET lifecycle = 'deleted', generation = generation + 1 WHERE id = $1`, a3.AssetID); err != nil {
		t.Fatal(err)
	}
	res2, err := e.facade.SearchText(e.ctx, client, text)
	if err != nil || !slices.Equal(assets(res2.Set), []string{a1.AssetID}) {
		t.Fatalf("after lifecycle changes: %v %v", assets(res2.Set), err)
	}
	// The earlier candidate set is immutable; withdrawn candidates are
	// hidden at read time, and other principals cannot read it.
	set, hidden, err := e.facade.CandidateSet(e.ctx, client, res.Set.ID)
	if err != nil {
		t.Fatal(err)
	}
	if hidden != 1 || len(set.Candidates) != 2 {
		t.Fatalf("read-time filter: hidden %d candidates %v", hidden, assets(set))
	}
	if _, _, err := e.facade.CandidateSet(e.ctx, client2, res.Set.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-principal read: %v", err)
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE retrieval_candidates SET ordinal = 5 WHERE set_id = $1`, res.Set.ID); err == nil {
		t.Fatal("candidate rows are mutable")
	}
	// Writes are fenced on the stored digest/generation.
	stale := a3
	if _, _, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4", ProfileID: "emb-both",
		Input: vectors.Input{Scope: vectors.ScopeRegion, Source: &stale, ArtifactID: "00000000-0000-4000-8000-000000000009"}, Vector: []float32{1, 1, 1, 1}}); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("write to a deleted asset: %v", err)
	}
	if _, _, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4", ProfileID: "emb-query",
		Input: vectors.Input{Scope: vectors.ScopeFull, Source: &a1}, Vector: []float32{1, 1, 1, 1}}); !errors.Is(err, knowledge.ErrIncompatibleSpace) {
		t.Fatalf("scope not allowed for member: %v", err)
	}
	if _, _, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4", ProfileID: "emb-both",
		Input: vectors.Input{Scope: vectors.ScopeFull, Source: &a1}, Vector: []float32{0, 0, 0, 0}}); !errors.Is(err, jobs.ErrInvalidVector) {
		t.Fatalf("zero vector: %v", err)
	}
	// Idempotent import; a different vector for the same input conflicts.
	if _, created, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4", ProfileID: "emb-both",
		Input: vectors.Input{Scope: vectors.ScopeFull, Source: &a1}, Vector: []float32{1, 0, 0, 0}}); err != nil || created {
		t.Fatalf("idempotent import: %v %v", created, err)
	}
	if _, _, err := e.vs.ImportEmbedding(e.ctx, vectors.Embedding{SpaceID: "s4", ProfileID: "emb-both",
		Input: vectors.Input{Scope: vectors.ScopeFull, Source: &a1}, Vector: []float32{0, 1, 0, 0}}); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("conflicting import: %v", err)
	}
}

func TestRerankStrategiesFallbackAndProvenance(t *testing.T) {
	e := newEnv(t)
	a1, a2, a3 := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client")
	for i, ref := range []content.RevisionRef{a1, a2, a3} {
		e.vector("s4", "emb-both", ref, vectors.ScopeFull, "", 1, float32(i)*0.3, 0, 0)
	}
	captions := []string{"a black cat on a sofa", "blue sky over the sea", "a red cat sleeping"}
	var capObs []string
	for i, ref := range []content.RevisionRef{a1, a2, a3} {
		capObs = append(capObs, e.observe(ref, evidence.KindCaption, evidence.SourceModel, map[string]string{"text": captions[i]}, evidence.ScoreNone, nil))
		if _, err := e.facade.RebuildSnapshot(e.ctx, admin, ref.AssetID, 0); err != nil {
			t.Fatal(err)
		}
	}
	text := knowledge.TextSearch{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"}, Text: "cat", TopK: 3,
		Rerank: &knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock"}}
	res, err := e.facade.SearchText(e.ctx, client, text)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rerank == nil || res.Rerank.Status != knowledge.RerankSucceeded || res.Rerank.Capability != "text_to_text" || len(res.Rerank.Scores) != 3 {
		t.Fatalf("rerank %+v", res.Rerank)
	}
	ids := map[string]string{}
	for _, c := range res.Set.Candidates {
		ids[c.ID] = c.AssetID
	}
	// The mock scores token overlap with "cat": a1/a3 above a2.
	if ids[res.Rerank.Scores[2].CandidateID] != a2.AssetID {
		t.Fatalf("mapped scores %+v", res.Rerank.Scores)
	}
	last := e.rr.Requests[len(e.rr.Requests)-1]
	if last.Query != "cat" || last.Documents[0].Image != nil || last.Documents[0].Text == "" {
		t.Fatalf("request %+v", last)
	}
	set, _, err := e.facade.CandidateSet(e.ctx, client, res.Set.ID)
	if err != nil || len(set.Reranks) != 1 || len(set.Reranks[0].Scores) != 3 || set.Candidates[0].Ordinal != 0 {
		t.Fatalf("persisted %+v %v", set.Reranks, err)
	}

	// caption_assisted: the origin's adopted caption with provenance.
	img, err := e.facade.SearchImage(e.ctx, client, knowledge.ImageSearch{SpaceID: "s4", AssetID: a1.AssetID,
		Rerank: &knowledge.RerankOptions{Strategy: knowledge.StrategyCaptionAssisted, ProfileID: "rr-mock"}})
	if err != nil {
		t.Fatal(err)
	}
	snap, _ := e.facade.CurrentSnapshot(e.ctx, client, a1.AssetID, 0)
	if r := img.Rerank; r == nil || r.Strategy != knowledge.StrategyCaptionAssisted || r.CaptionObservationID != capObs[0] ||
		r.CaptionSnapshotID != snap.ID || e.rr.Requests[len(e.rr.Requests)-1].Query != captions[0] {
		t.Fatalf("caption_assisted %+v", img.Rerank)
	}
	// No caption: explicit error, nothing sent.
	a4 := e.seedAsset("client")
	e.vector("s4", "emb-both", a4, vectors.ScopeFull, "", 0, 0, 1, 0)
	n := len(e.rr.Requests)
	if _, err := e.facade.SearchImage(e.ctx, client, knowledge.ImageSearch{SpaceID: "s4", AssetID: a4.AssetID,
		Rerank: &knowledge.RerankOptions{Strategy: knowledge.StrategyCaptionAssisted, ProfileID: "rr-mock"}}); !errors.Is(err, knowledge.ErrNoCaption) {
		t.Fatalf("no caption: %v", err)
	}
	if len(e.rr.Requests) != n {
		t.Fatal("a request was sent without a caption")
	}
	// Optional failure falls back (reported); required failure fails.
	e.rr.Err = &rerank.Error{Code: "rate_limited", Class: jobs.ClassTransient}
	run, err := e.facade.Rerank(e.ctx, client, res.Set.ID, knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock", Query: "cat"})
	if err != nil || run.Status != knowledge.RerankFallback || run.ErrorCode != "rate_limited" || len(run.Scores) != 0 {
		t.Fatalf("fallback %+v %v", run, err)
	}
	run, err = e.facade.Rerank(e.ctx, client, res.Set.ID, knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock", Query: "cat", Required: true})
	if !errors.Is(err, knowledge.ErrRerankFailed) || run.Status != knowledge.RerankFailed || run.ID == "" {
		t.Fatalf("required %+v %v", run, err)
	}
	e.rr.Err = nil
	// Images require a verified text->image capability.
	run, err = e.facade.Rerank(e.ctx, client, res.Set.ID, knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock", Query: "cat", WithImages: true})
	if err != nil || run.Status != knowledge.RerankFallback || run.ErrorCode != "capability_unavailable" {
		t.Fatalf("image capability %+v %v", run, err)
	}
	set, _, _ = e.facade.CandidateSet(e.ctx, client, res.Set.ID)
	statuses := []string{}
	for _, r := range set.Reranks {
		statuses = append(statuses, r.Status)
	}
	if !slices.Equal(statuses, []string{"succeeded", "fallback", "failed", "fallback"}) {
		t.Fatalf("persisted statuses %v", statuses)
	}
	// Unknown or non-rerank profiles are refused before any port call.
	n = len(e.rr.Requests)
	for _, prof := range []string{"nope", "emb-both"} {
		if _, err := e.facade.Rerank(e.ctx, client, res.Set.ID, knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery,
			ProfileID: prof, Query: "cat"}); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("profile %s: %v", prof, err)
		}
	}
	if _, err := e.facade.SearchText(e.ctx, client, knowledge.TextSearch{Space: text.Space, Text: "cat",
		Rerank: &knowledge.RerankOptions{Strategy: knowledge.StrategyCaptionAssisted, ProfileID: "rr-mock"}}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Errorf("caption_assisted on a text query: %v", err)
	}
	if len(e.rr.Requests) != n {
		t.Fatal("a port call was made for an invalid rerank request")
	}
	// Another principal cannot rerank the set.
	if _, err := e.facade.Rerank(e.ctx, client2, res.Set.ID, knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock", Query: "x"}); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-principal rerank: %v", err)
	}
}

func contentOf(t *testing.T, sv knowledge.SnapshotView) semantic.Content {
	t.Helper()
	var c semantic.Content
	if err := json.Unmarshal(sv.Content, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func tagNames(ts []semantic.Tag) []string {
	var out []string
	for _, t := range ts {
		out = append(out, t.Namespace+":"+t.Tag)
	}
	return out
}

// TestRerankTextUsesTechnicalAndModelUnscoredTags (C1 findings 3+4): under
// the default policy, computed technical tags are adopted and unscored
// vision tags are model_unscored candidates; the rerank document carries
// both, the latter labeled unverified, and neither of the vision tags is
// adopted in the snapshot.
func TestRerankTextUsesTechnicalAndModelUnscoredTags(t *testing.T) {
	e := newEnv(t)
	e.policy = semantic.DefaultPolicy()
	e.rebuildFacade()
	a := e.seedAsset("client")
	e.vector("s4", "emb-both", a, vectors.ScopeFull, "", 1, 0, 0, 0)
	e.observe(a, evidence.KindCaption, evidence.SourceModel, map[string]any{"caption": "a hill under the sky", "untrusted_text": true}, evidence.ScoreNone, nil)
	vis := e.observe(a, evidence.KindTag, evidence.SourceModel, map[string]string{"tag": "hill", "namespace": "general", "origin": "vision"}, evidence.ScoreNone, nil)
	e.observe(a, evidence.KindTechnicalTag, evidence.SourceComputed, map[string]any{"tag": "tech_landscape", "namespace": "technical",
		"origin": "attributes", "basis": "measured", "proposal_only": true}, evidence.ScoreNone, nil)
	r, err := e.facade.RebuildSnapshot(e.ctx, admin, a.AssetID, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := contentOf(t, r.Snapshot)
	if !slices.Equal(tagNames(c.Tags), []string{"technical:tech_landscape"}) || len(c.TagCandidates) != 1 ||
		c.TagCandidates[0].State != semantic.StateModelUnscored || slices.Contains(r.Snapshot.ObservationIDs, vis) {
		t.Fatalf("snapshot content %+v ids %v", c, r.Snapshot.ObservationIDs)
	}
	res, err := e.facade.SearchText(e.ctx, client, knowledge.TextSearch{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"},
		Text: "cat", TopK: 3, Rerank: &knowledge.RerankOptions{Strategy: knowledge.StrategyTextQuery, ProfileID: "rr-mock"}})
	if err != nil || res.Rerank == nil || res.Rerank.Status != knowledge.RerankSucceeded {
		t.Fatalf("search %+v %v", res.Rerank, err)
	}
	docs := e.rr.Requests[len(e.rr.Requests)-1].Documents
	want := "a hill under the sky Tags: tech_landscape Unverified model tags: hill"
	if len(docs) != 1 || docs[0].Text != want || docs[0].Image != nil {
		t.Fatalf("rerank documents %+v", docs)
	}
}

func TestSnapshotsInvalidateOnlyAffectedOutputs(t *testing.T) {
	e := newEnv(t)
	a1, a2 := e.seedAsset("client"), e.seedAsset("client")
	catObs := e.observe(a1, evidence.KindTag, evidence.SourceModel, map[string]string{"tag": "cat"}, evidence.ScoreModelConfidence, f64(0.9))
	e.observe(a1, evidence.KindTag, evidence.SourceModel, map[string]string{"tag": "dog"}, evidence.ScoreTaggerProbability, f64(0.2))
	e.observe(a1, evidence.KindTag, evidence.SourcePipelineReadback, map[string]string{"tag": "sky"}, evidence.ScoreNone, nil)
	aki := knowledge.EntityRef{EntityType: "character", Namespace: "work:alpha", Name: "Aki"}
	e.observe(a1, evidence.KindEntityCandidate, evidence.SourceModel, aki, evidence.ScoreModelConfidence, f64(0.6))
	e.observe(a2, evidence.KindTag, evidence.SourceModel, map[string]string{"tag": "sea"}, evidence.ScoreModelConfidence, f64(0.95))

	r1, err := e.facade.RebuildSnapshot(e.ctx, admin, a1.AssetID, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := contentOf(t, r1.Snapshot)
	if !r1.Changed || r1.Snapshot.Version != 1 || !slices.Equal(tagNames(c.Tags), []string{"general:cat"}) ||
		!slices.Equal(tagNames(c.TagCandidates), []string{"general:dog", "general:sky"}) || len(c.Entities) != 1 || c.Entities[0].NodeID == "" ||
		len(r1.CreatedEdges) != 1 {
		t.Fatalf("v1 %+v content %+v", r1, c)
	}
	if len(r1.Snapshot.InputDigest) != 64 || slices.Contains(r1.Snapshot.ObservationIDs, "") {
		t.Fatalf("digest %q", r1.Snapshot.InputDigest)
	}
	if _, err := e.facade.RebuildSnapshot(e.ctx, admin, a2.AssetID, 0); err != nil {
		t.Fatal(err)
	}
	// Same inputs: no new version.
	again, err := e.facade.RebuildSnapshot(e.ctx, admin, a1.AssetID, 0)
	if err != nil || again.Changed || again.Snapshot.ID != r1.Snapshot.ID {
		t.Fatalf("idempotent rebuild %+v %v", again, err)
	}
	// Downstream outputs: an enriched vector bound to v1 and a full vector.
	enriched := e.vector("s4", "emb-both", a1, vectors.ScopeEnriched, r1.Snapshot.ID, 1, 1, 0, 0)
	full := e.vector("s4", "emb-both", a1, vectors.ScopeFull, "", 1, 0, 0, 0)
	other := e.vector("s4", "emb-both", a2, vectors.ScopeFull, "", 0, 1, 0, 0)

	// Human correction: reject "cat". New version; only the enriched
	// vector of a1 is invalidated; the entity edge is unchanged.
	_, r2, err := e.facade.AddHumanObservation(e.ctx, admin, a1.AssetID, 0, knowledge.HumanObservation{Kind: "tag",
		Value: []byte(`{"tag":"cat","action":"reject"}`)})
	if err != nil {
		t.Fatal(err)
	}
	c2 := contentOf(t, r2.Snapshot)
	if !r2.Changed || r2.Snapshot.Version != 2 || r2.Snapshot.PreviousID != r1.Snapshot.ID || len(c2.Tags) != 0 ||
		!slices.Equal(tagNames(c2.Suppressed), []string{"general:cat"}) {
		t.Fatalf("v2 %+v %+v", r2, c2)
	}
	if !slices.Equal(r2.InvalidatedEmbeddings, []string{enriched}) || len(r2.RetiredEdges) != 0 || len(r2.CreatedEdges) != 0 {
		t.Fatalf("affected outputs %+v", r2)
	}
	if slices.Contains(r2.Snapshot.ObservationIDs, catObs) {
		t.Fatal("a rejected model observation is still adopted")
	}
	var lifecycles []string
	rows, _ := e.pool.Query(e.ctx, `SELECT lifecycle FROM embedding_vectors WHERE id = ANY ($1::uuid[]) ORDER BY array_position($1::uuid[], id)`,
		[]string{enriched, full, other})
	lifecycles, _ = pgx.CollectRows(rows, pgx.RowTo[string])
	if !slices.Equal(lifecycles, []string{"invalidated", "active", "active"}) {
		t.Fatalf("lifecycles %v", lifecycles)
	}
	// Policy change: a lower tagger threshold adopts "dog" on a1 only. No
	// observation is recomputed (no model call exists in this path).
	e.policy.Version = "fusion.v2"
	e.policy.Thresholds = map[evidence.ScoreKind]semantic.Threshold{evidence.ScoreModelConfidence: {Value: 0.7},
		evidence.ScoreTaggerProbability: {Value: 0.1}}
	e.rebuildFacade()
	var before int
	_ = e.pool.QueryRow(e.ctx, `SELECT count(*) FROM observations`).Scan(&before)
	rec, err := e.facade.Reconcile(e.ctx, 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Examined != 2 || rec.Unchanged != 1 || len(rec.Changed) != 1 || rec.Changed[0].AssetID != a1.AssetID {
		t.Fatalf("reconcile %+v", rec)
	}
	var after int
	_ = e.pool.QueryRow(e.ctx, `SELECT count(*) FROM observations`).Scan(&after)
	if after != before {
		t.Fatal("reconcile created observations")
	}
	cur, _ := e.facade.CurrentSnapshot(e.ctx, client, a1.AssetID, 0)
	if cur.Version != 3 || cur.PolicyVersion != "fusion.v2" || !slices.Equal(tagNames(contentOf(t, cur).Tags), []string{"general:dog"}) {
		t.Fatalf("v3 %+v", cur)
	}
	a2snap, _ := e.facade.CurrentSnapshot(e.ctx, client, a2.AssetID, 0)
	if a2snap.Version != 1 || a2snap.PolicyVersion != "fusion.v1" {
		t.Fatalf("unaffected revision got a new snapshot: %+v", a2snap)
	}
	// Human rejects the entity: its AI edge is retired.
	_, r4, err := e.facade.AddHumanObservation(e.ctx, admin, a1.AssetID, 0, knowledge.HumanObservation{Kind: "entity_candidate",
		Value: []byte(`{"entity_type":"character","namespace":"work:alpha","name":"Aki","action":"reject"}`)})
	if err != nil || len(r4.RetiredEdges) != 1 || r4.RetiredEdges[0] != r1.CreatedEdges[0] {
		t.Fatalf("entity rejection %+v %v", r4, err)
	}
	// Snapshots are immutable; the stale-generation commit is fenced.
	if _, err := e.pool.Exec(e.ctx, `UPDATE semantic_snapshots SET policy_version = 'x' WHERE id = $1`, r1.Snapshot.ID); err == nil {
		t.Fatal("snapshot is mutable")
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET generation = generation + 1 WHERE id = $1`, a1.AssetID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.sem.CommitSnapshot(e.ctx, nil, knowledge.SnapshotCommit{Ref: a1, PolicyVersion: "fusion.v2", Content: []byte(`{"x":1}`)}); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("stale generation commit: %v", err)
	}
	// Visibility: another owner's revision is not found.
	if _, err := e.facade.CurrentSnapshot(e.ctx, client2, a2.AssetID, 0); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-owner snapshot: %v", err)
	}
}

func nodeStatus(t *testing.T, e *env, id string) (string, *string) {
	t.Helper()
	var st string
	var into *string
	if err := e.pool.QueryRow(e.ctx, `SELECT status, merged_into::text FROM graph_nodes WHERE id = $1`, id).Scan(&st, &into); err != nil {
		t.Fatal(err)
	}
	return st, into
}

func TestEntitiesReviewNoTransitiveMergeAndSplit(t *testing.T) {
	e := newEnv(t)
	a1, a2, a3 := e.seedAsset("client"), e.seedAsset("client"), e.seedAsset("client")
	x := knowledge.EntityRef{EntityType: "character", Namespace: "work:alpha", Name: "Aki"}
	y := knowledge.EntityRef{EntityType: "character", Namespace: "work:beta", Name: "Aki"}
	z := knowledge.EntityRef{EntityType: "character", Namespace: "work:gamma", Name: "Akira"}
	same := func(a, b knowledge.EntityRef) map[string]any {
		return map[string]any{"dimension": "character", "verdict": "likely_same", "a": a, "b": b}
	}
	e.observe(a1, evidence.KindComparison, evidence.SourceModel, same(x, y), evidence.ScoreNone, nil)
	e.observe(a2, evidence.KindComparison, evidence.SourceModel, same(y, z), evidence.ScoreNone, nil)
	for _, ref := range []content.RevisionRef{a1, a2} {
		if _, err := e.facade.RebuildSnapshot(e.ctx, admin, ref.AssetID, 0); err != nil {
			t.Fatal(err)
		}
	}
	openQuery := knowledge.ReviewQuery{State: "open", Limit: 10}
	items, err := e.facade.ReviewItems(e.ctx, admin, openQuery)
	if err != nil || len(items) != 2 {
		t.Fatalf("review items %+v %v", items, err)
	}
	var merged int
	_ = e.pool.QueryRow(e.ctx, `SELECT count(*) FROM graph_nodes WHERE status = 'merged'`).Scan(&merged)
	if merged != 0 {
		t.Fatal("a judgment merged entities automatically")
	}
	nx, _, _ := e.sem.ResolveEntity(e.ctx, x, evidence.SourceModel)
	ny, _, _ := e.sem.ResolveEntity(e.ctx, y, evidence.SourceModel)
	nz, _, _ := e.sem.ResolveEntity(e.ctx, z, evidence.SourceModel)
	if nx == ny || ny == nz || nx == nz {
		t.Fatal("same-name entities of different namespaces were conflated")
	}
	// Approve X~Y: a human merge. Y~Z stays open; Z is not merged into X.
	var xy, yz knowledge.ReviewItem
	for _, it := range items {
		pair := []string{it.NodeA, it.NodeB}
		if slices.Contains(pair, nz) {
			yz = it
		} else {
			xy = it
		}
	}
	it, change, err := e.facade.DecideReview(e.ctx, admin, xy.ID, knowledge.ReviewDecision{Approve: true, Note: "same character"})
	if err != nil || it.State != "approved" || change == nil || change.Action != "merge" {
		t.Fatalf("approve %+v %+v %v", it, change, err)
	}
	if _, _, err := e.facade.DecideReview(e.ctx, admin, xy.ID, knowledge.ReviewDecision{}); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("second decision: %v", err)
	}
	if st, into := nodeStatus(t, e, nz); st != "candidate" || into != nil {
		t.Fatalf("Z was merged transitively: %s %v", st, into)
	}
	if open, _ := e.facade.ReviewItems(e.ctx, admin, openQuery); len(open) != 1 || open[0].ID != yz.ID {
		t.Fatalf("open items %+v", open)
	}
	// Reject Y~Z; rebuilding never re-proposes it.
	if _, _, err := e.facade.DecideReview(e.ctx, admin, yz.ID, knowledge.ReviewDecision{Note: "different"}); err != nil {
		t.Fatal(err)
	}
	r, err := e.facade.RebuildSnapshot(e.ctx, admin, a2.AssetID, 0)
	if err != nil || len(r.ReviewItemsProposed) != 0 {
		t.Fatalf("re-proposed %+v %v", r, err)
	}
	var hist int
	_ = e.pool.QueryRow(e.ctx, `SELECT count(*) FROM entity_history`).Scan(&hist)
	if hist != 2 {
		t.Fatalf("history rows %d", hist)
	}
	// Anonymous candidates are stable.
	anon := knowledge.EntityRef{EntityType: "character", Namespace: "anonymous", AnonymousKey: "k1"}
	n1, _, _ := e.sem.ResolveEntity(e.ctx, anon, evidence.SourceModel)
	n2, _, _ := e.sem.ResolveEntity(e.ctx, anon, evidence.SourceModel)
	if n1 == "" || n1 != n2 {
		t.Fatalf("anonymous %s %s", n1, n2)
	}
	// Split: move one alias and the depicts edge of a3 to a new entity.
	e.observe(a3, evidence.KindEntityCandidate, evidence.SourceModel, z, evidence.ScoreNone, nil)
	r3, err := e.facade.RebuildSnapshot(e.ctx, admin, a3.AssetID, 0)
	if err != nil || len(r3.CreatedEdges) != 1 {
		t.Fatalf("a3 %+v %v", r3, err)
	}
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO entity_aliases (node_id, namespace, alias, source_kind) VALUES ($1, 'work:gamma', 'Akira-alt', 'human')`, nz); err != nil {
		t.Fatal(err)
	}
	ch, err := e.facade.SplitEntity(e.ctx, admin, nz, knowledge.SplitRequest{DisplayName: "Akira (other)",
		Aliases: []knowledge.AliasRef{{Namespace: "work:gamma", Alias: "Akira-alt"}}, EdgeIDs: r3.CreatedEdges})
	if err != nil || ch.OtherNode == "" || len(ch.MovedEdges) != 1 {
		t.Fatalf("split %+v %v", ch, err)
	}
	var to string
	_ = e.pool.QueryRow(e.ctx, `SELECT to_node::text FROM graph_edges WHERE id = $1`, r3.CreatedEdges[0]).Scan(&to)
	if to != ch.OtherNode {
		t.Fatalf("edge not moved: %s", to)
	}
	// Ambiguity: two live entities share an alias -> no edge, listed.
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO entity_aliases (node_id, namespace, alias, source_kind) VALUES ($1, 'work:gamma', 'Akira', 'human')`, ch.OtherNode); err != nil {
		t.Fatal(err)
	}
	node, amb, err := e.sem.ResolveEntity(e.ctx, z, evidence.SourceModel)
	if err != nil || node != "" || len(amb) != 2 {
		t.Fatalf("ambiguous %q %v %v", node, amb, err)
	}
}

func TestGraphGenerationsNeighborhoodAndAtlas(t *testing.T) {
	e := newEnv(t)
	var refs []content.RevisionRef
	for i := range 4 {
		ref := e.seedAsset("client")
		refs = append(refs, ref)
		e.vector("s4", "emb-both", ref, vectors.ScopeFull, "", 1, float32(i)*0.4, float32(i%2)*0.3, 0.1)
	}
	b1 := e.seedAsset("client2")
	e.vector("s4", "emb-both", b1, vectors.ScopeFull, "", 1, 0.1, 0, 0.1)

	// A human relation that rebuilds must keep.
	n0, _ := e.sem.ImageNode(e.ctx, refs[0].AssetID)
	n3, _ := e.sem.ImageNode(e.ctx, refs[3].AssetID)
	var human string
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO graph_edges (from_node, to_node, relation, origin, created_by)
		VALUES ($1, $2, 'user_related', 'human', 'admin') RETURNING id::text`, n0, n3).Scan(&human); err != nil {
		t.Fatal(err)
	}
	g1, edges, err := e.facade.BuildSimilarity(e.ctx, "s4", 2)
	if err != nil || edges != 10 {
		t.Fatalf("generation 1: %d %v", edges, err)
	}
	g2, _, err := e.facade.BuildSimilarity(e.ctx, "s4", 2)
	if err != nil || g2 == g1 {
		t.Fatal(err)
	}
	var st1, st2, hs string
	_ = e.pool.QueryRow(e.ctx, `SELECT status FROM graph_generations WHERE id = $1`, g1).Scan(&st1)
	_ = e.pool.QueryRow(e.ctx, `SELECT status FROM graph_generations WHERE id = $1`, g2).Scan(&st2)
	_ = e.pool.QueryRow(e.ctx, `SELECT status FROM graph_edges WHERE id = $1`, human).Scan(&hs)
	if st1 != "retired" || st2 != "active" || hs != "active" {
		t.Fatalf("generations %s %s human %s", st1, st2, hs)
	}
	sg, err := e.facade.Neighborhood(e.ctx, client, knowledge.NeighborhoodQuery{NodeID: n0, Hops: 1, MaxNodes: 50, MaxEdges: 100})
	if err != nil {
		t.Fatal(err)
	}
	rel := map[string]int{}
	for _, ed := range sg.Edges {
		rel[ed.Relation]++
		if ed.GenerationID != "" && ed.GenerationID != g2 {
			t.Fatalf("edge of a retired generation: %+v", ed)
		}
		if ed.Relation == "similar_visual" && (len(ed.Evidence) != 2 || ed.ScoreKind != "distance" || ed.Rank == nil) {
			t.Fatalf("similarity edge %+v", ed)
		}
	}
	if rel["user_related"] != 1 || rel["similar_visual"] == 0 {
		t.Fatalf("relations %v", rel)
	}
	bnode, _ := e.sem.ImageNode(e.ctx, b1.AssetID)
	for _, n := range sg.Nodes {
		if n.ID == bnode {
			t.Fatal("another owner's image node is visible")
		}
	}
	if _, err := e.facade.Neighborhood(e.ctx, client2, knowledge.NeighborhoodQuery{NodeID: n0, Hops: 1, MaxNodes: 5, MaxEdges: 5}); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("invisible center: %v", err)
	}
	small, _ := e.facade.Neighborhood(e.ctx, admin, knowledge.NeighborhoodQuery{NodeID: n0, Hops: 2, MaxNodes: 2, MaxEdges: 100})
	if !small.Truncated || len(small.Nodes) > 2 {
		t.Fatalf("bounds %+v", small)
	}
	// Deleting an asset removes its node from reads.
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET lifecycle = 'deleted' WHERE id = $1`, refs[3].AssetID); err != nil {
		t.Fatal(err)
	}
	sg, _ = e.facade.Neighborhood(e.ctx, client, knowledge.NeighborhoodQuery{NodeID: n0, Hops: 1, MaxNodes: 50, MaxEdges: 100})
	for _, ed := range sg.Edges {
		if ed.To == n3 || ed.From == n3 {
			t.Fatal("edge to a deleted image is served")
		}
	}

	// Atlas: 4 active vectors (one deleted) < min 5 -> insufficient.
	p1, err := e.facade.Project(e.ctx, admin, knowledge.ProjectionRequest{SpaceID: "s4"})
	if err != nil || p1.Status != knowledge.ProjectionInsufficient || len(p1.Points) != 0 || p1.InputCount != 4 {
		t.Fatalf("small N %+v %v", p1, err)
	}
	again, _ := e.facade.Project(e.ctx, admin, knowledge.ProjectionRequest{SpaceID: "s4"})
	if again.ID != p1.ID {
		t.Fatal("identical projection inputs were not reused")
	}
	for i := range 2 {
		ref := e.seedAsset("client")
		e.vector("s4", "emb-both", ref, vectors.ScopeFull, "", 0.2, 1, float32(i), 0.5)
	}
	p2, err := e.facade.Project(e.ctx, admin, knowledge.ProjectionRequest{SpaceID: "s4"})
	if err != nil || p2.Status != knowledge.ProjectionReady || len(p2.Points) != 6 || p2.ID == p1.ID {
		t.Fatalf("ready %+v %v", p2, err)
	}
	cv, err := e.facade.Projection(e.ctx, client, p2.ID)
	if err != nil || len(cv.Points) != 5 || cv.HiddenPoints != 1 {
		t.Fatalf("client view %d hidden %d %v", len(cv.Points), cv.HiddenPoints, err)
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE assets SET lifecycle = 'deleted' WHERE id = $1`, refs[0].AssetID); err != nil {
		t.Fatal(err)
	}
	cv, _ = e.facade.Projection(e.ctx, client, p2.ID)
	if len(cv.Points) != 4 || cv.HiddenPoints != 2 {
		t.Fatalf("after deletion %d hidden %d", len(cv.Points), cv.HiddenPoints)
	}
	if _, err := e.pool.Exec(e.ctx, `UPDATE atlas_points SET x = 0 WHERE projection_id = $1`, p2.ID); err == nil {
		t.Fatal("atlas points are mutable")
	}
}
