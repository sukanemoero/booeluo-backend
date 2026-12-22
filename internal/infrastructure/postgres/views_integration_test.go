package postgres

// S7a read models against PostgreSQL: owner scope, quarantine, post links,
// deletion gate, media sources, asset detail, upload receipts with batches
// (migration 0024) and the system views.

import (
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

func batchBuilder(principal, key, batch string) func(string, int) (jobs.NewJob, error) {
	return func(assetID string, rev int) (jobs.NewJob, error) {
		nj, err := jobs.P1StoragePlan().NewStagedJob(jobs.Submission{Principal: principal, Scope: "POST/v1/uploads",
			IdempotencyKey: key, AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-"+key)))
		nj.UploadBatch = batch
		return nj, err
	}
}

func TestIntegrationViewsReceipts(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	vs := NewViewStore(f.pool)
	mk := func(principal, key, batch string) jobs.Job {
		t.Helper()
		j, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/"+principal+key+".png", principal+key),
			batchBuilder(principal, key, batch))
		if err != nil || !created {
			t.Fatalf("create %s/%s: %v %v", principal, key, created, err)
		}
		return j
	}
	a1 := mk("client", "k1", "b1")
	mk("client", "k2", "b1")
	mk("client", "k3", "")
	mk("other", "k1", "b1")

	all, err := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "POST/v1/uploads", Limit: 10})
	if err != nil || len(all) != 3 || all[0].IdempotencyKey != "k3" || all[0].Batch != nil {
		t.Fatalf("all %+v %v", all, err)
	}
	for _, r := range all {
		if r.CreatedAt.Location() != time.UTC || len(r.Input.SHA256) != 64 || r.PlanVersion == "" {
			t.Fatalf("receipt %+v", r)
		}
	}
	b, err := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "POST/v1/uploads", Batch: "b1", Limit: 10})
	if err != nil || len(b) != 2 || *b[0].Batch != "b1" {
		t.Fatalf("batch %+v %v", b, err)
	}
	k, err := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "POST/v1/uploads", IdempotencyKey: "k1", Limit: 10})
	if err != nil || len(k) != 1 || k[0].JobID != a1.ID || k[0].AssetID != a1.AssetID {
		t.Fatalf("key %+v %v", k, err)
	}
	p1, _ := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "POST/v1/uploads", Limit: 2})
	p2, err := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "POST/v1/uploads", Limit: 2,
		AfterAt: p1[1].CreatedAt, AfterID: p1[1].JobID})
	if err != nil || len(p2) != 1 || p2[0].JobID != a1.ID {
		t.Fatalf("page 2 %+v %v", p2, err)
	}
	if o, _ := vs.Receipts(ctx, views.ReceiptQuery{Principal: "other", Scope: "POST/v1/uploads", Limit: 10}); len(o) != 1 {
		t.Fatalf("other %+v", o)
	}
	// The batch is immutable and bounded.
	if _, err := f.pool.Exec(ctx, `UPDATE jobs SET upload_batch = 'b2' WHERE id = $1`, a1.ID); err == nil {
		t.Fatal("batch update allowed")
	}
	if _, err := f.pool.Exec(ctx, `UPDATE jobs SET upload_batch = NULL WHERE id = $1`, a1.ID); err == nil {
		t.Fatal("batch clear allowed")
	}
	_, _, err = f.jobs.CreateStaged(ctx, uploadContent("up/bad.png", "bad"), batchBuilder("client", "kbad", "-bad"))
	if err == nil {
		t.Fatal("invalid batch accepted")
	}
	if _, err := vs.Receipts(ctx, views.ReceiptQuery{Principal: "client", Scope: "x", Limit: 500}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("unbounded %v", err)
	}
}

func TestIntegrationViewsLinksMediaDetail(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	vs := NewViewStore(f.pool)
	j, _ := f.storeV2(t, "s1", "stored-bytes", 41)
	asset := j.AssetID
	client := knowledge.Viewer{Principal: "client"}
	other := knowledge.Viewer{Principal: "other"}
	admin := knowledge.Viewer{Principal: "admin", Admin: true}

	links, err := vs.Links(ctx, client, string(testInstance), []int64{41, 42})
	if err != nil || len(links) != 1 || !links[41].Visible || links[41].AssetID != asset || links[41].StorageState != "stored" {
		t.Fatalf("links %+v %v", links, err)
	}
	if l, _ := vs.Links(ctx, other, string(testInstance), []int64{41}); l[41].Visible || l[41].AssetID == "" {
		t.Fatalf("other links %+v", l)
	}
	if l, _ := vs.Links(ctx, client, "another-booru", []int64{41}); len(l) != 0 {
		t.Fatalf("other instance %+v", l)
	}
	bound, intent, err := vs.DeletionGate(ctx, string(testInstance), 41)
	if err != nil || !bound || intent {
		t.Fatalf("gate %v %v %v", bound, intent, err)
	}
	if b, _, _ := vs.DeletionGate(ctx, string(testInstance), 42); b {
		t.Fatal("unbound post bound")
	}
	if open, err := vs.OpenIncident(ctx, string(testInstance), 41); err != nil || open {
		t.Fatalf("incident %v %v", open, err)
	}

	m, err := vs.AssetMedia(ctx, client, asset)
	if err != nil || m.StorageState != "stored" || m.PostID != 41 || m.Instance != string(testInstance) ||
		m.BooruMD5 != storedMD5 || len(m.StoredSHA256) != 64 || m.Sample != nil || m.Quarantined {
		t.Fatalf("media %+v %v", m, err)
	}
	if _, err := vs.AssetMedia(ctx, other, asset); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("other media %v", err)
	}
	if _, err := vs.AssetMedia(ctx, client, "nope"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("bad id %v", err)
	}
	if _, _, err := vs.RegionCrop(ctx, client, "00000000-0000-4000-8000-000000000999"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("crop %v", err)
	}

	d, err := vs.AssetDetail(ctx, client, asset)
	if err != nil || d.ID != asset || d.SourceType != "staged_upload" || len(d.Revisions) != 1 || d.Revisions[0].Storage == nil ||
		d.Revisions[0].Storage.State != "stored" || d.Revisions[0].Storage.ExternalPostID == nil ||
		*d.Revisions[0].Storage.ExternalPostID != 41 || len(d.Jobs) != 1 || d.Jobs[0].ID != j.ID ||
		d.CreatedAt.Location() != time.UTC || d.Attributes.Measurements == nil || d.Tags.Technical == nil {
		t.Fatalf("detail %+v %v", d, err)
	}
	if _, err := vs.AssetDetail(ctx, other, asset); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("other detail %v", err)
	}
	if d.GraphNodeID != nil {
		t.Fatalf("graph node before the pipeline created one: %v", *d.GraphNodeID)
	}
	// S7b: the image node of the asset is reported once it exists.
	node, err := NewSemanticStore(f.pool).ImageNode(ctx, asset)
	if err != nil {
		t.Fatal(err)
	}
	if d, err = vs.AssetDetail(ctx, client, asset); err != nil || d.GraphNodeID == nil || *d.GraphNodeID != node {
		t.Fatalf("graph node %v %v", d.GraphNodeID, err)
	}

	// Duplicate-post oracle: a binding the client's upload did not create
	// hides the post, its provenance and the shared metadata.
	if _, err := f.pool.Exec(ctx, `UPDATE asset_storage SET provenance = 'duplicate_existing' WHERE asset_id = $1`, asset); err != nil {
		t.Fatalf("set provenance: %v", err)
	}
	if l, _ := vs.Links(ctx, client, string(testInstance), []int64{41}); l[41].Visible {
		t.Fatalf("duplicate binding visible %+v", l)
	}
	if l, _ := vs.Links(ctx, admin, string(testInstance), []int64{41}); !l[41].Visible {
		t.Fatalf("admin binding %+v", l)
	}
	d, err = vs.AssetDetail(ctx, client, asset)
	if err != nil || d.Revisions[0].Storage.ExternalPostID != nil || d.Revisions[0].Storage.Provenance != "" ||
		d.Tags.Booru != nil || !d.Tags.BooruWithheld {
		t.Fatalf("withheld detail %+v %+v %v", d.Revisions[0].Storage, d.Tags, err)
	}
	if d, _ = vs.AssetDetail(ctx, admin, asset); d.Revisions[0].Storage.ExternalPostID == nil || d.Tags.BooruWithheld {
		t.Fatalf("admin detail %+v", d.Revisions[0].Storage)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE asset_storage SET provenance = 'created' WHERE asset_id = $1`, asset); err != nil {
		t.Fatal(err)
	}
	if d, _ = vs.AssetDetail(ctx, client, asset); d.Tags.BooruWithheld || d.Revisions[0].Storage.ExternalPostID == nil {
		t.Fatalf("own created post tags %+v", d.Tags)
	}

	// Quarantine: refused to clients, flagged for admins and in links.
	if _, err := f.pool.Exec(ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id,
		status, quarantined) VALUES ($1, 1, $2, 41, 'changed', true)`, asset, string(testInstance)); err != nil {
		t.Fatal(err)
	}
	if l, _ := vs.Links(ctx, client, string(testInstance), []int64{41}); !l[41].Quarantined {
		t.Fatalf("quarantined link %+v", l)
	}
	if m, _ := vs.AssetMedia(ctx, admin, asset); !m.Quarantined {
		t.Fatalf("quarantined media %+v", m)
	}
	if _, err := vs.AssetDetail(ctx, client, asset); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("quarantined client detail %v", err)
	}
	d, err = vs.AssetDetail(ctx, admin, asset)
	if err != nil || d.Integrity == nil || !d.Integrity.Quarantined || d.Integrity.Status != "changed" {
		t.Fatalf("admin detail %+v %v", d.Integrity, err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO deletion_intents (asset_id, requested_by) VALUES ($1, 'admin')`, asset); err != nil {
		t.Fatal(err)
	}
	if _, intent, _ := vs.DeletionGate(ctx, string(testInstance), 41); !intent {
		t.Fatal("intent not seen")
	}
}

func TestIntegrationViewsSystem(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	vs := NewViewStore(f.pool)
	pv, err := vs.Providers(ctx, time.Now().Add(-time.Hour))
	if err != nil || len(pv.Profiles) == 0 || pv.Totals.ActualUSD != "0" || pv.Totals.EstimatedUSD != "0" {
		t.Fatalf("providers %+v %v", pv, err)
	}
	for _, p := range pv.Profiles {
		if p.Config["provider"] == nil || p.CreatedAt.Location() != time.UTC {
			t.Fatalf("profile %+v", p)
		}
	}
	mb, err := vs.Messaging(ctx)
	if err != nil || len(mb) == 0 || mb[0].Name != "default" || len(mb[0].Routes) == 0 {
		t.Fatalf("messaging %+v %v", mb, err)
	}
	if _, _, err := f.jobs.CreateStaged(ctx, uploadContent("up/s.png", "sys"), uploadBuilder("client", "sys")); err != nil {
		t.Fatal(err)
	}
	sv, err := vs.Storage(ctx)
	if err != nil || sv.Staging.RetainedInputs != 1 || sv.Staging.RetainedBytes != 3 || sv.Artifacts.ByProfile == nil {
		t.Fatalf("storage %+v %v", sv, err)
	}
	ev, err := vs.Events(ctx, 5)
	if err != nil || ev.Failures == nil || ev.Lifecycle == nil || ev.Incidents == nil {
		t.Fatalf("events %+v %v", ev, err)
	}
	if _, err := vs.Events(ctx, 0); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("events bound %v", err)
	}
}

func TestRedactConfig(t *testing.T) {
	got := redactConfig(map[string]any{"api_key": "s3cr3t", "nested": map[string]any{"Authorization": "Bearer x", "url": "https://u:p@h/x"},
		"list": []any{map[string]any{"token": "t"}}, "model": "m"}).(map[string]any)
	s := strings.ToLower(strings.Join([]string{got["api_key"].(string), got["nested"].(map[string]any)["Authorization"].(string),
		got["nested"].(map[string]any)["url"].(string), got["list"].([]any)[0].(map[string]any)["token"].(string)}, " "))
	if strings.Contains(s, "s3cr3t") || strings.Contains(s, "bearer") || strings.Contains(s, "u:p") || got["model"] != "m" {
		t.Fatalf("redacted %v", got)
	}
}

func TestIntegrationViewsSearchCatalog(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	vs := NewViewStore(f.pool)
	ps, vec := NewProfileStore(f.pool), NewVectorStore(f.pool)
	for _, p := range []jobs.Profile{
		{ID: "cat-emb", Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "p1"},
		{ID: "cat-rr", Capability: jobs.CapabilityRerank, Provider: "mock", Model: "rr", ModelRevision: "1", PreprocessingFingerprint: "none"},
	} {
		if _, err := ps.Register(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := vec.CreateSpace(ctx, vectors.Space{ID: "cat-s4", Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone,
		Description: "catalog test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := vec.AddMember(ctx, vectors.Member{SpaceID: "cat-s4", ProfileID: "cat-emb", Role: vectors.RoleBoth,
		Scopes: []vectors.InputScope{vectors.ScopeFull, vectors.ScopeText}}); err != nil {
		t.Fatal(err)
	}
	c, err := vs.SearchCatalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var sp *views.SearchSpace
	for i := range c.Spaces {
		if c.Spaces[i].ID == "cat-s4" {
			sp = &c.Spaces[i]
		}
	}
	if sp == nil || sp.Dimension != 4 || sp.Metric != "cosine" || sp.Description != "catalog test" || len(sp.Members) != 1 ||
		sp.Members[0].ProfileID != "cat-emb" || sp.Members[0].Role != "both" || strings.Join(sp.Members[0].InputScopes, ",") != "full,text" {
		t.Fatalf("space %+v", sp)
	}
	found := false
	for _, p := range c.RerankProfiles {
		found = found || (p.ID == "cat-rr" && p.Capability == "rerank")
		if p.Capability != "rerank" {
			t.Fatalf("non-rerank profile %+v", p)
		}
	}
	if !found {
		t.Fatalf("rerank profiles %+v", c.RerankProfiles)
	}
}
