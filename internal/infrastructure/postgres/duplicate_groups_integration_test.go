package postgres

import (
	"crypto/sha256"
	"errors"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

func TestIntegrationDuplicateGroups(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	st := NewViewStore(f.pool)
	instance := string(testInstance)
	owner := knowledge.Viewer{Principal: "client"}
	other := knowledge.Viewer{Principal: "other"}
	admin := knowledge.Viewer{Principal: "admin", Admin: true}

	original, _ := f.storeV2(t, "original", "original-bytes", 41)
	reupload, _ := f.storeV2(t, "reupload", "original-bytes", 41)
	resized, _ := f.storeV2(t, "resized", "small-bytes", 42)
	withText, _ := f.storeV2(t, "with-text", "overlay-bytes", 43)
	// Identical upload bytes do not prove the backend stored identical bytes.
	transformed, in := f.uploadV2(t, "transformed", "original-bytes")
	in.MediaType = "image/jpeg"
	f.ingest(t, f.stepsByName(t, transformed.ID)[jobs.P1IngestionStep], in, "stripped-metadata", 44)

	for _, j := range []jobs.Job{original, resized} {
		_, err := f.pool.Exec(ctx, `
			INSERT INTO image_fingerprints (asset_id, revision, generation, source_sha256, algorithm,
			    pixel_sha256, bands, payload, job_id, step_id)
			SELECT st.asset_id, st.asset_revision, $2, st.stored_sha256, $3,
			    repeat('a', 64), ARRAY['test-band'], '{}', $4, st.step_id
			FROM asset_storage st WHERE st.asset_id = $1`, j.AssetID, j.AssetGeneration, relationships.Algorithm, j.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO image_relationship_evidence
		    (a_asset_id, a_revision, a_generation, b_asset_id, b_revision, b_generation, algorithm, relation, directed, evidence, job_id, step_id)
		SELECT $1, 1, $2, $3, 1, $4, $5, 'RESOLUTION_VARIANT_OF', true, '{}', job_id, step_id
		FROM image_fingerprints WHERE asset_id = $1`, resized.AssetID, resized.AssetGeneration, original.AssetID, original.AssetGeneration, relationships.Algorithm); err != nil {
		t.Fatal(err)
	}
	storeDuplicateGroupVectors(t, f, original, withText, transformed)

	list := func(v knowledge.Viewer, after string, fetch int) []views.DuplicateGroup {
		t.Helper()
		groups, err := st.DuplicateGroups(ctx, v, instance, after, fetch)
		if err != nil {
			t.Fatal(err)
		}
		return groups
	}
	groups := list(owner, "", 21)
	if len(groups) != 3 {
		t.Fatalf("want one exact group and two visual pairs, got %+v", groups)
	}
	exactIndex := slices.IndexFunc(groups, func(g views.DuplicateGroup) bool { return g.Reason == "exact" })
	if exactIndex < 0 {
		t.Fatal("verified byte identity missing")
	}
	exact := groups[exactIndex]
	assertDuplicateMembers(t, exact, original.AssetID, reupload.AssetID)
	similarMembers := map[string]bool{}
	for _, g := range groups {
		if g.Reason == "similar" {
			for _, m := range g.Members {
				similarMembers[m.AssetID] = true
			}
		}
	}
	if len(similarMembers) != 3 || !similarMembers[original.AssetID] || !similarMembers[withText.AssetID] || !similarMembers[resized.AssetID] {
		t.Fatalf("wrong visual candidates: %+v", groups)
	}
	if second := list(owner, groups[0].ID, 21); len(second) != 2 || second[0].ID != groups[1].ID || second[1].ID != groups[2].ID {
		t.Fatalf("unstable keyset: %+v -> %+v", groups, second)
	}
	if hidden := list(other, "", 21); len(hidden) != 0 {
		t.Fatalf("leaked to another principal: %+v", hidden)
	}
	if hidden, err := st.DuplicateGroups(ctx, admin, "other-instance", "", 21); err != nil || len(hidden) != 0 {
		t.Fatalf("leaked across instances: %+v %v", hidden, err)
	}
	resolve := func(v knowledge.Viewer, version string, decision views.DuplicateResolution, want error) {
		t.Helper()
		if err := st.ResolveDuplicateGroup(ctx, v, instance, exact.ID, version, decision); !errors.Is(err, want) {
			t.Fatalf("resolve %s/%s = %v, want %v", v.Principal, decision, err, want)
		}
	}
	resolve(other, exact.Version, "keep_all", jobs.ErrNotFound)
	resolve(owner, "stale", "keep_all", jobs.ErrConflict)
	before := f.metaSnapshot(t, original.ID)
	resolve(owner, exact.Version, "keep_all", nil)
	resolve(owner, exact.Version, "keep_all", nil)
	resolve(owner, exact.Version, "dismiss", jobs.ErrConflict)
	if after := list(owner, "", 21); len(after) != 2 || len(list(admin, "", 21)) != 3 {
		t.Fatalf("decision failed to suppress only caller's group: %+v", after)
	}
	if after := f.metaSnapshot(t, original.ID); after != before {
		t.Fatal("personal decision modified storage, job, or metadata")
	}

	fresh, _ := f.storeV2(t, "new-reupload", "original-bytes", 41)
	changed := list(owner, "", 21)
	idx := slices.IndexFunc(changed, func(g views.DuplicateGroup) bool { return g.ID == exact.ID })
	if idx < 0 || changed[idx].Version == exact.Version {
		t.Fatalf("new membership did not renew group: %+v", changed)
	}
	assertDuplicateMembers(t, changed[idx], original.AssetID, reupload.AssetID, fresh.AssetID)
	resolve(owner, exact.Version, "keep_all", jobs.ErrConflict)
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, decision := range []views.DuplicateResolution{"versions", "dismiss"} {
		go func() {
			<-start
			results <- st.ResolveDuplicateGroup(ctx, owner, instance, exact.ID, changed[idx].Version, decision)
		}()
	}
	close(start)
	first, second := <-results, <-results
	if !((first == nil && errors.Is(second, jobs.ErrConflict)) || (second == nil && errors.Is(first, jobs.ErrConflict))) {
		t.Fatalf("competing resolutions = %v, %v", first, second)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE embedding_vectors SET lifecycle = 'invalidated' WHERE asset_id = $1`, withText.AssetID); err != nil {
		t.Fatal(err)
	}
	if visible := list(owner, "", 21); len(visible) != 1 || visible[0].Reason != "similar" {
		t.Fatalf("invalidated vector still groups an image: %+v", visible)
	} else {
		assertDuplicateMembers(t, visible[0], original.AssetID, resized.AssetID)
	}

	if _, err := f.pool.Exec(ctx, `INSERT INTO deletion_intents (asset_id, requested_by) VALUES ($1, 'admin')`, original.AssetID); err != nil {
		t.Fatal(err)
	}
	visible := list(owner, "", 21)
	if len(visible) != 1 || visible[0].Reason != "exact" || visible[0].Version == changed[idx].Version {
		t.Fatalf("deletion not reflected in group visibility and version: %+v", visible)
	}
	assertDuplicateMembers(t, visible[0], reupload.AssetID, fresh.AssetID)
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status, quarantined)
		VALUES ($1, 1, $2, 41, 'changed', true)`, fresh.AssetID, instance); err != nil {
		t.Fatal(err)
	}
	if hidden := list(admin, "", 21); len(hidden) != 0 {
		t.Fatalf("quarantined member still shown to admin: %+v", hidden)
	}
	resolve(owner, visible[0].Version, "keep_all", jobs.ErrNotFound)
}

func assertDuplicateMembers(t *testing.T, group views.DuplicateGroup, ids ...string) {
	t.Helper()
	var got []string
	for _, m := range group.Members {
		if m.Revision != 1 {
			t.Fatalf("member not tied to current revision: %+v", m)
		}
		got = append(got, m.AssetID)
	}
	slices.Sort(ids)
	if !slices.Equal(got, ids) {
		t.Fatalf("members = %v, want %v", got, ids)
	}
}

func storeDuplicateGroupVectors(t *testing.T, f *metadataFixture, original, withText, unrelated jobs.Job) {
	t.Helper()
	ctx := testCtx(t)
	const space = "duplicates-full"
	const profile = "duplicates-profile"
	d := NewVectorStore(f.pool)
	if _, err := NewProfileStore(f.pool).Register(ctx, jobs.Profile{
		ID: profile, Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "visual",
		ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "whole",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateSpace(ctx, vectors.Space{ID: space, Dimension: 4, Metric: vectors.Cosine, Normalization: vectors.NormNone}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.AddMember(ctx, vectors.Member{SpaceID: space, ProfileID: profile, Role: vectors.RoleBoth, Scopes: []vectors.InputScope{vectors.ScopeFull}}); err != nil {
		t.Fatal(err)
	}
	insert := func(j jobs.Job, value string) string {
		t.Helper()
		key := sha256.Sum256([]byte(j.AssetID))
		var id string
		err := f.pool.QueryRow(ctx, `
			INSERT INTO embedding_vectors (space_id, profile_id, dimension, input_scope, input_key,
			    asset_id, asset_revision, source_sha256, embedding, job_id)
			SELECT $1, $2, 4, 'full', $3, asset_id, asset_revision, stored_sha256, $4::vector, $5
			FROM asset_storage WHERE asset_id = $6
			RETURNING id::text`, space, profile, key[:], value, j.ID, j.AssetID).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := insert(original, "[1,0,0,0]")
	second := insert(withText, "[0.95,0.31225,0,0]")
	third := insert(unrelated, "[0,1,0,0]")
	edges := []knowledge.SimilarityEdge{
		{FromAsset: original.AssetID, ToAsset: withText.AssetID, FromEmbedding: first, ToEmbedding: second, Distance: 0.05},
		{FromAsset: withText.AssetID, ToAsset: original.AssetID, FromEmbedding: second, ToEmbedding: first, Distance: 0.05},
		{FromAsset: original.AssetID, ToAsset: unrelated.AssetID, FromEmbedding: first, ToEmbedding: third, Distance: 1, Rank: 1},
	}
	if _, err := NewGraphStore(f.pool).SaveSimilarityGeneration(ctx, knowledge.SimilarityGeneration{
		SpaceID: space, Relation: "similar_visual", Params: map[string]any{"metric": "cosine"}, Edges: edges,
	}); err != nil {
		t.Fatal(err)
	}
}
