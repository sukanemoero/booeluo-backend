package knowledgesvc_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// TestQuarantinedAssetIsExcludedFromReadPaths: once the integrity
// watchdog quarantines an asset (asset_integrity.quarantined, S5), search,
// image-origin ("similar") search, stored candidate sets, asset detail
// (observations/snapshot), graph neighborhoods, region and comparison
// reads and the external-transfer check all exclude or deny it, for owners
// and administrators alike.
func TestQuarantinedAssetIsExcludedFromReadPaths(t *testing.T) {
	e := newEnv(t)
	a1, a2 := e.seedAsset("client"), e.seedAsset("client")
	e.vector("s4", "emb-both", a1, vectors.ScopeFull, "", 1, 0, 0, 0)
	e.vector("s4", "emb-both", a2, vectors.ScopeFull, "", 0.9, 0.2, 0, 0)
	transfers := postgres.NewTransferStore(e.pool)
	if _, _, err := transfers.Approve(e.ctx, client, a1.AssetID, "test"); err != nil {
		t.Fatal(err)
	}
	text := knowledge.TextSearch{Space: knowledge.SpaceRef{SpaceID: "s4", QueryProfileID: "emb-query"}, Text: "cat", TopK: 10}
	before, err := e.facade.SearchText(e.ctx, client, text)
	if err != nil || !slices.Equal(assets(before.Set), []string{a1.AssetID, a2.AssetID}) {
		t.Fatalf("before: %v %v", assets(before.Set), err)
	}
	if _, err := e.facade.Semantic.Observations(e.ctx, client, a1.AssetID, 0, 10); err != nil {
		t.Fatalf("detail before: %v", err)
	}
	if ok, err := transfers.ExternalTransferApproved(e.ctx, a1.AssetID); err != nil || !ok {
		t.Fatalf("approved before: %v %v", ok, err)
	}
	if _, _, err := e.facade.BuildSimilarity(e.ctx, "s4", 2); err != nil {
		t.Fatal(err)
	}
	n1, _ := e.sem.ImageNode(e.ctx, a1.AssetID)
	n2, _ := e.sem.ImageNode(e.ctx, a2.AssetID)

	// The watchdog adopts "changed": the revision is quarantined.
	if _, err := e.pool.Exec(e.ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status, quarantined)
		VALUES ($1, 1, 'test', 999999, 'changed', true)`, a1.AssetID); err != nil {
		t.Fatal(err)
	}

	for _, v := range []knowledge.Viewer{client, admin} {
		res, err := e.facade.SearchText(e.ctx, v, text)
		if err != nil || slices.Contains(assets(res.Set), a1.AssetID) || !slices.Contains(assets(res.Set), a2.AssetID) {
			t.Fatalf("%s search after quarantine: %v %v", v.Principal, assets(res.Set), err)
		}
		if _, err := e.facade.SearchImage(e.ctx, v, knowledge.ImageSearch{SpaceID: "s4", AssetID: a1.AssetID}); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s similar from a quarantined origin: %v", v.Principal, err)
		}
		sim, err := e.facade.SearchImage(e.ctx, v, knowledge.ImageSearch{SpaceID: "s4", AssetID: a2.AssetID, TopK: 5})
		if err != nil || slices.Contains(assets(sim.Set), a1.AssetID) {
			t.Fatalf("%s similar lists a quarantined asset: %v %v", v.Principal, assets(sim.Set), err)
		}
		if _, err := e.facade.Semantic.Observations(e.ctx, v, a1.AssetID, 0, 10); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s detail of a quarantined asset: %v", v.Principal, err)
		}
		if _, err := e.facade.CurrentSnapshot(e.ctx, v, a1.AssetID, 0); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s snapshot of a quarantined asset: %v", v.Principal, err)
		}
		// A set stored before the quarantine hides the candidate now.
		set, hidden, err := e.facade.CandidateSet(e.ctx, v, before.Set.ID)
		if err != nil || hidden != 1 || slices.Contains(assets(set), a1.AssetID) {
			t.Fatalf("%s stored set: %v hidden=%d %v", v.Principal, assets(set), hidden, err)
		}
		if _, err := e.facade.Neighborhood(e.ctx, v, knowledge.NeighborhoodQuery{NodeID: n1, Hops: 1, MaxNodes: 10, MaxEdges: 10}); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s neighborhood of a quarantined image: %v", v.Principal, err)
		}
		sg, err := e.facade.Neighborhood(e.ctx, v, knowledge.NeighborhoodQuery{NodeID: n2, Hops: 1, MaxNodes: 10, MaxEdges: 10})
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range sg.Nodes {
			if n.ID == n1 {
				t.Fatalf("%s neighborhood shows a quarantined image", v.Principal)
			}
		}
		if _, err := postgres.NewRegionStore(e.pool).RegionSets(e.ctx, v, a1.AssetID, 0, 5); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s regions of a quarantined asset: %v", v.Principal, err)
		}
		if _, _, err := postgres.NewComparisonStore(e.pool).Runs(e.ctx, v, a1.AssetID, 5); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s comparisons of a quarantined asset: %v", v.Principal, err)
		}
	}
	// Provider steps refuse to send a quarantined asset even when approved.
	if ok, err := transfers.ExternalTransferApproved(e.ctx, a1.AssetID); err != nil || ok {
		t.Fatalf("transfer of a quarantined asset: %v %v", ok, err)
	}
	if ok, err := transfers.ExternalTransferApproved(e.ctx, a2.AssetID); err != nil || ok {
		t.Fatalf("unapproved asset: %v %v", ok, err)
	}
}
