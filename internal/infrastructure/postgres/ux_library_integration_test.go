package postgres

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

func TestIntegrationUXJobAttentionGroupsAcrossPages(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	fail := func(asset jobs.Asset, principal, key string, failure jobs.Failure) {
		t.Helper()
		req := f.newJobRequest(key, 1)
		req.AssetID, req.AssetRevision, req.Principal = asset.ID, asset.Revision, principal
		j, _, err := f.jobs.Create(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		steps, err := f.jobs.Steps(ctx, j.ID)
		if err != nil || len(steps) != 1 {
			t.Fatalf("steps: %+v, %v", steps, err)
		}
		lease := f.claim(t, f.queue(t, steps[0].ID), "attention-fixture", time.Minute)
		if _, err := f.steps.Fail(ctx, lease, failure, 0); err != nil {
			t.Fatal(err)
		}
	}
	ambiguous := jobs.Failure{Category: jobs.CategoryPermanent, Class: jobs.ClassAmbiguousExternalMutation, Code: "outcome_uncertain"}
	for i := range 5 {
		fail(f.asset, "dev", fmt.Sprintf("attention-%d", i), ambiguous)
	}
	other, _, err := f.assets.Register(ctx, content("images/other.png", "other"))
	if err != nil {
		t.Fatal(err)
	}
	fail(other, "dev", "approval", jobs.Failure{
		Category: jobs.CategoryPermanent, Class: jobs.ClassBlockedAuthPaymentConfig, Code: "transfer_not_approved",
	})
	fail(f.asset, "someone-else", "invisible", jobs.Failure{Category: jobs.CategoryTransient, Code: "timeout"})

	q := jobs.AttentionQuery{Principal: "dev", Limit: 1}
	page, total, err := f.jobs.JobAttention(ctx, q)
	if err != nil || total != 2 || len(page) != 2 {
		t.Fatalf("first page plus lookahead: %+v, total=%d, err=%v", page, total, err)
	}
	group := page[slices.IndexFunc(page, func(i jobs.AttentionImage) bool { return i.AssetID == f.asset.ID })]
	if group.JobCount != 5 || !slices.Equal(group.Reasons, []jobs.AttentionReason{jobs.AttentionUncertain}) || group.PostID != nil {
		t.Fatalf("uncertain image: %+v", group)
	}
	// A native owner must not receive legacy rows, even if the owner
	// string happens to match and no Core source was authorized.
	native := q
	native.Native = true
	if got, count, err := f.jobs.JobAttention(ctx, native); err != nil || count != 0 || len(got) != 0 {
		t.Fatalf("legacy jobs in native view: %+v, total=%d, err=%v", got, count, err)
	}
	q.AfterAssetID, q.AfterRevision = page[0].AssetID, page[0].Revision
	second, total, err := f.jobs.JobAttention(ctx, q)
	if err != nil || total != 2 || len(second) != 1 || second[0].AssetID != page[1].AssetID {
		t.Fatalf("second page: %+v, total=%d, err=%v", second, total, err)
	}
	q.AfterAssetID, q.AfterRevision = second[0].AssetID, second[0].Revision
	last, total, err := f.jobs.JobAttention(ctx, q)
	if err != nil || total != 2 || len(last) != 0 {
		t.Fatalf("end of listing: %+v, total=%d, err=%v", last, total, err)
	}
	q.AfterAssetID, q.AfterRevision, q.Reason = "", 0, jobs.AttentionUncertain
	page, total, err = f.jobs.JobAttention(ctx, q)
	if err != nil || total != 1 || len(page) != 1 || page[0].JobCount != 5 {
		t.Fatalf("reason filter: %+v, total=%d, err=%v", page, total, err)
	}
	q.Principal = "someone-else"
	page, total, err = f.jobs.JobAttention(ctx, q)
	if err != nil || total != 0 || len(page) != 0 {
		t.Fatalf("foreign evidence disclosed: %+v, total=%d, err=%v", page, total, err)
	}
}

func TestIntegrationUXJobAttentionAmbiguousStorage(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, step, in := f.upload(t, "attention-unresolved", "upload-data")
	l := f.lease(t, step)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "booru_uncertain"}); err != nil {
		t.Fatal(err)
	}
	q := jobs.AttentionQuery{Principal: "client", Limit: 20, LegacyInstance: string(testInstance)}
	got, total, err := f.jobs.JobAttention(ctx, q)
	if err != nil || total != 1 || len(got) != 1 || got[0].AssetID != j.AssetID ||
		!slices.Equal(got[0].Reasons, []jobs.AttentionReason{jobs.AttentionUncertain}) || got[0].PostID != nil {
		t.Fatalf("unconfirmed send: %+v, total=%d, err=%v", got, total, err)
	}
}

func TestIntegrationUXCharactersUseVisibleConfirmedEvidence(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	g := NewGraphStore(f.pool)
	first, _ := f.storeInput(t, "characters-first", "first", "first", 201)
	second, _ := f.storeInput(t, "characters-second", "second", "second", 202)
	image := func(asset string) string {
		t.Helper()
		id, err := imageNode(ctx, f.pool, asset)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	firstImage, secondImage := image(first.AssetID), image(second.AssetID)
	insertNode := func(typ, name, state string) string {
		t.Helper()
		var id string
		if err := f.pool.QueryRow(ctx, `INSERT INTO graph_nodes (node_type, display_name, status, origin)
			VALUES ($1, $2, $3, 'human') RETURNING id::text`, typ, name, state).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	aki1 := insertNode("character", "Aki", "confirmed")
	aki2 := insertNode("character", "Aki", "confirmed")
	peer := insertNode("character", "Yuki", "confirmed")
	candidate := insertNode("character", "Candidate", "candidate")
	work1 := insertNode("work", "First Series", "confirmed")
	work2 := insertNode("work", "Second Series", "confirmed")
	edge := func(from, to, rel, state string) string {
		t.Helper()
		var id string
		if err := f.pool.QueryRow(ctx, `INSERT INTO graph_edges (from_node, to_node, relation, origin, status, created_by)
			VALUES ($1, $2, $3, 'human', $4, 'client') RETURNING id::text`, from, to, rel, state).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	edge(firstImage, aki1, "depicts", "active")
	edge(secondImage, aki1, "depicts", "active")
	edge(secondImage, aki2, "depicts", "active")
	edge(firstImage, work1, "appears_in", "active")
	edge(secondImage, work2, "appears_in", "active")
	edge(secondImage, peer, "depicts", "candidate")
	edge(firstImage, candidate, "depicts", "active")
	peerEdge := edge(firstImage, peer, "depicts", "active")
	if _, err := f.pool.Exec(ctx, `INSERT INTO entity_aliases (node_id,namespace,alias,source_kind)
		VALUES ($1,'work:first','アキ','human'), ($1,'work:first','Unverified alias','model')`, aki1); err != nil {
		t.Fatal(err)
	}

	v := knowledge.Viewer{Principal: "client"}
	q := knowledge.CharacterQuery{Limit: 1, LegacyInstance: string(testInstance), Search: "aki"}
	items, err := g.Characters(ctx, v, q)
	if err != nil || len(items) != 2 {
		t.Fatalf("same name and lookahead: %+v, %v", items, err)
	}
	for _, c := range items {
		switch c.ID {
		case aki1:
			if !slices.Equal(c.Works, []string{"First Series", "Second Series"}) ||
				!slices.Equal(c.Aliases, []string{"アキ"}) {
				t.Fatalf("first character evidence: %+v", c)
			}
		case aki2:
			if !slices.Equal(c.Works, []string{"Second Series"}) {
				t.Fatalf("second character evidence: %+v", c)
			}
		default:
			t.Fatalf("unexpected match: %+v", c)
		}
	}
	q.After = items[0].ID
	next, err := g.Characters(ctx, v, q)
	if err != nil || len(next) != 1 || next[0].ID != items[1].ID {
		t.Fatalf("character second page: %+v, %v", next, err)
	}
	q.ID, q.With, q.After = aki1, peer, ""
	_, related, images, err := g.CharacterDetail(ctx, v, q)
	if err != nil || len(related) != 1 || related[0].ID != peer || len(images) != 1 || images[0].AssetID != first.AssetID {
		t.Fatalf("co-occurrence: related=%+v images=%+v err=%v", related, images, err)
	}
	_, _, _, err = g.CharacterDetail(ctx, knowledge.Viewer{Principal: "other"}, q)
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("foreign graph result: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE graph_edges SET status = 'rejected' WHERE id = $1`, peerEdge); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := g.CharacterDetail(ctx, v, q); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("revoked relationship remained visible: %v", err)
	}
	q.With = ""
	_, related, images, err = g.CharacterDetail(ctx, v, q)
	if err != nil || len(related) != 1 || related[0].ID != aki2 || len(images) != 2 {
		t.Fatalf("corrected character: related=%+v images=%+v err=%v", related, images, err)
	}
}
