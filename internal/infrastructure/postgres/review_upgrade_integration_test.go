package postgres

import "testing"

func TestIntegrationReviewEvidenceUpgrade(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	ms, err := Migrations()
	if err != nil || len(ms) < 56 {
		t.Fatalf("migrations = %d, %v", len(ms), err)
	}
	old := testMigrator(t, pool, ms[:55])
	if _, err := old.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO review_items (kind, subject_key, payload, state, decided_by, decided_at)
		VALUES ('entity_link', decode(repeat('aa', 32), 'hex'), '{"source":"original"}', 'open', NULL, NULL),
		       ('entity_link', decode(repeat('bb', 32), 'hex'), '{}', 'rejected', 'operator', now())`)
	if err != nil {
		t.Fatal(err)
	}
	current := testMigrator(t, pool, ms)
	if applied, err := current.Apply(ctx); err != nil || len(applied) != len(ms)-55 {
		t.Fatalf("upgrade = %v, %v", applied, err)
	}
	wantErr(t, old.Verify(ctx), ErrSchemaIncompatible)
	var unchanged int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM review_items WHERE evidence_version = 1 AND
		((state = 'open' AND payload->>'source' = 'original') OR (state = 'rejected' AND decided_by = 'operator'))`).Scan(&unchanged); err != nil || unchanged != 2 {
		t.Fatalf("preserved %d items, err=%v", unchanged, err)
	}
	for _, query := range []string{
		`UPDATE review_items SET payload = '{}' WHERE state = 'open'`,
		`UPDATE review_items SET evidence_version = 2 WHERE state = 'rejected'`,
	} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("unversioned or decided evidence changed")
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE review_items SET payload = '{}', evidence_version = 2 WHERE state = 'open'`); err != nil {
		t.Fatal(err)
	}
}
