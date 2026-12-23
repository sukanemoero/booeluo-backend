// Package wbtest provides PostgreSQL fixtures for the writeback and
// lifecycle integration tests: a private schema per test with the embedded
// migrations plus the pending S5 migrations (0100_writeback,
// 0101_lifecycle) applied, and seeders for stored revisions, snapshots,
// classifications and observations. Test-only: never imported by
// production code.
package wbtest

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// Ctx returns a bounded test context.
func Ctx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// Pool returns a pool on a fresh schema (dropped at cleanup) with all
// migrations applied. Skips without BOOELUO_TEST_POSTGRES_DSN.
func Pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	ctx := Ctx(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "wb_" + hex.EncodeToString(b[:])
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
	pc.MaxConns = 8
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

// Asset is a seeded stored revision.
type Asset struct {
	ID         string
	Revision   int
	Generation int64
	SHA256     [32]byte
	MD5        string
	Instance   string
	PostID     int64
}

// SeedAsset creates an active asset with one stored revision bound to
// (instance, postID). content is the stored bytes (SHA-256 and MD5 are
// computed from it; random bytes when nil).
func SeedAsset(t *testing.T, ctx context.Context, pool *pgxpool.Pool, instance string, postID int64, content []byte) Asset {
	t.Helper()
	if content == nil {
		content = make([]byte, 32)
		_, _ = rand.Read(content)
	}
	a := Asset{Revision: 1, SHA256: sha256.Sum256(content), Instance: instance, PostID: postID}
	m := md5.Sum(content)
	a.MD5 = hex.EncodeToString(m[:])
	var key [8]byte
	_, _ = rand.Read(key[:])
	if err := pool.QueryRow(ctx, `INSERT INTO assets (source_type, source_key, owner_principal) VALUES ('staged_mock', $1, 'client')
		RETURNING id::text, generation`, hex.EncodeToString(key[:])).Scan(&a.ID, &a.Generation); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql[:40], err)
		}
	}
	exec(`INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref) VALUES ($1, 1, $2, $3, $4)`,
		a.ID, a.SHA256[:], len(content), "staged/"+a.ID)
	exec(`INSERT INTO booru_instances (id, kind) VALUES ($1, 'moebooru') ON CONFLICT DO NOTHING`, instance)
	var post string
	if err := pool.QueryRow(ctx, `INSERT INTO booru_posts (booru_instance_id, external_post_id) VALUES ($1, $2)
		ON CONFLICT (booru_instance_id, external_post_id) DO UPDATE SET external_post_id = EXCLUDED.external_post_id
		RETURNING id::text`, instance, postID).Scan(&post); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO asset_storage (asset_id, asset_revision, booru_instance_id, state, booru_post_id, upload_sha256,
			upload_size, media_type, stored_sha256, stored_size, booru_md5, transformed, provenance, verified_at)
		VALUES ($1, 1, $2, 'stored', $3, $4, $5, 'image/png', $4, $5, $6, false, 'created', now())`,
		a.ID, instance, post, a.SHA256[:], len(content), a.MD5)
	return a
}

// SeedSnapshot adds a semantic snapshot (next version) with content JSON.
func SeedSnapshot(t *testing.T, ctx context.Context, pool *pgxpool.Pool, a Asset, content string) string {
	t.Helper()
	var digest [32]byte
	_, _ = rand.Read(digest[:])
	var id string
	err := pool.QueryRow(ctx, `
		WITH prev AS (SELECT id, snapshot_version FROM semantic_snapshots WHERE asset_id = $1::uuid AND asset_revision = $2
		              ORDER BY snapshot_version DESC LIMIT 1)
		INSERT INTO semantic_snapshots (asset_id, asset_revision, source_sha256, snapshot_version, policy_version,
			input_digest, content, previous_snapshot_id)
		VALUES ($1::uuid, $2, $3, coalesce((SELECT snapshot_version FROM prev), 0) + 1, 'fusion.v1', $4, $5::jsonb,
			(SELECT id FROM prev))
		RETURNING id::text`, a.ID, a.Revision, a.SHA256[:], digest[:], content).Scan(&id)
	if err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}
	return id
}

// SeedClassification adds a measurement and a classification with
// technical tags.
func SeedClassification(t *testing.T, ctx context.Context, pool *pgxpool.Pool, a Asset, tags []string) {
	t.Helper()
	var mid string
	if err := pool.QueryRow(ctx, `INSERT INTO image_measurements (asset_id, asset_revision, source_sha256, algorithm_version,
			exif_orientation, oriented_width, oriented_height, aspect_num, aspect_den, aspect_ratio, orientation, alpha_mode,
			opaque_fraction, color_assumption, luma_mean, luma_median, luma_p05, luma_p95, luma_stddev)
		VALUES ($1::uuid, $2, $3, 'm1', 1, 8, 8, 1, 1, 1, 'square', 'opaque', 1, 'srgb', 0.1, 0.1, 0.05, 0.2, 0.05)
		RETURNING id::text`, a.ID, a.Revision, a.SHA256[:]).Scan(&mid); err != nil {
		t.Fatalf("seed measurement: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO image_classifications (measurement_id, policy_version, brightness_class,
		orientation_class, technical_tags) VALUES ($1::uuid, 'c1', 'dark', 'square', $2)`, mid, tags); err != nil {
		t.Fatalf("seed classification: %v", err)
	}
}

// SeedObservation adds an active observation.
func SeedObservation(t *testing.T, ctx context.Context, pool *pgxpool.Pool, a Asset) string {
	t.Helper()
	var id string
	if err := pool.QueryRow(ctx, `INSERT INTO observations (asset_id, asset_revision, source_sha256, kind, source_kind,
		source_ref, value) VALUES ($1::uuid, $2, $3, 'tag', 'model', 'mock-tagger', '{"tag":"x"}') RETURNING id::text`,
		a.ID, a.Revision, a.SHA256[:]).Scan(&id); err != nil {
		t.Fatalf("seed observation: %v", err)
	}
	return id
}
