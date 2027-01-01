package postgres

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestFormatVector(t *testing.T) {
	got := FormatVector([]float32{1, -0.5, 3e-7, float32(math.Pi)})
	if got != "[1,-0.5,3e-07,3.1415927]" {
		t.Errorf("FormatVector = %q", got)
	}
	if FormatVector(nil) != "[]" {
		t.Error("empty vector")
	}
}

func TestLoadMigrations(t *testing.T) {
	ms, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	wantNames := []string{
		"init",
		"job_steps_immutable",
		"coordinator",
		"api_listing",
		"service_heartbeats",
		"asset_owner",
		"storage_ingestion",
		"post_metadata",
		"staging_principal_quota",
		"plan_branches_failures",
		"content_artifacts_attributes",
		"profiles_vector_spaces",
		"evidence_snapshots",
		"stream_events_routes",
		"runtime_branches_results",
		"upload_security_verdicts",
		"worker_roles",
		"provider_requests",
		"retrieval_semantic_graph",
		"writeback",
		"lifecycle",
		"regions_comparison",
		"comparison_evidence_dropped",
		"upload_batch",
		"budget_native_ledger",
		"budget_runtime",
		"automatic_writeback",
		"snapshot_text_documents",
		"subject_vector_sources",
		"adaptive_retrieval",
		"provider_capacity_wait",
		"content_rating_evidence",
		"reprocess_requests",
		"exact_upload_identity",
		"upload_filename",
		"image_relationships",
		"ai_registry_identity",
		"ai_registry_candidate_release",
		"ai_registry_drafts",
		"ai_registry_credentials",
		"ai_registry_tests",
		"ai_registry_execution_definitions",
		"ai_registry_configuration_head",
		"ai_registry_publication",
		"ai_upload_batch_pins",
		"ai_registry_inference_tests",
		"ai_registry_claim_guard",
		"core_execution_snapshots",
		"core_reprocess_intents",
		"core_native_media_links",
		"analysis_source_digests",
		"budget_operator_and_native_regions",
		"credential_operations",
		"core_search_tasks",
		"credential_op_pepper",
		"review_evidence",
		"duplicate_group_resolutions",
	}
	if len(ms) != len(wantNames) {
		t.Fatalf("embedded migration count = %d, want %d", len(ms), len(wantNames))
	}
	for i, want := range wantNames {
		m := ms[i]
		if m.Version != i+1 || m.Name != want || len(m.Checksum) != 64 {
			t.Errorf("migration %d: version=%d name=%q checksum length=%d; want version=%d name=%q checksum length=64",
				i+1, m.Version, m.Name, len(m.Checksum), i+1, want)
		}
	}
	ok := fstest.MapFS{
		"0002_b.sql": {Data: []byte("SELECT 2")},
		"0001_a.sql": {Data: []byte("SELECT 1")},
	}
	got, err := LoadMigrations(ok)
	if err != nil || len(got) != 2 || got[0].Name != "a" || got[1].Version != 2 {
		t.Fatalf("LoadMigrations = %+v, %v", got, err)
	}
	for name, fsys := range map[string]fstest.MapFS{
		"gap":       {"0001_a.sql": {Data: []byte("x")}, "0003_c.sql": {Data: []byte("x")}},
		"not one":   {"0002_b.sql": {Data: []byte("x")}},
		"bad name":  {"0001_a.sql": {Data: []byte("x")}, "readme.md": {Data: []byte("x")}},
		"duplicate": {"0001_a.sql": {Data: []byte("x")}, "0001_b.sql": {Data: []byte("x")}},
		"empty":     {},
	} {
		if _, err := LoadMigrations(fsys); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPoolConfig(t *testing.T) {
	cfg := config.PostgresConfig{Host: "db", Port: 5432, Database: "d", User: "u", Schema: "public", SSLMode: "disable",
		MaxConns: 7, Password: config.NewSecret("s3cr3t-value")}
	pc, err := PoolConfig(cfg, "booeluo-test")
	if err != nil {
		t.Fatal(err)
	}
	if pc.MaxConns != 7 || pc.ConnConfig.Password != "s3cr3t-value" || pc.ConnConfig.Host != "db" ||
		pc.ConnConfig.RuntimeParams["application_name"] != "booeluo-test" || pc.ConnConfig.RuntimeParams["timezone"] != "UTC" {
		t.Errorf("pool config = %+v", pc)
	}
	if strings.Contains(pc.ConnString(), "s3cr3t-value") {
		t.Error("connection string contains the password")
	}
	if got := pc.ConnConfig.RuntimeParams["search_path"]; got != "public" {
		t.Errorf("default search_path = %q", got)
	}
	cfg.MaxConns = 0
	if _, err := PoolConfig(cfg, ""); err == nil {
		t.Error("unbounded pool accepted")
	}
}

func TestPoolConfigSchema(t *testing.T) {
	cfg := config.PostgresConfig{Host: "db", Port: 5432, Database: "d", User: "u", Schema: "booeluo_staging",
		SSLMode: "disable", MaxConns: 2, Password: config.NewSecret("pw")}
	pc, err := PoolConfig(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := pc.ConnConfig.RuntimeParams["search_path"]; got != `"booeluo_staging", public` {
		t.Errorf("search_path = %q", got)
	}
	// PoolConfig re-validates: an unvalidated or empty schema never
	// reaches the connection parameters.
	for _, s := range []string{"", "Upper", `x", pg_catalog, "y`, "pg_catalog", "information_schema", "a,b", "a b"} {
		cfg.Schema = s
		if pc, err := PoolConfig(cfg, ""); err == nil {
			t.Errorf("schema %q accepted: search_path %q", s, pc.ConnConfig.RuntimeParams["search_path"])
		}
	}
}

func TestSearchPath(t *testing.T) {
	for in, want := range map[string]string{
		"public":  "public",
		"env_a":   `"env_a", public`,
		"_x9":     `"_x9", public`,
		"select":  `"select", public`, // reserved words are quoted, so they work
		"pgx_env": `"pgx_env", public`,
	} {
		got, err := SearchPath(in)
		if err != nil || got != want {
			t.Errorf("SearchPath(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := SearchPath(`a"b`); err == nil {
		t.Error("quote accepted")
	}
}

func TestMapErr(t *testing.T) {
	pg := func(code, constraint string) error {
		return fmt.Errorf("postgres: op: %w", &pgconn.PgError{Code: code, ConstraintName: constraint, Message: "m"})
	}
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"deadlock", pg("40P01", ""), jobs.ErrRetryable},
		{"serialization", pg("40001", ""), jobs.ErrRetryable},
		{"unique", pg("23505", "jobs_principal_scope_idempotency_key_key"), jobs.ErrConflict},
		{"immutable trigger", pg("23000", ""), jobs.ErrConflict},
		{"fk missing asset", pg("23503", "jobs_asset_id_asset_revision_fkey"), jobs.ErrNotFound},
		{"fk missing profile", pg("23503", "job_steps_profile_id_fkey"), jobs.ErrNotFound},
		{"fk missing job", pg("23503", "outbox_job_id_fkey"), jobs.ErrNotFound},
		{"fk profile dimension", pg("23503", "embeddings_profile_id_dimension_fkey"), jobs.ErrInvalidVector},
		{"fk unknown", pg("23503", "something_else_fkey"), jobs.ErrInvalidArgument},
		{"check", pg("23514", "x_check"), jobs.ErrInvalidArgument},
		{"invalid text", pg("22P02", ""), jobs.ErrInvalidArgument},
		{"encoding", pg("22021", ""), jobs.ErrInvalidArgument},
	}
	for _, tc := range tests {
		got := mapErr(tc.err)
		if !errors.Is(got, tc.want) {
			t.Errorf("%s: mapErr = %v, want %v", tc.name, got, tc.want)
		}
		for _, other := range []error{jobs.ErrRetryable, jobs.ErrConflict, jobs.ErrNotFound, jobs.ErrInvalidVector, jobs.ErrInvalidArgument} {
			if other != tc.want && errors.Is(got, other) {
				t.Errorf("%s: also matches %v", tc.name, other)
			}
		}
		// Idempotent: mapping a mapped error changes nothing.
		if again := mapErr(got); again.Error() != got.Error() {
			t.Errorf("%s: not idempotent: %v", tc.name, again)
		}
	}
	if mapErr(nil) != nil {
		t.Error("nil not preserved")
	}
	plain := errors.New("plain")
	if mapErr(plain) != plain {
		t.Error("non-PostgreSQL error changed")
	}
	domain := fmt.Errorf("%w: x", jobs.ErrFenced)
	if mapErr(domain) != domain {
		t.Error("domain error changed")
	}
	if mapErr(pg("57014", "")).Error() != pg("57014", "").Error() {
		t.Error("unknown SQLSTATE changed")
	}
}

func TestMapVectorErr(t *testing.T) {
	for _, code := range []string{"22P02", "22003"} {
		err := mapVectorErr(fmt.Errorf("write: %w", &pgconn.PgError{Code: code}))
		if !errors.Is(err, jobs.ErrInvalidVector) {
			t.Errorf("%s: %v", code, err)
		}
	}
	if err := mapVectorErr(&pgconn.PgError{Code: "40P01"}); !errors.Is(err, jobs.ErrRetryable) {
		t.Errorf("deadlock: %v", err)
	}
	if err := mapVectorErr(&pgconn.PgError{Code: "23503", ConstraintName: "embeddings_profile_id_dimension_fkey"}); !errors.Is(err, jobs.ErrInvalidVector) {
		t.Errorf("dimension fk: %v", err)
	}
}

// The coordinator configuration bounds cannot exceed what the scheduler
// primitives accept.
func TestCoordinatorBatchBounds(t *testing.T) {
	if config.MaxCoordinatorBatchSize > MaxScheduleBatch || config.MaxCoordinatorBatchSize > MaxReclaimBatch {
		t.Fatalf("config batch bound %d exceeds scheduler limits %d/%d", config.MaxCoordinatorBatchSize, MaxScheduleBatch, MaxReclaimBatch)
	}
}

// The API configuration bounds are this adapter's read limits (the config
// package must not import the adapter).
func TestAPIBoundsMatchAdapter(t *testing.T) {
	if config.MaxAPIPageSize != MaxJobPage {
		t.Errorf("config.MaxAPIPageSize %d != MaxJobPage %d", config.MaxAPIPageSize, MaxJobPage)
	}
	if config.MaxAPISSEBatchSize != MaxEventPage {
		t.Errorf("config.MaxAPISSEBatchSize %d != MaxEventPage %d", config.MaxAPISSEBatchSize, MaxEventPage)
	}
}
