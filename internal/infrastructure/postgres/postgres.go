// Package postgres is the PostgreSQL adapter for the processing domain: pool
// construction, transactions, versioned schema migrations and the durable
// primitives (assets, profiles, jobs, steps, events, outbox, embeddings)
// that roles compose.
//
// Consistency rules used by every mutating primitive:
//   - Leases, due times and event times use database time (clock_timestamp()),
//     never host clocks.
//   - Transactions that touch a job's steps lock the job row first
//     (SELECT ... FOR UPDATE), then the step row. This fixed order avoids
//     deadlocks and serializes state changes per job, so cancellation,
//     completion, reclaim and event cursors cannot interleave.
//   - Transactions that lock an asset lock the assets row before its
//     asset_revisions row (InvalidateRevision, JobStore.Create,
//     CompleteEmbedding). Transactions that lock a job, its steps and its
//     asset do so in that order (job, step, asset).
//   - The Coordinator's batch primitives (SchedulerStore) lock each job with
//     FOR UPDATE SKIP LOCKED and re-check conditions under the lock, so
//     concurrent coordinators never duplicate a transition.
//   - PostgreSQL errors are mapped to domain errors (mapErr); deadlocks and
//     serialization failures become jobs.ErrRetryable.
//   - Conditional updates on owner, fencing token, lease expiry and dispatch
//     generation make stale attempts fail without changing anything.
package postgres

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// PoolConfig builds a bounded pgx pool configuration from validated
// configuration. The password is set on the parsed config directly, so it
// never appears in a connection string or error message.
//
// TLS material (cfg.TLS, resolved by config.Load): when every present part
// came from its file setting, the paths are handed to pgx (libpq
// semantics; pgx reloads the client certificate on each connection, so a
// rotated file is picked up). Otherwise (inline PEM or a TLS directory)
// the tls.Config is built here from the PEM content with the same sslmode
// semantics (see tlsConfigFor).
func PoolConfig(cfg config.PostgresConfig, applicationName string) (*pgxpool.Config, error) {
	if cfg.MaxConns < config.MinPostgresMaxConns || cfg.MaxConns > config.MaxPostgresMaxConns {
		return nil, fmt.Errorf("postgres: max_conns %d out of range", cfg.MaxConns)
	}
	u := url.URL{
		Scheme: "postgres",
		User:   url.User(cfg.User),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.Database,
	}
	q := url.Values{"sslmode": {cfg.SSLMode}}
	m := cfg.TLS
	filesOnly := m.FilesOnly()
	if filesOnly {
		for k, v := range map[string]string{"sslrootcert": m.CAFile, "sslcert": m.CertFile, "sslkey": m.KeyFile} {
			if v != "" {
				q.Set(k, v)
			}
		}
	}
	u.RawQuery = q.Encode()
	pc, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("postgres: invalid connection settings: %w", err)
	}
	if !m.Empty() && !filesOnly {
		if err := applyTLS(&pc.ConnConfig.Config, cfg.SSLMode, cfg.Host, m); err != nil {
			return nil, err
		}
	}
	requireTLS12(&pc.ConnConfig.Config)
	pc.ConnConfig.Password = cfg.Password.Reveal()
	pc.MaxConns = int32(cfg.MaxConns)
	pc.MinConns = 0
	if applicationName != "" {
		pc.ConnConfig.RuntimeParams["application_name"] = applicationName
	}
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	sp, err := SearchPath(cfg.Schema)
	if err != nil {
		return nil, err
	}
	pc.ConnConfig.RuntimeParams["search_path"] = sp
	return pc, nil
}

// minTLSVersion is the lowest TLS version offered to PostgreSQL, as for
// NATS and the API listener.
const minTLSVersion = tls.VersionTLS12

// requireTLS12 raises the minimum TLS version of every TLS configuration
// of cc (the primary and the allow/prefer fallbacks), including those pgx
// derived from sslmode and file paths, to minTLSVersion. Go's client
// default is already TLS 1.2; this keeps it explicit.
func requireTLS12(cc *pgconn.Config) {
	if cc.TLSConfig != nil && cc.TLSConfig.MinVersion < minTLSVersion {
		cc.TLSConfig.MinVersion = minTLSVersion
	}
	for _, fb := range cc.Fallbacks {
		if fb.TLSConfig != nil && fb.TLSConfig.MinVersion < minTLSVersion {
			fb.TLSConfig.MinVersion = minTLSVersion
		}
	}
}

// applyTLS replaces the TLS configurations pgx derived from sslmode (the
// primary and the fallbacks of allow/prefer) with ones built from m.
func applyTLS(cc *pgconn.Config, sslmode, host string, m config.TLSMaterial) error {
	if cc.TLSConfig != nil {
		tc, err := tlsConfigFor(sslmode, host, m)
		if err != nil {
			return err
		}
		cc.TLSConfig = tc
	}
	for _, fb := range cc.Fallbacks {
		if fb.TLSConfig != nil {
			tc, err := tlsConfigFor(sslmode, host, m)
			if err != nil {
				return err
			}
			fb.TLSConfig = tc
		}
	}
	return nil
}

// tlsConfigFor builds a client tls.Config from PEM material with libpq's
// sslmode semantics (https://www.postgresql.org/docs/current/libpq-ssl.html),
// as pgx applies them to file paths:
//
//   - allow, prefer: encrypt without verifying the server;
//   - require: without a CA, encrypt without verification; with a CA, as
//     verify-ca (libpq: "if a root CA file exists, the behavior of
//     sslmode=require will be the same as that of verify-ca");
//   - verify-ca: verify the chain against the CA (system roots without
//     one), not the host name;
//   - verify-full: verify the chain and that the certificate matches the
//     host (ServerName).
//
// The client certificate is attached when present. SNI carries the host
// name unless it is an IP address. TLS 1.2 is the minimum version. Errors
// never include key material.
func tlsConfigFor(sslmode, host string, m config.TLSMaterial) (*tls.Config, error) {
	pool, err := m.CertPool()
	if err != nil {
		return nil, fmt.Errorf("postgres: sslrootcert: %w", err)
	}
	tc := &tls.Config{MinVersion: minTLSVersion}
	if cert, ok, err := m.KeyPair(); err != nil {
		return nil, fmt.Errorf("postgres: client certificate: %w", err)
	} else if ok {
		tc.Certificates = []tls.Certificate{cert}
	}
	if net.ParseIP(host) == nil {
		tc.ServerName = host
	}
	switch sslmode {
	case "allow", "prefer":
		tc.InsecureSkipVerify = true
	case "require":
		if pool == nil {
			tc.InsecureSkipVerify = true
			break
		}
		verifyChainOnly(tc, pool)
	case "verify-ca":
		verifyChainOnly(tc, pool)
	case "verify-full":
		tc.RootCAs = pool
		tc.ServerName = host
	default:
		return nil, fmt.Errorf("postgres: sslmode %q does not use TLS", sslmode)
	}
	return tc, nil
}

// verifyChainOnly verifies the server's certificate chain against roots
// (system roots when nil) without checking the host name (libpq
// verify-ca). crypto/tls cannot do this natively, so the default
// verification is disabled and replaced by VerifyPeerCertificate.
func verifyChainOnly(tc *tls.Config, roots *x509.CertPool) {
	tc.InsecureSkipVerify = true
	tc.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("postgres: server sent no certificate")
		}
		certs := make([]*x509.Certificate, len(rawCerts))
		for i, raw := range rawCerts {
			c, err := x509.ParseCertificate(raw)
			if err != nil {
				return fmt.Errorf("postgres: parse server certificate: %w", err)
			}
			certs[i] = c
		}
		opts := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool()}
		for _, c := range certs[1:] {
			opts.Intermediates.AddCert(c)
		}
		_, err := certs[0].Verify(opts)
		return err
	}
}

// SearchPath returns the search_path of a connection to the processing
// schema: the quoted schema followed by public, where the pgvector
// extension lives ("public" alone for the default schema). The schema is
// validated again (config.ValidPostgresSchema) and quoted with pgx's
// identifier sanitizer, so the value can never carry SQL or a second list
// element.
func SearchPath(schema string) (string, error) {
	if err := config.ValidPostgresSchema(schema); err != nil {
		return "", fmt.Errorf("postgres: schema: %w", err)
	}
	if schema == config.DefaultPostgresSchema {
		return "public", nil
	}
	return pgx.Identifier{schema}.Sanitize() + ", public", nil
}

// Connect opens a pool and verifies connectivity with a ping.
func Connect(ctx context.Context, pc *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return pool, nil
}

// TxBeginner starts transactions; *pgxpool.Pool implements it.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// WithTx runs fn in a transaction. It commits when fn returns nil and rolls
// back when fn returns an error or panics (the panic is re-raised).
func WithTx(ctx context.Context, db TxBeginner, fn func(pgx.Tx) error) (err error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: begin: %w", err)
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		// The server may or may not have committed (e.g. the connection
		// broke after COMMIT was sent).
		return fmt.Errorf("postgres: commit: %w: %w", jobs.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

// PostgreSQL error codes inspected by this package.
const (
	pgUniqueViolation           = "23505"
	pgForeignKeyViolation       = "23503"
	pgCheckViolation            = "23514"
	pgIntegrityViolation        = "23000"
	pgInvalidTextRepresentation = "22P02"
	pgNumericValueOutOfRange    = "22003"
	pgCharacterNotInRepertoire  = "22021"
	pgSerializationFailure      = "40001"
	pgDeadlockDetected          = "40P01"
)

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func pgConstraint(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.ConstraintName
	}
	return ""
}

// foreignKeyErrors maps the schema's foreign key constraints (names
// generated by PostgreSQL from 0001_init) to the domain error an insert or
// update violating them means. The adapter never deletes referenced rows, so
// a violation always means the referenced row is missing, except for the
// embeddings (profile_id, dimension) key, whose violation means the vector
// dimension does not match the profile. An integration test checks that
// every name exists in the migrated schema.
var foreignKeyErrors = map[string]error{
	"core_search_tasks_snapshot_job_id_fkey":               jobs.ErrNotFound,
	"core_native_media_links_asset_id_asset_revision_fkey": jobs.ErrNotFound,
	"analysis_source_legacy_fkey":                          jobs.ErrNotFound,
	"analysis_source_native_link_fkey":                     jobs.ErrNotFound,
	"analysis_source_native_digest_fkey":                   jobs.ErrNotFound,
	"budget_reservations_account_id_fkey":                  jobs.ErrNotFound,
	"budget_reconciliations_reservation_id_fkey":           jobs.ErrNotFound,
	"budget_reconciliations_account_id_fkey":               jobs.ErrNotFound,
	"budget_account_events_account_id_fkey":                jobs.ErrNotFound,
	"asset_revisions_asset_id_fkey":                        jobs.ErrNotFound,
	"jobs_asset_id_asset_revision_fkey":                    jobs.ErrNotFound,
	"job_steps_job_id_fkey":                                jobs.ErrNotFound,
	"job_steps_profile_id_fkey":                            jobs.ErrNotFound,
	"job_events_job_id_fkey":                               jobs.ErrNotFound,
	"outbox_job_id_fkey":                                   jobs.ErrNotFound,
	"outbox_step_id_fkey":                                  jobs.ErrNotFound,
	"embeddings_asset_id_asset_revision_fkey":              jobs.ErrNotFound,
	"embeddings_job_id_fkey":                               jobs.ErrNotFound,
	"embeddings_step_id_fkey":                              jobs.ErrNotFound,
	"embeddings_profile_id_dimension_fkey":                 jobs.ErrInvalidVector,
	// 0007 storage ingestion.
	"booru_posts_booru_instance_id_fkey":                   jobs.ErrNotFound,
	"booru_upload_operations_asset_id_asset_revision_fkey": jobs.ErrNotFound,
	"booru_upload_operations_booru_instance_id_fkey":       jobs.ErrNotFound,
	"asset_storage_asset_id_asset_revision_fkey":           jobs.ErrNotFound,
	"asset_storage_booru_instance_id_fkey":                 jobs.ErrNotFound,
	"duplicate_group_resolutions_instance_fkey":            jobs.ErrNotFound,
	"asset_storage_booru_post_id_fkey":                     jobs.ErrNotFound,
	"asset_storage_job_id_fkey":                            jobs.ErrNotFound,
	"asset_storage_step_id_fkey":                           jobs.ErrNotFound,
	// 0008 post metadata.
	"booru_post_metadata_booru_post_id_fkey":             jobs.ErrNotFound,
	"booru_post_metadata_job_id_fkey":                    jobs.ErrNotFound,
	"booru_post_metadata_step_id_fkey":                   jobs.ErrNotFound,
	"asset_metadata_booru_post_id_fkey":                  jobs.ErrNotFound,
	"asset_metadata_asset_id_asset_revision_fkey":        jobs.ErrNotFound,
	"asset_metadata_booru_post_id_metadata_version_fkey": jobs.ErrNotFound,
	// 0010/0014/0015 runtime (S2 runtime team): plan branches, failure
	// history, step results, route binding and stream events.
	"job_step_branches_step_id_job_id_fkey": jobs.ErrNotFound,
	"job_step_failures_step_id_job_id_fkey": jobs.ErrNotFound,
	"job_step_results_step_id_job_id_fkey":  jobs.ErrNotFound,
	"job_steps_parent_branch_fkey":          jobs.ErrNotFound,
	// An outbox row bound to an unregistered route revision is a
	// configuration error, never a missing record.
	"outbox_route_fkey":         jobs.ErrInvalidArgument,
	"stream_events_job_id_fkey": jobs.ErrNotFound,
	"stream_events_stream_fkey": jobs.ErrNotFound,
	// 0011-0013 S1 contract tables (mapped by the runtime team so the
	// foreign-key name check passes; owning teams may refine).
	"artifacts_asset_id_asset_revision_source_sha256_fkey":          jobs.ErrInvalidArgument,
	"artifacts_job_id_fkey":                                         jobs.ErrNotFound,
	"artifacts_preprocess_profile_id_fkey":                          jobs.ErrInvalidArgument,
	"artifacts_step_id_fkey":                                        jobs.ErrNotFound,
	"embedding_vectors_artifact_id_asset_id_asset_revision_fkey":    jobs.ErrNotFound,
	"embedding_vectors_asset_id_asset_revision_source_sha256_fkey":  jobs.ErrNotFound,
	"embedding_vectors_job_id_fkey":                                 jobs.ErrNotFound,
	"embedding_vectors_snapshot_fkey":                               jobs.ErrNotFound,
	"embedding_vectors_space_id_dimension_fkey":                     jobs.ErrInvalidVector,
	"embedding_vectors_space_id_profile_id_fkey":                    jobs.ErrNotFound,
	"embedding_vectors_step_id_fkey":                                jobs.ErrNotFound,
	"image_classifications_measurement_id_fkey":                     jobs.ErrNotFound,
	"image_measurements_asset_id_asset_revision_source_sha256_fkey": jobs.ErrInvalidArgument,
	"image_measurements_job_id_fkey":                                jobs.ErrNotFound,
	"image_measurements_step_id_fkey":                               jobs.ErrNotFound,
	"observation_evidence_observation_id_fkey":                      jobs.ErrNotFound,
	"observations_artifact_id_asset_id_asset_revision_fkey":         jobs.ErrNotFound,
	"observations_asset_id_asset_revision_source_sha256_fkey":       jobs.ErrNotFound,
	"observations_job_id_fkey":                                      jobs.ErrNotFound,
	"observations_step_id_fkey":                                     jobs.ErrNotFound,
	"semantic_snapshot_observations_observation_id_fkey":            jobs.ErrNotFound,
	"semantic_snapshot_observations_snapshot_id_fkey":               jobs.ErrNotFound,
	"semantic_snapshots_asset_id_asset_revision_source_sha256_fkey": jobs.ErrNotFound,
	"semantic_snapshots_job_id_fkey":                                jobs.ErrNotFound,
	"semantic_snapshots_previous_snapshot_id_fkey":                  jobs.ErrNotFound,
	"semantic_snapshots_step_id_fkey":                               jobs.ErrNotFound,
	"vector_space_members_profile_id_dimension_fkey":                jobs.ErrInvalidArgument,
	"vector_space_members_space_id_dimension_fkey":                  jobs.ErrInvalidArgument,
	// S2 security-image: upload security verdicts and previews. A digest
	// FK miss means the stored revision is not the one the row names.
	"upload_security_previews_verdict_id_verdict_state_fkey": jobs.ErrInvalidArgument,
	"upload_security_verdicts_asset_id_asset_revision_fkey":  jobs.ErrNotFound,
	"upload_security_verdicts_job_id_fkey":                   jobs.ErrNotFound,
	"upload_security_verdicts_step_id_fkey":                  jobs.ErrNotFound,
	// 0018 provider requests (S2 provider). An unknown profile is a
	// configuration error.
	"provider_requests_job_id_fkey":     jobs.ErrNotFound,
	"provider_requests_profile_id_fkey": jobs.ErrInvalidArgument,
	"provider_requests_step_id_fkey":    jobs.ErrNotFound,
	// 0019 retrieval, rerank, graph, review and Atlas (S2 retrieval). A
	// missing space or reranker profile is a configuration error.
	"atlas_points_embedding_id_fkey":                                jobs.ErrNotFound,
	"atlas_points_projection_id_fkey":                               jobs.ErrNotFound,
	"atlas_projections_space_id_fkey":                               jobs.ErrInvalidArgument,
	"entity_aliases_node_id_fkey":                                   jobs.ErrNotFound,
	"entity_history_node_id_fkey":                                   jobs.ErrNotFound,
	"entity_history_other_node_id_fkey":                             jobs.ErrNotFound,
	"entity_history_review_item_id_fkey":                            jobs.ErrNotFound,
	"graph_edge_evidence_edge_id_fkey":                              jobs.ErrNotFound,
	"graph_edges_from_node_fkey":                                    jobs.ErrNotFound,
	"graph_edges_generation_id_fkey":                                jobs.ErrNotFound,
	"graph_edges_semantic_snapshot_id_fkey":                         jobs.ErrNotFound,
	"graph_edges_to_node_fkey":                                      jobs.ErrNotFound,
	"graph_generations_space_id_fkey":                               jobs.ErrInvalidArgument,
	"graph_nodes_asset_id_fkey":                                     jobs.ErrNotFound,
	"graph_nodes_merged_into_fkey":                                  jobs.ErrNotFound,
	"rerank_runs_caption_observation_id_fkey":                       jobs.ErrNotFound,
	"rerank_runs_caption_snapshot_id_fkey":                          jobs.ErrNotFound,
	"rerank_runs_reranker_profile_id_fkey":                          jobs.ErrInvalidArgument,
	"rerank_runs_set_id_fkey":                                       jobs.ErrNotFound,
	"rerank_scores_candidate_id_fkey":                               jobs.ErrNotFound,
	"rerank_scores_run_id_fkey":                                     jobs.ErrNotFound,
	"retrieval_candidate_sets_origin_asset_id_origin_revision_fkey": jobs.ErrNotFound,
	"retrieval_candidates_asset_id_asset_revision_fkey":             jobs.ErrNotFound,
	"retrieval_candidates_set_id_fkey":                              jobs.ErrNotFound,
	"review_items_asset_id_asset_revision_fkey":                     jobs.ErrNotFound,
	"review_items_node_a_fkey":                                      jobs.ErrNotFound,
	"review_items_node_b_fkey":                                      jobs.ErrNotFound,
	// 0020 writeback (S5). A missing Booru instance, snapshot, proposal or
	// attempt is a missing record.
	"writeback_attempts_booru_instance_id_fkey":        jobs.ErrNotFound,
	"writeback_capabilities_booru_instance_id_fkey":    jobs.ErrNotFound,
	"writeback_incidents_attempt_token_fkey":           jobs.ErrNotFound,
	"writeback_incidents_booru_instance_id_fkey":       jobs.ErrNotFound,
	"writeback_proposals_asset_id_asset_revision_fkey": jobs.ErrNotFound,
	"writeback_proposals_booru_instance_id_fkey":       jobs.ErrNotFound,
	"writeback_proposals_snapshot_id_fkey":             jobs.ErrNotFound,
	"writeback_suppressions_booru_instance_id_fkey":    jobs.ErrNotFound,
	"writeback_suppressions_source_proposal_id_fkey":   jobs.ErrNotFound,
	"writeback_tag_origins_booru_instance_id_fkey":     jobs.ErrNotFound,
	"writeback_tag_origins_proposal_id_fkey":           jobs.ErrNotFound,
	// 0021 lifecycle (S5).
	"asset_integrity_asset_id_asset_revision_fkey":        jobs.ErrNotFound,
	"asset_integrity_booru_instance_id_fkey":              jobs.ErrNotFound,
	"deletion_intents_asset_id_fkey":                      jobs.ErrNotFound,
	"integrity_observations_asset_id_asset_revision_fkey": jobs.ErrNotFound,
	"integrity_observations_scan_id_fkey":                 jobs.ErrNotFound,
	"lifecycle_events_asset_id_fkey":                      jobs.ErrNotFound,
	// 0022 regions and comparison (S4). An unknown comparison profile is a
	// configuration error; a stored-digest miss means the row names a
	// revision that is not the verified stored one.
	"asset_transfer_approvals_asset_id_fkey":                          jobs.ErrNotFound,
	"comparison_evidence_pair_id_fkey":                                jobs.ErrNotFound,
	"comparison_pairs_a_asset_id_a_revision_fkey":                     jobs.ErrNotFound,
	"comparison_pairs_a_region_id_fkey":                               jobs.ErrNotFound,
	"comparison_pairs_b_asset_id_b_revision_fkey":                     jobs.ErrNotFound,
	"comparison_pairs_b_region_id_fkey":                               jobs.ErrNotFound,
	"comparison_pairs_candidate_id_fkey":                              jobs.ErrNotFound,
	"comparison_pairs_run_id_fkey":                                    jobs.ErrNotFound,
	"comparison_results_a_artifact_id_fkey":                           jobs.ErrNotFound,
	"comparison_results_b_artifact_id_fkey":                           jobs.ErrNotFound,
	"comparison_results_character_observation_id_fkey":                jobs.ErrNotFound,
	"comparison_results_job_id_fkey":                                  jobs.ErrNotFound,
	"comparison_results_pair_id_fkey":                                 jobs.ErrNotFound,
	"comparison_results_profile_id_fkey":                              jobs.ErrInvalidArgument,
	"comparison_results_step_id_fkey":                                 jobs.ErrNotFound,
	"comparison_results_work_observation_id_fkey":                     jobs.ErrNotFound,
	"comparison_runs_candidate_set_id_fkey":                           jobs.ErrNotFound,
	"comparison_runs_job_id_fkey":                                     jobs.ErrNotFound,
	"comparison_runs_origin_asset_id_origin_revision_origin_sha_fkey": jobs.ErrInvalidArgument,
	"comparison_runs_step_id_fkey":                                    jobs.ErrNotFound,
	"region_outputs_artifact_id_asset_id_asset_revision_fkey":         jobs.ErrNotFound,
	"region_outputs_job_id_fkey":                                      jobs.ErrNotFound,
	"region_outputs_observation_id_fkey":                              jobs.ErrNotFound,
	"region_outputs_region_id_asset_id_asset_revision_fkey":           jobs.ErrNotFound,
	"region_outputs_step_id_fkey":                                     jobs.ErrNotFound,
	"region_outputs_vector_id_fkey":                                   jobs.ErrNotFound,
	"region_sets_asset_id_asset_revision_source_sha256_fkey":          jobs.ErrInvalidArgument,
	"region_sets_input_artifact_id_asset_id_asset_revision_fkey":      jobs.ErrNotFound,
	"region_sets_job_id_fkey":                                         jobs.ErrNotFound,
	"region_sets_step_id_fkey":                                        jobs.ErrNotFound,
	"regions_set_id_asset_id_asset_revision_fkey":                     jobs.ErrNotFound,
	"ai_registry_configuration_head_active_revision_fkey":             jobs.ErrNotFound,
	"ai_registry_configuration_head_draft_revision_fkey":              jobs.ErrNotFound,
	"ai_registry_connection_versions_budget_account_id_fkey":          jobs.ErrNotFound,
	"ai_registry_connection_versions_connection_id_fkey":              jobs.ErrNotFound,
	"ai_registry_core_migration_ma_legacy_kind_legacy_id_legacy_fkey": jobs.ErrNotFound,
	"ai_registry_core_migration_map_legacy_execution_profile_id_fkey": jobs.ErrNotFound,
	"ai_registry_credential_audit_connection_id_connection_revi_fkey": jobs.ErrNotFound,
	"ai_registry_credentials_kind_connection_id_connection_revi_fkey": jobs.ErrNotFound,
	"ai_registry_draft_audit_kind_resource_id_revision_fkey":          jobs.ErrNotFound,
	"ai_registry_draft_versions_dependency_kind_dependency_id_d_fkey": jobs.ErrNotFound,
	"ai_registry_draft_versions_kind_id_fkey":                         jobs.ErrNotFound,
	"ai_registry_drafts_kind_id_head_revision_fkey":                   jobs.ErrNotFound,
	"ai_registry_execution_definit_connection_kind_connection_i_fkey": jobs.ErrNotFound,
	"ai_registry_execution_definit_model_kind_model_id_model_re_fkey": jobs.ErrNotFound,
	"ai_registry_execution_definit_profile_kind_profile_id_prof_fkey": jobs.ErrNotFound,
	"ai_registry_execution_definitions_execution_profile_id_fkey":     jobs.ErrNotFound,
	"ai_registry_managed_spaces_execution_profile_id_fkey":            jobs.ErrNotFound,
	"ai_registry_managed_spaces_space_id_fkey":                        jobs.ErrNotFound,
	"ai_registry_model_versions_connection_id_connection_revisi_fkey": jobs.ErrNotFound,
	"ai_registry_model_versions_model_id_fkey":                        jobs.ErrNotFound,
	"ai_registry_profile_versions_execution_profile_id_fkey":          jobs.ErrNotFound,
	"ai_registry_profile_versions_model_id_model_revision_fkey":       jobs.ErrNotFound,
	"ai_registry_profile_versions_profile_id_fkey":                    jobs.ErrNotFound,
	"ai_registry_profile_versions_space_id_execution_profile_id_fkey": jobs.ErrNotFound,
	"ai_registry_publications_previous_revision_fkey":                 jobs.ErrNotFound,
	"ai_registry_publications_revision_fkey":                          jobs.ErrNotFound,
	"ai_registry_publications_source_revision_fkey":                   jobs.ErrNotFound,
	"ai_registry_release_bindings_release_revision_binding_prof_fkey": jobs.ErrNotFound,
	"ai_registry_release_bindings_release_revision_binding_stra_fkey": jobs.ErrNotFound,
	"ai_registry_release_bindings_release_revision_fkey":              jobs.ErrNotFound,
	"ai_registry_release_profiles_profile_id_profile_revision_b_fkey": jobs.ErrNotFound,
	"ai_registry_release_profiles_release_revision_fkey":              jobs.ErrNotFound,
	"ai_registry_release_strategie_release_revision_binding_pri_fkey": jobs.ErrNotFound,
	"ai_registry_release_strategie_strategy_id_strategy_revisio_fkey": jobs.ErrNotFound,
	"ai_registry_release_strategies_release_revision_fkey":            jobs.ErrNotFound,
	"ai_registry_strategy_versions_primary_profile_id_primary_p_fkey": jobs.ErrNotFound,
	"ai_registry_strategy_versions_strategy_id_fkey":                  jobs.ErrNotFound,
	"ai_registry_test_dependencies_kind_resource_id_revision_fkey":    jobs.ErrNotFound,
	"ai_registry_test_dependencies_test_id_fkey":                      jobs.ErrNotFound,
	"ai_registry_tests_connection_kind_connection_id_connection_fkey": jobs.ErrNotFound,
	"ai_registry_tests_kind_resource_id_resource_revision_fkey":       jobs.ErrNotFound,
	"ai_registry_tests_profile_fk":                                    jobs.ErrNotFound,
	"ai_upload_batch_pins_release_revision_fkey":                      jobs.ErrNotFound,
	"exact_upload_claims_booru_instance_id_fkey":                      jobs.ErrNotFound,
	"exact_upload_claims_operation_id_fkey":                           jobs.ErrNotFound,
	"exact_upload_reuses_canonical_asset_id_canonical_revision_fkey":  jobs.ErrNotFound,
	"exact_upload_reuses_job_id_fkey":                                 jobs.ErrNotFound,
	"image_fingerprints_asset_id_revision_source_sha256_fkey":         jobs.ErrInvalidArgument,
	"image_fingerprints_job_id_fkey":                                  jobs.ErrNotFound,
	"image_fingerprints_step_id_fkey":                                 jobs.ErrNotFound,
	"image_relationship_evidence_a_asset_id_a_revision_a_genera_fkey": jobs.ErrNotFound,
	"image_relationship_evidence_b_asset_id_b_revision_b_genera_fkey": jobs.ErrNotFound,
	"image_relationship_evidence_job_id_fkey":                         jobs.ErrNotFound,
	"image_relationship_evidence_step_id_fkey":                        jobs.ErrNotFound,
	"job_steps_capacity_wait_account_fkey":                            jobs.ErrNotFound,
	"reprocess_requests_job_id_fkey":                                  jobs.ErrNotFound,
	"reprocess_requests_source_job_id_fkey":                           jobs.ErrNotFound,
	"reprocess_requests_source_step_id_source_job_id_fkey":            jobs.ErrNotFound,
	"retrieval_assessment_snapshot_fkey":                              jobs.ErrNotFound,
	"writeback_proposals_request_id_fkey":                             jobs.ErrNotFound,
	"writeback_requests_asset_id_asset_revision_fkey":                 jobs.ErrNotFound,
	"writeback_requests_booru_instance_id_fkey":                       jobs.ErrNotFound,
	"writeback_requests_job_id_fkey":                                  jobs.ErrNotFound,
	"writeback_requests_snapshot_id_fkey":                             jobs.ErrNotFound,
	"writeback_requests_step_id_fkey":                                 jobs.ErrNotFound,
}

// mapErr converts PostgreSQL errors into domain errors (wrapping the
// original text). Errors without an SQLSTATE, including domain errors, are
// returned unchanged, so mapErr is idempotent.
//
//   - 40P01 deadlock, 40001 serialization failure: jobs.ErrRetryable (the
//     transaction was rolled back; retry the whole operation).
//   - 23505 unique violation, 23000 (immutability triggers): jobs.ErrConflict.
//   - 23503 foreign key violation: per foreignKeyErrors; an unknown
//     constraint maps to jobs.ErrInvalidArgument.
//   - 23514 check violation, 22P02 invalid text, 22021 invalid encoding:
//     jobs.ErrInvalidArgument.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch pgCode(err) {
	case pgDeadlockDetected, pgSerializationFailure:
		return fmt.Errorf("%w: %v", jobs.ErrRetryable, err)
	case pgUniqueViolation:
		return fmt.Errorf("%w: %v", jobs.ErrConflict, err)
	case pgForeignKeyViolation:
		if target, ok := foreignKeyErrors[pgConstraint(err)]; ok {
			return fmt.Errorf("%w: referenced record: %v", target, err)
		}
		return fmt.Errorf("%w: referenced record: %v", jobs.ErrInvalidArgument, err)
	case pgCheckViolation, pgInvalidTextRepresentation, pgCharacterNotInRepertoire:
		return fmt.Errorf("%w: %v", jobs.ErrInvalidArgument, err)
	case pgIntegrityViolation:
		return fmt.Errorf("%w: %v", jobs.ErrConflict, err)
	}
	return err
}

// mapVectorErr maps errors of a statement whose only text-parsed input is a
// vector literal cast to public.vector: pgvector reports unparsable
// components as 22P02 and components outside the float32 range as 22003,
// which become jobs.ErrInvalidVector. Other errors go through mapErr.
func mapVectorErr(err error) error {
	switch pgCode(err) {
	case pgInvalidTextRepresentation, pgNumericValueOutOfRange:
		return fmt.Errorf("%w: %v", jobs.ErrInvalidVector, err)
	}
	return mapErr(err)
}

// wrapNotFound converts pgx.ErrNoRows into jobs.ErrNotFound.
func wrapNotFound(err error, what string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", jobs.ErrNotFound, what)
	}
	return err
}
