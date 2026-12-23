package postgres

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

func TestIntegrationCoreExecutionSnapshots(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	store := NewCoreSnapshotStore(pool)

	attemptID, err := store.RecordAttemptStart(ctx, federation.RedemptionAttempt{
		JobID:          "job-pg-snap-1",
		CoreResourceID: 4,
		CoreRevisionID: 40,
		GrantJTI:       "pg-jti-1",
		SubjectIssuer:  "https://security.internal/realms/booeluo",
		SubjectID:      "user-pg-1",
	})
	if err != nil || attemptID <= 0 {
		t.Fatalf("RecordAttemptStart: id=%d err=%v", attemptID, err)
	}

	depConn := int64(10)
	depProfile := int64(30)
	snap := federation.ExecutionSnapshot{
		SchemaVersion:      1,
		StrategyResourceID: 4,
		StrategyRevisionID: 40,
		JobID:              "job-pg-snap-1",
		SnapshotID:         "sha256:" + strings.Repeat("d", 64),
		Precedence:         []string{"connection", "model", "profile", "binding"},
		EffectiveBindings:  []federation.EffectiveBinding{{ModelRevisionID: 20, Role: "vision", Priority: 0}},
		Revisions: []federation.RegistryRevision{
			{ID: 10, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://provider.internal/v1","credential_ref":"security:pg_key"}`)},
			{ID: 20, ResourceID: 2, Kind: "model", Settings: json.RawMessage(`{"model_code":"qwen"}`), DependencyID: &depConn},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{ModelRevisionID: 20, Role: "vision", Priority: 0}}},
			{ID: 40, ResourceID: 4, Kind: "strategy", Settings: json.RawMessage(`{"semantics_version":1,"timeout_seconds":60}`), DependencyID: &depProfile},
		},
	}
	stored := federation.StoredSnapshot{
		JobID:            "job-pg-snap-1",
		CoreResourceID:   4,
		CoreRevisionID:   40,
		SnapshotID:       snap.SnapshotID,
		SubjectIssuer:    "https://security.internal/realms/booeluo",
		SubjectID:        "user-pg-1",
		GrantJTI:         "pg-jti-1",
		WorkloadIdentity: "spiffe://security.example.internal/workload/backend",
		Snapshot:         snap,
	}
	if err := store.CommitSnapshot(ctx, attemptID, stored); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}

	// Duplicate commit for same job returns ErrSnapshotAlreadyExists.
	if err := store.CommitSnapshot(ctx, attemptID, stored); !errors.Is(err, federation.ErrSnapshotAlreadyExists) {
		t.Fatalf("duplicate CommitSnapshot = %v, want ErrSnapshotAlreadyExists", err)
	}

	got, err := store.GetSnapshotByJob(ctx, "job-pg-snap-1")
	if err != nil || got.SnapshotID != snap.SnapshotID || got.CoreRevisionID != 40 {
		t.Fatalf("GetSnapshotByJob = %+v, %v", got, err)
	}

	// Immutability trigger blocks UPDATE and DELETE on persisted snapshots.
	if _, err := pool.Exec(ctx, `UPDATE core_execution_snapshots SET core_revision_id = 41 WHERE job_id = 'job-pg-snap-1'`); err == nil {
		t.Fatal("UPDATE on immutable core_execution_snapshots succeeded")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM core_execution_snapshots WHERE job_id = 'job-pg-snap-1'`); err == nil {
		t.Fatal("DELETE on immutable core_execution_snapshots succeeded")
	}
	// Audit no-delete trigger blocks DELETE on redemption attempts.
	if _, err := pool.Exec(ctx, `DELETE FROM core_redemption_attempts WHERE id = $1`, attemptID); err == nil {
		t.Fatal("DELETE on core_redemption_attempts succeeded")
	}

	attempts, err := store.ListAttemptsByJob(ctx, "job-pg-snap-1")
	if err != nil || len(attempts) != 1 || attempts[0].State != federation.AttemptSucceeded {
		t.Fatalf("ListAttemptsByJob = %+v, %v", attempts, err)
	}
}
