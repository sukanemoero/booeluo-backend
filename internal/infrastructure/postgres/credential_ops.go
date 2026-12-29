package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

// CredentialOpStore provides PostgreSQL-backed durable idempotency and
// ambiguous-write tracking for write-only credential mutations, including a
// durable per-database HMAC key so idempotency survives Backend restarts.
type CredentialOpStore struct {
	pool      *pgxpool.Pool
	pepperMu  sync.Mutex
	pepperKey []byte
}

func NewCredentialOpStore(pool *pgxpool.Pool) *CredentialOpStore {
	if pool == nil {
		return nil
	}
	return &CredentialOpStore{pool: pool}
}

// FingerprintKey returns the durable 32-byte per-database HMAC key used to
// fingerprint credential write intents across Backend restarts and replicas.
func (s *CredentialOpStore) FingerprintKey(ctx context.Context) ([]byte, error) {
	s.pepperMu.Lock()
	if len(s.pepperKey) == 32 {
		cp := append([]byte(nil), s.pepperKey...)
		s.pepperMu.Unlock()
		return cp, nil
	}
	s.pepperMu.Unlock()

	candidate := make([]byte, 32)
	if _, err := rand.Read(candidate); err != nil {
		return nil, err
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO credential_operation_pepper (id, pepper)
		VALUES (1, $1)
		ON CONFLICT (id) DO NOTHING`, candidate); err != nil {
		return nil, err
	}
	var key []byte
	if err := s.pool.QueryRow(ctx, `SELECT pepper FROM credential_operation_pepper WHERE id = 1`).Scan(&key); err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, errors.New("postgres: invalid credential_operation_pepper length")
	}
	s.pepperMu.Lock()
	s.pepperKey = append([]byte(nil), key...)
	s.pepperMu.Unlock()
	return key, nil
}

// BeginOperation atomically inserts a pending credential operation or returns
// the existing durable record for (principal, credential_name, operation_id).
func (s *CredentialOpStore) BeginOperation(ctx context.Context, op federation.CredentialOperation) (existing *federation.CredentialOperation, inserted bool, err error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO credential_operations (
			principal, credential_name, operation_id, resource_id,
			expected_version, replace_bundle, intent_fingerprint, state,
			has_api_key, has_custom_ca, has_client_mtls
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8, $9, $10)
		ON CONFLICT (principal, credential_name, operation_id) DO NOTHING`,
		op.Principal, op.CredentialName, op.OperationID, op.ResourceID,
		op.ExpectedVersion, op.ReplaceBundle, op.IntentFingerprint,
		op.HasAPIKey, op.HasCustomCA, op.HasClientMTLS,
	)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() == 1 {
		return nil, true, nil
	}
	var got federation.CredentialOperation
	var ver *int
	err = s.pool.QueryRow(ctx, `
		SELECT principal, credential_name, operation_id, resource_id,
		       expected_version, replace_bundle, intent_fingerprint, state,
		       credential_version, has_api_key, has_custom_ca, has_client_mtls
		FROM credential_operations
		WHERE principal = $1 AND credential_name = $2 AND operation_id = $3`,
		op.Principal, op.CredentialName, op.OperationID,
	).Scan(
		&got.Principal, &got.CredentialName, &got.OperationID, &got.ResourceID,
		&got.ExpectedVersion, &got.ReplaceBundle, &got.IntentFingerprint, &got.State,
		&ver, &got.HasAPIKey, &got.HasCustomCA, &got.HasClientMTLS,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}
	if err != nil {
		return nil, false, err
	}
	if ver != nil {
		got.CredentialVersion = *ver
	}
	return &got, false, nil
}

func (s *CredentialOpStore) CompleteOperation(ctx context.Context, principal, credName, opID string, version int) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE credential_operations
		SET state = 'committed', credential_version = $4, updated_at = now()
		WHERE principal = $1 AND credential_name = $2 AND operation_id = $3`,
		principal, credName, opID, version,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("postgres: credential_operations row missing on complete")
	}
	return nil
}

func (s *CredentialOpStore) FailOperation(ctx context.Context, principal, credName, opID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE credential_operations
		SET state = 'failed', updated_at = now()
		WHERE principal = $1 AND credential_name = $2 AND operation_id = $3`,
		principal, credName, opID,
	)
	return err
}

func (s *CredentialOpStore) MarkAmbiguous(ctx context.Context, principal, credName, opID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE credential_operations
		SET state = 'ambiguous', updated_at = now()
		WHERE principal = $1 AND credential_name = $2 AND operation_id = $3`,
		principal, credName, opID,
	)
	return err
}
