package airegistry

import (
	"context"
	"errors"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

var (
	ErrCredentialMissing = errors.New("credential_missing")
	ErrCredentialRevoked = errors.New("credential_revoked")
	ErrCredentialInvalid = errors.New("invalid_credential")
	ErrCredentialAuthority = errors.New("credential_authority_unavailable")
)

// CredentialStatus is safe to return from management. It contains neither
// secret content nor encrypted payloads or master-key identifiers.
type CredentialStatus struct {
	Connection Ref `json:"connection"`
	Generation int64 `json:"generation"`
	Configured bool `json:"configured"`
	Revoked bool `json:"revoked"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

// CredentialManager is the write-only management boundary. Runtime
// decryption is deliberately a separate port.
type CredentialManager interface {
	CredentialStatus(context.Context, Ref) (CredentialStatus,error)
	SetCredential(context.Context, Ref, int64, secrets.Secret, Mutation) (CredentialStatus,error)
	RevokeCredential(context.Context, Ref, int64, Mutation) (CredentialStatus,error)
}

type CredentialReader interface {
	ResolveCredential(context.Context, Ref) (secrets.Secret, int64, error)
	CheckCredentialGeneration(context.Context, Ref, int64) error
}
