package aimanager

import (
	"context"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

type Credentials struct {
	airegistry.CredentialManager
	drafts *Drafts
}

func NewCredentials(store airegistry.CredentialManager, drafts *Drafts) *Credentials {
	return &Credentials{CredentialManager: store, drafts: drafts}
}

func (s *Credentials) SetCredential(ctx context.Context, ref airegistry.Ref, expected int64, key secrets.Secret, mutation airegistry.Mutation) (airegistry.CredentialStatus, error) {
	d, err := s.drafts.GetDraft(ctx, airegistry.Connections, ref.ID, ref.Revision)
	if err != nil {
		return airegistry.CredentialStatus{}, err
	}
	c := d.Definition.Connection
	if c == nil || c.Auth != "api_key" {
		return airegistry.CredentialStatus{}, airegistry.ErrCredentialInvalid
	}
	e, err := s.drafts.policy.Approve(c.BaseURL)
	if err != nil || !e.TLS() {
		return airegistry.CredentialStatus{}, aiendpoint.ErrNotAllowed
	}
	return s.CredentialManager.SetCredential(ctx, ref, expected, key, mutation)
}
