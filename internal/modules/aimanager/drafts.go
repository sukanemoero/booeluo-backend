// Package aimanager is the offline AI management control plane. It does
// not create provider clients or own the execution budget.
package aimanager

import (
	"context"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
)

// Drafts wraps the persistence port with deployment-owned endpoint policy.
type Drafts struct {
	airegistry.DraftStore
	policy aiendpoint.Policy
}

func NewDrafts(store airegistry.DraftStore, policy aiendpoint.Policy) *Drafts {
	return &Drafts{DraftStore: store, policy: policy}
}

func (s *Drafts) SaveDraft(ctx context.Context, kind airegistry.Kind, id string, expected int64, d airegistry.Definition, m airegistry.Mutation) (airegistry.Draft, error) {
	if err := d.Validate(kind); err != nil {
		return airegistry.Draft{}, err
	}
	// A client that predates imported adapter options must not silently drop
	// a profile's privacy/contract settings when replacing its definition.
	if expected > 0 && kind == airegistry.Profiles {
		prior, err := s.DraftStore.GetDraft(ctx, kind, id, expected)
		if err != nil { return airegistry.Draft{}, err }
		if p := prior.Definition.Profile; p != nil && p.Adapter != nil {
			if d.Profile.Adapter == nil || (p.Adapter.ZDR && !d.Profile.Adapter.ZDR) {
				return airegistry.Draft{}, airegistry.ErrIncompatible
			}
		}
	}
	if d.Connection != nil {
		c := *d.Connection
		endpoint, err := s.policy.Approve(c.BaseURL)
		if err != nil || (c.Auth == "none" && !endpoint.AllowsUnauthenticated()) ||
			(c.Auth == "api_key" && !endpoint.TLS()) {
			return airegistry.Draft{}, aiendpoint.ErrNotAllowed
		}
		c.BaseURL = endpoint.BaseURL()
		d.Connection = &c
	}
	return s.DraftStore.SaveDraft(ctx, kind, id, expected, d, m)
}

func(s *Drafts) ListRevisions(ctx context.Context,k airegistry.Kind,id string,before int64,limit int)(airegistry.RevisionPage,error){
	port,ok:=s.DraftStore.(airegistry.Inspector);if !ok{return airegistry.RevisionPage{},airegistry.ErrNotConfigured}
	return port.ListRevisions(ctx,k,id,before,limit)
}
func(s *Drafts) Dependencies(ctx context.Context,k airegistry.Kind,id string,limit int)(airegistry.DependencyReport,error){
	port,ok:=s.DraftStore.(airegistry.Inspector);if !ok{return airegistry.DependencyReport{},airegistry.ErrNotConfigured}
	return port.Dependencies(ctx,k,id,limit)
}
