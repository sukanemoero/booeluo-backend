package aiwire

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// ManagedDefinition pins every version in an adapter's dependency chain.
// AnalysisPreprocessing is part of the physical identity. A future
// runtime must rebuild from this exact value, never the latest draft.
type ManagedDefinition struct {
	Profile, Model, Connection airegistry.Draft
	AnalysisPreprocessing string
}

func (d ManagedDefinition) refs() (airegistry.Ref, airegistry.Ref, airegistry.Ref, error) {
	p := airegistry.Ref{ID: d.Profile.ID, Revision: d.Profile.Revision}
	m := airegistry.Ref{ID: d.Model.ID, Revision: d.Model.Revision}
	c := airegistry.Ref{ID: d.Connection.ID, Revision: d.Connection.Revision}
	if !p.Valid() || !m.Valid() || !c.Valid() ||
		d.Profile.Kind != airegistry.Profiles || d.Model.Kind != airegistry.Models || d.Connection.Kind != airegistry.Connections ||
		d.Profile.Definition.Validate(d.Profile.Kind) != nil || d.Model.Definition.Validate(d.Model.Kind) != nil || d.Connection.Definition.Validate(d.Connection.Kind) != nil ||
		d.Profile.Definition.Profile.Model != m || d.Model.Definition.Model.Connection != c ||
		d.Profile.Definition.CheckDependency(d.Profile.Kind, d.Model.Definition) != nil ||
		(d.AnalysisPreprocessing != "" && d.AnalysisPreprocessing != content.AnalysisConditionalV2) {
		return p, m, c, airegistry.ErrInvalidDraft
	}
	return p, m, c, nil
}

// physicalID includes exact revision references and credential-free typed
// definitions. Credential rotation does not mutate a profile. Changed
// destination, request shape or preprocessing cannot reuse an old ID.
func (d ManagedDefinition) physicalID() (string, error) {
	p, m, c, err := d.refs()
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(struct {
		Version string
		Profile, Model, Connection airegistry.Ref
		Definitions [3]airegistry.Definition
		Preprocessing string
	}{"managed-profile.v1", p, m, c, [3]airegistry.Definition{d.Profile.Definition, d.Model.Definition, d.Connection.Definition}, d.AnalysisPreprocessing})
	if err != nil {
		return "", airegistry.ErrInvalidDraft
	}
	sum := sha256.Sum256(raw)
	return "ai-" + hex.EncodeToString(sum[:28]), nil
}

type ManagedMaterialization struct {
	Definition ManagedDefinition
	Profile jobs.Profile
	Space *vectors.Space
	Member *vectors.Member
}

// CompileManagedProfile is purely offline: no credential lookup, transport,
// network call or reservation. It shares the actual adapter bind path with
// a runtime that supplies a guarded client.
func CompileManagedProfile(d ManagedDefinition, policy aiendpoint.Policy) (ManagedMaterialization, error) {
	rt, err := bindManagedProfile(d, policy, nil)
	if err != nil {
		return ManagedMaterialization{}, err
	}
	out := ManagedMaterialization{Definition: d, Profile: rt.Profiles()[0]}
	if rt.Embedding != nil {
		out.Space, out.Member = &rt.Embedding.Space, &rt.Embedding.Member
	}
	if len(rt.Representations) == 1 {
		out.Space, out.Member = &rt.Representations[0].Space, &rt.Representations[0].Member
	}
	return out, nil
}

// bindManagedProfile creates one capability. live is supplied only by a
// trusted guarded runtime; a nil connection always selects a plan client.
func bindManagedProfile(d ManagedDefinition, policy aiendpoint.Policy, live *Conn) (*Runtime, error) {
	p, m, c, err := d.refs()
	if err != nil {
		return nil, err
	}
	id, err := d.physicalID()
	if err != nil {
		return nil, err
	}
	profile, model := d.Profile.Definition.Profile, d.Model.Definition.Model
	conn := providers.ManagedConnection{Ref: c, Definition: *d.Connection.Definition.Connection, Capabilities: providers.ManagedCapabilities(profile.Binding)}
	reg, err := providers.ManagedProfileRegistry(conn, policy, id, *model, *profile)
	if err != nil {
		return nil, err
	}
	reg.AnalysisPreprocessing = d.AnalysisPreprocessing
	spec := reg.Connections[c.ID]
	if live == nil {
		cl, err := providers.NewManagedPlanClient(conn, policy)
		if err != nil {
			return nil, err
		}
		live = &Conn{Spec: spec, Client: cl, Loopback: IsLoopbackURL(spec.BaseURL)}
	} else if live.Client == nil || live.Spec.Name != c.ID || live.Spec.BaseURL != spec.BaseURL || live.Spec.BudgetAccount != spec.BudgetAccount {
		return nil, airegistry.ErrIncompatible
	}
	rt, err := bind(reg, providers.ProfileCapabilities, func(name string) (*Conn, error) {
		if name != c.ID {
			return nil, airegistry.ErrIncompatible
		}
		return live, nil
	})
	if err != nil || len(rt.Profiles()) != 1 {
		return nil, airegistry.ErrIncompatible
	}

	// Legacy representation bindings derive their own identity. Managed
	// representations instead share the exact-version identity rule.
	// Pin the requested space and forbid incompatible reuse at persistence.
	var target *jobs.Profile
	switch {
	case rt.Vision != nil:
		target = &rt.Vision.Profile
	case rt.ContentRating != nil:
		target = &rt.ContentRating.Profile
	case rt.Regions != nil:
		target = &rt.Regions.Profile
	case rt.Compare != nil:
		target = &rt.Compare.Profile
	case rt.Embedding != nil:
		target = &rt.Embedding.Profile
	case len(rt.Representations) == 1:
		rep := &rt.Representations[0]
		target = &rep.Profile
		rep.Space.ID = profile.Space
		rep.Member.SpaceID = profile.Space
		rep.Member.ProfileID = id
		if rep.Space.Validate() != nil || rep.Member.Validate() != nil {
			return nil, airegistry.ErrIncompatible
		}
	case rt.Rerank != nil:
		target = &rt.Rerank.Profile
	default:
		return nil, airegistry.ErrIncompatible
	}
	target.ID, target.ModelRevision = id, model.UpstreamRevision
	var params map[string]any
	if err := json.Unmarshal([]byte(target.Params), &params); err != nil || params == nil {
		return nil, airegistry.ErrIncompatible
	}
	// Provenance is safe metadata, not the upstream request body.
	params["registry_profile"] = p.ID
	params["registry_profile_revision"] = p.Revision
	params["registry_model"] = m.ID
	params["registry_model_revision"] = m.Revision
	params["registry_connection_revision"] = c.Revision
	if profile.Binding == "rerank" {
		params["top_n"] = profile.TopN
	}
	target.Params, err = jobs.CanonicalParams(params)
	if err != nil || target.Validate() != nil {
		return nil, airegistry.ErrIncompatible
	}
	return rt, nil
}
