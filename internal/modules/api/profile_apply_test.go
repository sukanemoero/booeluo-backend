package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

type applyAdmissionStub struct {
	JobStore
	reserved int
	created int
	replayed bool
}

func (s *applyAdmissionStub) ReserveCoreReprocess(_ context.Context, req jobs.ReprocessRequest, resource, revision int64) (jobs.Job, bool, error) {
	s.reserved++
	if req.AssetID != assetID || resource != 12 || revision != 45 {
		return jobs.Job{}, false, jobs.ErrInvalidArgument
	}
	return jobs.Job{ID: jobs.CoreReprocessJobID(req.Principal, req.Key), AssetID: req.AssetID, AssetRevision: req.Revision}, s.replayed, nil
}

func (s *applyAdmissionStub) CreateCoreReprocess(context.Context, jobs.ReprocessRequest, federation.PreparedReprocess) (jobs.Job, bool, error) {
	s.created++
	return jobs.Job{}, false, jobs.ErrInvalidArgument
}

type applyCoordinatorStub struct {
	ExecutionCoordinator
	acquired int
}

func (s *applyCoordinatorStub) AcquireSnapshot(context.Context, execution.AcquireRequest) (federation.StoredSnapshot, error) {
	s.acquired++
	return federation.StoredSnapshot{}, federation.ErrCoreUnavailable
}

func TestCoreProfileApplyAuthorityAndReplay(t *testing.T) {
	const issuer = "https://security.internal/realms/booeluo"
	h := newHarness(t, func(o *Options) {
		o.AuthMode = federation.AuthModeIntegrated
		o.Principals = nil
		o.TokenVerifier = stubTokenVerifier{fn: func(_ context.Context, raw string) (federation.VerifiedToken, error) {
			v := federation.VerifiedToken{Issuer: issuer, Subject: "alice", Audience: "backend-api"}
			switch raw {
			case "writer":
				v.Scopes = []string{"backend.jobs.write"}
			case "reader":
				v.Scopes = []string{"backend.jobs.read"}
			default:
				return federation.VerifiedToken{}, federation.ErrInvalidToken
			}
			return v, nil
		}}
		o.CoreTokenVerifier = stubTokenVerifier{fn: func(_ context.Context, raw string) (federation.VerifiedToken, error) {
			v := federation.VerifiedToken{Issuer: issuer, Subject: "alice", Audience: "core-api", Scopes: []string{"core.registry.use"}, ACR: federation.DefaultRequiredACR}
			switch raw {
			case "use":
			case "view":
				v.Scopes = []string{"core.registry.view"}
			case "other":
				v.Subject = "bob"
			case "low":
				v.ACR = "aal1"
			default:
				return federation.VerifiedToken{}, federation.ErrInvalidToken
			}
			return v, nil
		}}
	})
	store := &applyAdmissionStub{JobStore: h.store, replayed: true}
	coord := &applyCoordinatorStub{}
	h.srv.st.Jobs = store
	h.srv.st.ExecutionCoordinator = coord
	h.srv.st.CoreProfileCompiler = func(federation.StoredSnapshot, string) (jobs.Plan, []federation.MaterializedBinding, error) {
		t.Fatal("unexpected plan compilation")
		return jobs.Plan{}, nil, nil
	}
	h.srv.st.CoreProfileAuthorize = func(context.Context, federation.StoredSnapshot) error {
		t.Fatal("unexpected live permission call")
		return nil
	}
	body := `{"capability":"vision","expected_asset_revision":1,"expected_generation":1,"core_resource_id":12,"core_revision_id":45}`
	target := "/v1/assets/" + assetID + "/profile-apply"
	for _, tc := range []struct{name, backend, core string; status int}{
		{"backend read only", "reader", "use", http.StatusForbidden},
		{"core view only", "writer", "view", http.StatusForbidden},
		{"different subject", "writer", "other", http.StatusForbidden},
		{"insufficient assurance", "writer", "low", http.StatusForbidden},
		{"missing delegation", "writer", "", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := h.do("POST", target, tc.backend, body, map[string]string{"Idempotency-Key":"apply", "X-Core-Delegation-Token":tc.core})
			if r.Code != tc.status { t.Fatalf("status=%d body=%s", r.Code, r.Body) }
			if store.reserved != 0 || coord.acquired != 0 || store.created != 0 { t.Fatal("unauthorized request reached admission") }
		})
	}
	headers := map[string]string{"Idempotency-Key":"apply", "X-Core-Delegation-Token":"use"}
	r := h.do("POST", target, "writer", body, headers)
	if r.Code != http.StatusOK || r.Header().Get("Idempotent-Replayed") != "true" || store.reserved != 1 || coord.acquired != 0 {
		t.Fatalf("replay: status=%d reserved=%d acquired=%d body=%s", r.Code, store.reserved, coord.acquired, r.Body)
	}
	store.replayed = false
	r = h.do("POST", target, "writer", body, headers)
	if r.Code != http.StatusServiceUnavailable || store.reserved != 2 || coord.acquired != 1 || store.created != 0 {
		t.Fatalf("unavailable: status=%d reserved=%d acquired=%d created=%d body=%s", r.Code, store.reserved, coord.acquired, store.created, r.Body)
	}
}
