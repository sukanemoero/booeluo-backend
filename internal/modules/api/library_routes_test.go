package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

func TestLibraryRoutesUseRegisteredGates(t *testing.T) {
	h := newHarness(t, nil)
	for _, path := range []string{"/v1/jobs/attention", "/v1/characters", "/v1/characters/" + assetA, "/v1/duplicate-groups"} {
		if r := h.do("GET", path, "", "", nil); r.Code != http.StatusUnauthorized {
			t.Errorf("%s: anonymous status %d", path, r.Code)
		}
		if r := h.do("POST", path, clientToken, "", nil); r.Code != http.StatusMethodNotAllowed || r.Header().Get("Allow") != "GET" {
			t.Errorf("%s: unexpected method handling: %d", path, r.Code)
		}
	}
	h.srv.st.Jobs = &uxAttentionStore{JobStore: h.store}
	if r := h.do("GET", "/v1/jobs/attention", clientToken, "", nil); r.Code != http.StatusOK {
		t.Errorf("attention shadowed by job route: %d", r.Code)
	}
}

type batchLibrarySource struct {
	*nativeSourceStub
	*uxAttentionCore
}

func newLibraryHarness(t *testing.T) *harness {
	const issuer = "https://security.invalid/realms/booeluo"
	h := newHarness(t, func(o *Options) {
		o.AuthMode = federation.AuthModeIntegrated
		o.Principals = nil
		o.TokenVerifier = stubTokenVerifier{fn: func(_ context.Context, scope string) (federation.VerifiedToken, error) {
			return federation.VerifiedToken{Issuer: issuer, Subject: "alice", Scopes: []string{scope}}, nil
		}}
		o.CoreTokenVerifier = stubTokenVerifier{fn: func(_ context.Context, subject string) (federation.VerifiedToken, error) {
			scopes := []string{"core.library.read"}
			if subject == "alice-profile" {
				subject = "alice"
				scopes = append(scopes, "core.registry.use")
			}
			return federation.VerifiedToken{Issuer: issuer, Subject: subject, Scopes: scopes}, nil
		}}
	})
	return h
}

func TestLibraryRoutesAttentionDelegation(t *testing.T) {
	h := newLibraryHarness(t)
	st := &uxAttentionStore{JobStore: h.store}
	h.srv.st.Jobs = st
	if h.srv.jobAttentionEnabled() {
		t.Fatal("missing Core source must disable native attention")
	}
	h.srv.st.NativeMediaSource = batchLibrarySource{&nativeSourceStub{}, &uxAttentionCore{}}
	for _, tc := range []struct {
		scope, subject string
		status         int
	}{
		{"other", "alice", 403},
		{"backend.jobs.read", "", 401},
		{"backend.jobs.read", "bob", 403},
		{"backend.jobs.read", "alice", 200},
	} {
		r := h.do("GET", "/v1/jobs/attention", tc.scope, "", map[string]string{"X-Core-Delegation-Token": tc.subject})
		if r.Code != tc.status || st.query.Native != (tc.status == 200) {
			t.Errorf("delegation gate: got HTTP %d, native=%t; want HTTP %d", r.Code, st.query.Native, tc.status)
		}
	}
}

func TestLibraryRoutesRequireReadySchema(t *testing.T) {
	h := newHarness(t, nil)
	h.srv.st.Jobs = &uxAttentionStore{JobStore: h.store}
	h.srv.st.Knowledge = &uxCharactersReader{}
	for _, ready := range []bool{true, false} {
		if !ready {
			h.store.readyErr = errors.New("pending migrations")
		}
		r := h.do("GET", "/v1/capabilities", "", "", nil)
		var caps capabilitiesResponse
		if r.Code != 200 || json.Unmarshal(r.Body.Bytes(), &caps) != nil ||
			caps.UXFeatures["review_lookup_v1"] != ready || caps.UXFeatures["job_attention_v1"] != ready ||
			!caps.UXFeatures["build_info_v1"] {
			t.Fatalf("ready=%t, capabilities=%v", ready, caps.UXFeatures)
		}
	}
}
