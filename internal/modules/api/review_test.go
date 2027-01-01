package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

func TestReviewDecisionValidation(t *testing.T) {
	f := &fakeKnowledge{}
	h := newKnowledgeHarness(t, f)
	item := "/v1/review/items/" + candA
	for _, expected := range []string{`null`, `""`, `" "`, `42`, `"` + strings.Repeat("a", 129) + `"`} {
		rec := h.do("POST", item+"/approve", adminToken, `{"expected_evidence_version":`+expected+`}`, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected_evidence_version=%s: %d %s", expected, rec.Code, rec.Body)
		}
	}
	if len(f.decisions) != 0 {
		t.Fatal("invalid requests reached the decision service")
	}
	rec := h.do("POST", item+"/approve", adminToken, `{"expected_evidence_version":"e2"}`, nil)
	if rec.Code != http.StatusConflict || errCode(t, rec) != "evidence_changed" {
		t.Fatalf("stale version: %d %s", rec.Code, rec.Body)
	}
	rec = h.do("POST", item+"/reject", adminToken, `{"expected_evidence_version":"e1","note":"checked"}`, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"state":"rejected"`) {
		t.Fatalf("guarded reject: %d %s", rec.Code, rec.Body)
	}
}

func TestReviewRechecksAdminAndSessionWriteGate(t *testing.T) {
	f := &fakeKnowledge{}
	allowed := true
	h := newHarness(t, func(o *Options) {
		o.AuthMode = federation.AuthModeIntegrated
		o.Principals = nil
		o.AdminScopes = []string{"backend.jobs.admin"}
		o.TokenVerifier = stubTokenVerifier{fn: func(_ context.Context, _ string) (federation.VerifiedToken, error) {
			token := federation.VerifiedToken{Issuer: "https://security.test", Subject: "reviewer"}
			if allowed {
				token.Scopes = o.AdminScopes
			}
			return token, nil
		}}
	})
	h.srv.st.Knowledge = f
	item := "/v1/review/items/" + candA
	if rec := h.do("GET", item, "test-jwt", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("admin lookup: %d %s", rec.Code, rec.Body)
	}
	allowed = false
	for _, route := range []struct{ method, path string }{
		{"GET", item}, {"GET", "/v1/review/items"}, {"POST", item + "/approve"}, {"POST", item + "/reject"},
	} {
		rec := h.do(route.method, route.path, "test-jwt", "", nil)
		if rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), candA) {
			t.Fatalf("revoked admin %v: %d %s", route, rec.Code, rec.Body)
		}
	}
	session := newS7a(t, func(o *Options) {
		sessionOpts(o)
		o.Session.AllowAdmin = true
	}, func(st *Stores) { st.Knowledge = f })
	cookie, csrf := session.login(adminToken)
	if rec := session.withCookie("GET", item, cookie, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("session lookup: %d %s", rec.Code, rec.Body)
	}
	if rec := session.withCookie("POST", item+"/approve", cookie, "", nil); rec.Code != http.StatusForbidden ||
		errCode(t, rec) != "csrf_failed" || len(f.decisions) != 0 {
		t.Fatalf("session without CSRF: %d %s", rec.Code, rec.Body)
	}
	if rec := session.withCookie("POST", item+"/approve", cookie, "", map[string]string{"X-CSRF-Token": csrf}); rec.Code != http.StatusOK {
		t.Fatalf("legacy session decision: %d %s", rec.Code, rec.Body)
	}
}
