package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRateLimitAdmissionAndIsolation(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.RateLimitRPM = 10 }) // burst 1
	if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 200 {
		t.Fatalf("first: %d %s", r.Code, r.Body)
	}
	r := h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": "rate-test"})
	if r.Code != 429 || errCode(t, r) != "rate_limited" || r.Header().Get("Retry-After") != "6" || r.Header().Get("Cache-Control") != "no-store" || !uuidRe.MatchString(r.Header().Get("X-Request-Id")) {
		t.Fatalf("limited: %d %v %s", r.Code, r.Header(), r.Body)
	}
	for _, token := range []string{client2Token, adminToken} {
		if r := h.do("GET", "/v1/jobs", token, "", nil); r.Code != 200 {
			t.Fatalf("principal isolation: %d", r.Code)
		}
	}
	for i := 0; i < 3; i++ {
		for _, path := range []string{"/health/live", "/health/ready"} {
			if r := h.do("GET", path, "", "", nil); r.Code != 200 {
				t.Fatalf("probe: %d", r.Code)
			}
		}
		if r := h.do("GET", "/metrics", adminToken, "", nil); r.Code != 200 {
			t.Fatalf("metrics: %d", r.Code)
		}
	}
	h.clock.Advance(6 * time.Second)
	// The rejected mutation did not create the idempotent job.
	r = h.do("POST", "/v1/jobs", clientToken, `{"asset_id":"`+assetID+`","asset_revision":1}`, map[string]string{"Idempotency-Key": "rate-test"})
	if r.Code != http.StatusAccepted {
		t.Fatalf("after refill: %d %s", r.Code, r.Body)
	}
}

func TestRateLimitAnonymousCannotConsumePrincipal(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.RateLimitRPM = 10 })
	if r := h.do("GET", "/v1/jobs", "bad", "", nil); r.Code != 401 {
		t.Fatalf("auth: %d", r.Code)
	}
	r := h.do("GET", "/v1/jobs", "another-bad", "", map[string]string{"X-Forwarded-For": "1.2.3.4"})
	if r.Code != 429 {
		t.Fatalf("anonymous bounded: %d", r.Code)
	}
	if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 200 {
		t.Fatalf("valid principal: %d", r.Code)
	}
	if len(h.srv.admission.principals) != 3 {
		t.Fatal("untrusted input grew admission map")
	}
	if r := h.do("GET", "/v1/workers", client2Token, "", nil); r.Code != 403 {
		t.Fatalf("authorization bypassed: %d", r.Code)
	}
}

func TestRateLimitClassesAndExistingStreams(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.RateLimitRPM = 10 })
	p := &principal{name: "client"}
	req := httptest.NewRequest("GET", "/", nil)
	for _, rt := range []routeSpec{{pattern: "/v1/jobs"}, {pattern: "/v1/booru/posts/{post_id}/media/{variant}"}, {pattern: "/v1/jobs/{id}/events", stream: true}} {
		if !h.srv.admit(httptest.NewRecorder(), req, rt, p) {
			t.Fatal("class shared another budget")
		}
		r := httptest.NewRecorder()
		if h.srv.admit(r, req, rt, p) || r.Code != 429 {
			t.Fatal("class not limited")
		}
	}
	// Admission only runs once at the route boundary; existing stream writes
	// remain governed by SSE limits, not a per-event request token.
	r := httptest.NewRecorder()
	if h.srv.admit(r, req, routeSpec{pattern: "/v1/jobs"}, &principal{name: "unconfigured"}) || r.Code != 401 {
		t.Fatal("unknown principal allocated")
	}
}

func TestRateLimitSessionSharesPrincipal(t *testing.T) {
	h := newS7a(t, func(o *Options) { sessionOpts(o); o.RateLimitRPM = 10 }, nil)
	cookie, _ := h.login(clientToken)
	if r := h.withCookie("GET", "/v1/jobs", cookie, "", nil); r.Code != 200 {
		t.Fatalf("cookie: %d", r.Code)
	}
	if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 429 {
		t.Fatalf("token bypassed cookie budget: %d", r.Code)
	}
}

func TestRateLimitDisabledAndValidation(t *testing.T) {
	h := newHarness(t, nil)
	for i := 0; i < 100; i++ {
		if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 200 {
			t.Fatalf("zero disabled: %d", r.Code)
		}
	}
	for _, rpm := range []int{-1, 600001} {
		o := testOptions()
		o.RateLimitRPM = rpm
		if err := o.Validate(); err == nil || !strings.Contains(err.Error(), "rate_limit_rpm") {
			t.Fatalf("invalid RPM %d: %v", rpm, err)
		}
	}
}
