package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRateLimitProcessLocalAdmission(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	h := newHarness(t, func(o *Options) {
		o.RateLimitRPM = 20 // burst = 2
		o.Now = func() time.Time { return now }
	})

	// Health and metrics bypass admission throttling.
	for i := 0; i < 10; i++ {
		if r := h.do("GET", "/health/live", "", "", nil); r.Code != 200 {
			t.Fatalf("health/live throttled: %d", r.Code)
		}
	}

	// Authenticated principal gets burst=2 on API class, then 429 with Retry-After.
	for i := 0; i < 2; i++ {
		if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 200 {
			t.Fatalf("request %d: %d", i, r.Code)
		}
	}
	r := h.do("GET", "/v1/jobs", clientToken, "", nil)
	if r.Code != http.StatusTooManyRequests || r.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 with Retry-After, got %d %q", r.Code, r.Header().Get("Retry-After"))
	}

	// Distinct principals do not exhaust each other's buckets.
	if r := h.do("GET", "/v1/jobs", adminToken, "", nil); r.Code != 200 {
		t.Fatalf("admin affected by client limit: %d", r.Code)
	}

	// Refill after elapsed time.
	now = now.Add(5 * time.Second)
	if r := h.do("GET", "/v1/jobs", clientToken, "", nil); r.Code != 200 {
		t.Fatalf("post-refill: %d", r.Code)
	}
}

func TestRateLimitDynamicSubjectsBoundedAndStaticRejected(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	h := newHarness(t, func(o *Options) {
		o.RateLimitRPM = 10 // burst = 1
		o.Now = func() time.Time { return now }
	})
	h.srv.admission.maxDynamic = 3

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	rt := routeSpec{pattern: "/v1/jobs"}

	// Unconfigured non-dynamic principal is rejected fail-closed.
	rec := httptest.NewRecorder()
	if h.srv.admit(rec, req, rt, &principal{name: "unconfigured"}) || rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown static principal admitted: code=%d", rec.Code)
	}

	// Verified dynamic OIDC subjects are admitted with bounded table eviction.
	for i := 0; i < 6; i++ {
		now = now.Add(time.Second)
		p := &principal{name: fmt.Sprintf("oidc:sub-%d", i), dynamic: true}
		rec = httptest.NewRecorder()
		if !h.srv.admit(rec, req, rt, p) {
			t.Fatalf("dynamic subject %d denied unexpectedly: %d", i, rec.Code)
		}
		// Second immediate request hits burst=1.
		rec = httptest.NewRecorder()
		if h.srv.admit(rec, req, rt, p) || rec.Code != http.StatusTooManyRequests {
			t.Fatalf("dynamic subject %d not limited: %d", i, rec.Code)
		}
	}
	if h.srv.admission.dynamicUsed != 3 {
		t.Fatalf("dynamic entries = %d, want bounded cap 3", h.srv.admission.dynamicUsed)
	}
}

func TestRateLimitDisabledAndValidation(t *testing.T) {
	h := newHarness(t, nil)
	for i := 0; i < 50; i++ {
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
