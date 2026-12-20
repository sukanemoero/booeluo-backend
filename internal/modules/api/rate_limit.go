package api

import (
	"net/http"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo/internal/modules/ratelimit"
)

// Admission state is allocated only for configured, authenticated principals.
// Arbitrary tokens, IPs, job IDs and paths can never grow this map. Each
// principal has separate API, media and event-stream admission buckets.
// Sessions and bearer tokens for the same principal share the same buckets.
type admissionLimiter struct {
	principals map[string][3]*ratelimit.Bucket
	anonymous  *ratelimit.Bucket
}

func newAdmissionLimiter(rpm int, ps []PrincipalConfig, now time.Time) *admissionLimiter {
	if rpm == 0 {
		return nil
	}
	burst := max(1, min(120, rpm/10))
	a := &admissionLimiter{principals: make(map[string][3]*ratelimit.Bucket, len(ps))}
	a.anonymous, _ = ratelimit.New(rpm, burst, now)
	for _, p := range ps {
		var buckets [3]*ratelimit.Bucket
		for i := range buckets {
			buckets[i], _ = ratelimit.New(rpm, burst, now)
		}
		a.principals[p.Name] = buckets
	}
	return a
}

func (s *Server) admit(w http.ResponseWriter, r *http.Request, rt routeSpec, p *principal) bool {
	a := s.admission
	if a == nil || rt.pattern == "/health/live" || rt.pattern == "/health/ready" || rt.pattern == "/metrics" {
		return true
	}
	b := a.anonymous
	if p != nil {
		buckets, ok := a.principals[p.name]
		if !ok {
			s.writeError(w, r, errUnauthorized)
			return false
		}
		group := 0
		if rt.stream {
			group = 2
		} else if strings.Contains(rt.pattern, "/media/") {
			group = 1
		}
		b = buckets[group]
	}
	delay := b.Allow(s.opts.Now())
	if delay == 0 {
		return true
	}
	seconds := int((delay + time.Second - 1) / time.Second)
	w.Header().Set("Cache-Control", "no-store")
	s.writeError(w, r, &apiError{status: http.StatusTooManyRequests, code: "rate_limited", message: "request rate limit reached; retry later", retryAfter: max(1, seconds)})
	return false
}
