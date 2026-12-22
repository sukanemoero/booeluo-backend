package api

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/modules/ratelimit"
)

// maxDynamicAdmissionSubjects caps the per-process dynamic OIDC principal
// admission table so authenticated subjects cannot cause unbounded memory
// growth. Unauthenticated callers never allocate entries and share one
// anonymous bucket. This limiter is strictly process-local HTTP admission
// control; it is NOT a global distributed rate or concurrency limit.
const maxDynamicAdmissionSubjects = 4096

type principalBuckets struct {
	buckets  [3]*ratelimit.Bucket
	lastSeen time.Time
	pinned   bool
}

type admissionLimiter struct {
	mu          sync.Mutex
	rpm         int
	burst       int
	maxDynamic  int
	principals  map[string]*principalBuckets
	dynamicUsed int
	anonymous   *ratelimit.Bucket
}

func newAdmissionLimiter(rpm int, ps []PrincipalConfig, now time.Time) *admissionLimiter {
	if rpm == 0 {
		return nil
	}
	burst := max(1, min(120, rpm/10))
	a := &admissionLimiter{
		rpm:        rpm,
		burst:      burst,
		maxDynamic: maxDynamicAdmissionSubjects,
		principals: make(map[string]*principalBuckets, len(ps)),
	}
	a.anonymous, _ = ratelimit.New(rpm, burst, now)
	for _, p := range ps {
		a.principals[p.Name] = a.newEntry(now, true)
	}
	return a
}

func (a *admissionLimiter) newEntry(now time.Time, pinned bool) *principalBuckets {
	var bs [3]*ratelimit.Bucket
	for i := range bs {
		bs[i], _ = ratelimit.New(a.rpm, a.burst, now)
	}
	return &principalBuckets{buckets: bs, lastSeen: now, pinned: pinned}
}

func (a *admissionLimiter) bucketFor(p *principal, group int, now time.Time) (*ratelimit.Bucket, bool) {
	if p == nil {
		return a.anonymous, true
	}
	if p.name == "" {
		return nil, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.principals[p.name]
	if ok {
		entry.lastSeen = now
		return entry.buckets[group], true
	}
	// Only verified OIDC / dynamic principals may allocate a dynamic slot.
	// Unknown static-mode principals are rejected fail-closed.
	if !p.dynamic {
		return nil, false
	}
	if a.dynamicUsed >= a.maxDynamic {
		var oldestKey string
		var oldestAt time.Time
		found := false
		for k, v := range a.principals {
			if v.pinned {
				continue
			}
			if !found || v.lastSeen.Before(oldestAt) {
				oldestKey, oldestAt, found = k, v.lastSeen, true
			}
		}
		if found {
			delete(a.principals, oldestKey)
			a.dynamicUsed--
		}
	}
	entry = a.newEntry(now, false)
	a.principals[p.name] = entry
	a.dynamicUsed++
	return entry.buckets[group], true
}

func (s *Server) admit(w http.ResponseWriter, r *http.Request, rt routeSpec, p *principal) bool {
	a := s.admission
	if a == nil || rt.pattern == "/health/live" || rt.pattern == "/health/ready" || rt.pattern == "/metrics" {
		return true
	}
	group := 0
	if rt.stream {
		group = 2
	} else if strings.Contains(rt.pattern, "/media/") {
		group = 1
	}
	now := s.opts.Now()
	b, ok := a.bucketFor(p, group, now)
	if !ok {
		s.writeError(w, r, errUnauthorized)
		return false
	}
	delay := b.Allow(now)
	if delay == 0 {
		return true
	}
	seconds := int((delay + time.Second - 1) / time.Second)
	w.Header().Set("Cache-Control", "no-store")
	s.writeError(w, r, &apiError{
		status:     http.StatusTooManyRequests,
		code:       "rate_limited",
		message:    "process-local request rate limit reached; retry later",
		retryAfter: max(1, seconds),
	})
	return false
}
