// Package ratelimit implements bounded, process-local HTTP admission control.
//
// This package is strictly process-local and MUST NOT be treated as a global
// distributed rate or concurrency limit. Distributed provider capacity,
// budget enforcement, and multi-replica quotas remain backed by PostgreSQL.
// It has no HTTP, identity-provider, persistence, or broker dependency.
package ratelimit

import (
	"errors"
	"math"
	"sync"
	"time"
)

// MaxRPM bounds operator input and floating-point arithmetic.
const MaxRPM = 600000

// Bucket is a concurrency-safe process-local token bucket. Zero RPM explicitly
// disables throttling. Denied requests do not reserve future capacity or spawn
// waiting goroutines.
type Bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// New creates one full bucket. Burst is bounded to at most one minute of traffic.
func New(rpm, burst int, now time.Time) (*Bucket, error) {
	if rpm < 0 || rpm > MaxRPM || burst < 1 || (rpm > 0 && burst > rpm) {
		return nil, errors.New("rate limit: invalid RPM or burst")
	}
	return &Bucket{rate: float64(rpm) / 60, burst: float64(burst), tokens: float64(burst), last: now}, nil
}

// Allow returns zero when one request is admitted, or the minimum retry delay.
// A clock moving backwards cannot mint tokens.
func (b *Bucket) Allow(now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rate == 0 {
		return 0
	}
	if now.After(b.last) {
		b.tokens = math.Min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return 0
	}
	return time.Duration(math.Ceil((1 - b.tokens) / b.rate * float64(time.Second)))
}
