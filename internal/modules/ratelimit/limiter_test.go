package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBucket(t *testing.T) {
	now := time.Unix(1000, 0)
	b, err := New(60, 2, now)
	if err != nil {
		t.Fatal(err)
	}
	if b.Allow(now) != 0 || b.Allow(now) != 0 {
		t.Fatal("initial burst")
	}
	if got := b.Allow(now); got != time.Second {
		t.Fatalf("retry %s", got)
	}
	if got := b.Allow(now.Add(500 * time.Millisecond)); got != 500*time.Millisecond {
		t.Fatalf("partial refill %s", got)
	}
	if b.Allow(now.Add(time.Second)) != 0 {
		t.Fatal("refill")
	}
	if got := b.Allow(now.Add(-time.Hour)); got != time.Second {
		t.Fatalf("backward clock %s", got)
	}
	later := now.Add(time.Hour)
	if b.Allow(later) != 0 || b.Allow(later) != 0 || b.Allow(later) == 0 {
		t.Fatal("burst cap")
	}
}

func TestConcurrentAndDisabled(t *testing.T) {
	now := time.Unix(1000, 0)
	b, _ := New(600, 60, now)
	var n atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow(now) == 0 {
				n.Add(1)
			}
		}()
	}
	wg.Wait()
	if n.Load() != 60 {
		t.Fatalf("admitted %d", n.Load())
	}
	off, _ := New(0, 1, now)
	for i := 0; i < 1000; i++ {
		if off.Allow(now) != 0 {
			t.Fatal("disabled")
		}
	}
}

func TestInvalid(t *testing.T) {
	for _, v := range [][2]int{{-1, 1}, {MaxRPM + 1, 1}, {1, 0}, {1, 2}} {
		if _, err := New(v[0], v[1], time.Now()); err == nil {
			t.Fatalf("accepted %v", v)
		}
	}
}
