package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestClassifiedFailure(t *testing.T) {
	var f *Failure
	if !errors.As(Classified(jobs.ClassResourcePressure, "busy", "capacity", nil), &f) ||
		f.Category != jobs.CategoryTransient || f.Class != jobs.ClassResourcePressure || f.Validate() != nil {
		t.Fatalf("resource pressure = %+v", f)
	}
	if !errors.As(Classified(jobs.ClassBlockedAuthPaymentConfig, "auth", "blocked", nil), &f) ||
		f.Category != jobs.CategoryPermanent || f.Validate() != nil {
		t.Fatalf("blocked = %+v", f)
	}
	if !errors.As(ClassifiedAfter(jobs.ClassTransient, "rate", "429", 3*time.Second, nil), &f) || f.RetryAfter != 3*time.Second {
		t.Fatalf("after = %+v", f)
	}
}
