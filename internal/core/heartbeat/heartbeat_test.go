package heartbeat

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// The mapping keeps fixed identifiers and durations only: no error text.
func TestFromReportNoLeakage(t *testing.T) {
	secret := errors.New("dial tcp 10.0.0.7:5432: password authentication failed for user booeluo at /run/secrets/pg")
	rep := health.Report{Status: health.StatusFailing, Checks: []health.CheckReport{
		{Name: "postgres", Required: true, Result: health.Result{Status: health.StatusFailing, Code: health.CodeDatabaseUnavailable,
			Duration: 1500 * time.Millisecond, Err: secret}},
		{Name: "staging", Required: false, Result: health.Result{Status: health.StatusDegraded, Code: "staging_low_space", Err: secret}},
		{Name: "weird", Required: false, Result: health.Result{Status: health.StatusOK, Code: "Not A Code: 10.0.0.7", Duration: -time.Second}},
	}}
	st, checks := FromReport(rep)
	if st != StatusNotReady || len(checks) != 3 {
		t.Fatalf("status %s checks %+v", st, checks)
	}
	want := Check{Name: "postgres", Required: true, Status: "failing", Code: "database_unavailable", DurationMS: 1500}
	if checks[0] != want || checks[2].Code != "check_invalid" || checks[2].DurationMS != 0 {
		t.Fatalf("checks = %+v", checks)
	}
	raw, _ := json.Marshal(checks)
	for _, leak := range []string{"10.0.0.7", "password", "secrets", "dial"} {
		if strings.Contains(string(raw), leak) {
			t.Fatalf("checks leak %q: %s", leak, raw)
		}
	}
	if st, _ := FromReport(health.Report{Status: health.StatusDegraded}); st != StatusReady {
		t.Fatalf("degraded report = %s, want ready", st)
	}
	// Bounded.
	var many health.Report
	for i := range MaxChecks + 3 {
		many.Checks = append(many.Checks, health.CheckReport{Name: fmt.Sprintf("c%d", i), Result: health.OK()})
	}
	if _, cs := FromReport(many); len(cs) != MaxChecks {
		t.Fatalf("%d checks, want %d", len(cs), MaxChecks)
	}
}

func TestBeatValidate(t *testing.T) {
	id, err := NewInstanceID()
	if err != nil || !ValidInstanceID(id) {
		t.Fatalf("instance id %q %v", id, err)
	}
	if other, _ := NewInstanceID(); other == id {
		t.Fatal("instance ids repeat")
	}
	ok := Beat{InstanceID: id, Role: "outbox", Status: StatusReady, StaleAfter: 30 * time.Second,
		Checks: []Check{{Name: "nats", Required: true, Status: "ok", Code: "ok"}}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Beat){
		"bad id":           func(b *Beat) { b.InstanceID = "host-1" },
		"upper id":         func(b *Beat) { b.InstanceID = strings.ToUpper(id) },
		"migrate role":     func(b *Beat) { b.Role = "migrate" },
		"bad label":        func(b *Beat) { b.Label = "host name" },
		"bad version":      func(b *Beat) { b.Version = "(devel)" },
		"stopped status":   func(b *Beat) { b.Status = StatusStopped },
		"bad check name":   func(b *Beat) { b.Checks[0].Name = "Postgres at 10.0.0.1" },
		"bad check code":   func(b *Beat) { b.Checks[0].Code = "connection refused" },
		"bad check status": func(b *Beat) { b.Checks[0].Status = "fine" },
		"negative ms":      func(b *Beat) { b.Checks[0].DurationMS = -1 },
		"stale too short":  func(b *Beat) { b.StaleAfter = time.Second },
		"stale too long":   func(b *Beat) { b.StaleAfter = 2 * time.Hour },
		"too many checks": func(b *Beat) {
			b.Checks = make([]Check, MaxChecks+1)
			for i := range b.Checks {
				b.Checks[i] = Check{Name: "c", Status: "ok", Code: "ok"}
			}
		},
	} {
		b := ok
		b.Checks = append([]Check(nil), ok.Checks...)
		mut(&b)
		if err := b.Validate(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if LeaseOwner("worker-embedding", id) != "worker-embedding-"+id {
		t.Fatal("lease owner")
	}
}

func TestOverviewStatus(t *testing.T) {
	all := func(rs ...RoleSummary) Overview { return Overview{Roles: rs} }
	for name, tc := range map[string]struct {
		ov   Overview
		want health.Status
	}{
		"all ready": {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "outbox", Ready: 2}), health.StatusOK},
		"stale and stopped only alongside ready": {all(RoleSummary{Role: "api", Ready: 1, Stale: 3, Stopped: 2}),
			health.StatusOK},
		"one not ready":  {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "outbox", Ready: 1, NotReady: 1}), health.StatusDegraded},
		"role missing":   {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "outbox"}), health.StatusFailing},
		"only stale":     {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "outbox", Stale: 1}), health.StatusFailing},
		"only not ready": {all(RoleSummary{Role: "api", NotReady: 1}), health.StatusFailing},
		"optional worker not deployed": {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "worker-ingestion"}),
			health.StatusOK},
		"embedding worker not deployed is failing (required)": {all(RoleSummary{Role: "api", Ready: 1},
			RoleSummary{Role: "worker-ingestion"}, RoleSummary{Role: "worker-embedding"}), health.StatusFailing},
		"optional worker died (stale)": {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "worker-ingestion", Stale: 1}),
			health.StatusFailing},
		"optional worker stopped": {all(RoleSummary{Role: "api", Ready: 1}, RoleSummary{Role: "worker-ingestion", Stopped: 1}),
			health.StatusFailing},
		"required role not deployed": {all(RoleSummary{Role: "coordinator"}), health.StatusFailing},
	} {
		if got := tc.ov.Status(); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

func TestOptionalRoles(t *testing.T) {
	for role, want := range map[string]bool{"worker-ingestion": true, "worker-embedding": false, "api": false,
		"coordinator": false, "outbox": false} {
		if got := Optional(role); got != want {
			t.Errorf("Optional(%q) = %v, want %v", role, got, want)
		}
	}
}
