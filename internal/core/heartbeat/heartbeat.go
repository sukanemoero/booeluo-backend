// Package heartbeat defines the role heartbeat records behind the admin
// system health view (GET /v1/system/health) and the worker status (GET
// /v1/workers): every long-running role process (api, coordinator, outbox,
// worker-embedding) periodically records its own readiness report in
// PostgreSQL (table service_heartbeats, migration 0005) through the
// heartbeat writer of internal/runtime/heartbeat.
//
// A record carries fixed identifiers only: a random per-process instance
// ID (never a host name), the role, an optional operator-provided label,
// an optional build version, ready/not_ready/stopped and the readiness
// checks as name, required, status, code and duration. Error text, hosts,
// addresses and other details of a check stay in the role's own logs.
//
// Staleness and all timestamps are database time: a row not refreshed
// within its writer's stale_after is stale (the process is gone, hung or
// cut off from the database).
package heartbeat

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// Roles are the long-running roles that write heartbeats, in display
// order. The one-shot migrate never does.
var Roles = []string{"api", "coordinator", "outbox", "worker-embedding", "worker-ingestion", "worker-metadata",
	"worker-attributes", "worker-vision"}

// OptionalRoles are the roles a deployment may leave out: worker-ingestion
// and worker-metadata (the P1 storage and metadata plans, opt-in Compose
// profiles), worker-attributes and worker-vision (the p2 semantic plans,
// Compose profile semantic; migration 0017 admits their rows). A role
// without any recorded instance is "not deployed" and does not make the
// system failing; once an instance was recorded (ready, not ready, stale or
// stopped) the normal rules apply. Stale rows are deleted after
// health.retention, after which a long-dead optional worker reads as not
// deployed again. worker-embedding stays required (P0 behavior): a stack
// without it reports worker-embedding failing.
var OptionalRoles = []string{"worker-ingestion", "worker-metadata", "worker-attributes", "worker-vision"}

// Optional reports whether role is in OptionalRoles.
func Optional(role string) bool {
	for _, r := range OptionalRoles {
		if r == role {
			return true
		}
	}
	return false
}

// ValidRole reports whether role writes heartbeats.
func ValidRole(role string) bool {
	for _, r := range Roles {
		if r == role {
			return true
		}
	}
	return false
}

// Status is an instance's recorded state.
type Status string

// Instance states. Ready and NotReady mirror the role's readiness report;
// Stopped is written when graceful shutdown begins.
const (
	StatusReady    Status = "ready"
	StatusNotReady Status = "not_ready"
	StatusStopped  Status = "stopped"
)

// Bounds of a record (also enforced by CHECK constraints).
const (
	// MaxChecks bounds the checks of one record.
	MaxChecks = 32
	// MinStaleAfter and MaxStaleAfter bound a writer's stale_after.
	MinStaleAfter = 2 * time.Second
	MaxStaleAfter = time.Hour
)

// LabelPattern is the form of an operator-provided instance label.
var LabelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// VersionPattern is the form of a recorded build version.
var VersionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Check is one readiness check of a record: fixed identifiers and the
// check's duration only.
type Check struct {
	Name       string `json:"name"`
	Required   bool   `json:"required"`
	Status     string `json:"status"`
	Code       string `json:"code"`
	DurationMS int64  `json:"duration_ms"`
}

// FromReport maps a role's readiness report to a record status and its
// checks (at most MaxChecks, in registration order). Result.Err is never
// copied.
func FromReport(r health.Report) (Status, []Check) {
	st := StatusReady
	if !r.Ready() {
		st = StatusNotReady
	}
	out := make([]Check, 0, min(len(r.Checks), MaxChecks))
	for _, c := range r.Checks {
		if len(out) == MaxChecks {
			break
		}
		code := c.Result.Code
		if !health.CodePattern.MatchString(code) {
			code = "check_invalid"
		}
		out = append(out, Check{Name: c.Name, Required: c.Required, Status: string(c.Result.Status), Code: code,
			DurationMS: max(c.Result.Duration.Milliseconds(), 0)})
	}
	return st, out
}

// Beat is one heartbeat write.
type Beat struct {
	InstanceID string
	Role       string
	// Label is the optional health.instance_label ("" = none).
	Label string
	// Version is the optional build version ("" = unknown).
	Version string
	Status  Status
	Checks  []Check
	// StaleAfter is the writer's health.stale_after.
	StaleAfter time.Duration
}

// Validate checks a beat before it is written.
func (b Beat) Validate() error {
	var errs []error
	if !ValidInstanceID(b.InstanceID) {
		errs = append(errs, errors.New("heartbeat: instance id must be a lowercase UUID"))
	}
	if !ValidRole(b.Role) {
		errs = append(errs, fmt.Errorf("heartbeat: role %q does not write heartbeats", b.Role))
	}
	if b.Label != "" && !LabelPattern.MatchString(b.Label) {
		errs = append(errs, fmt.Errorf("heartbeat: label must match %s", LabelPattern))
	}
	if b.Version != "" && !VersionPattern.MatchString(b.Version) {
		errs = append(errs, fmt.Errorf("heartbeat: version must match %s", VersionPattern))
	}
	if b.Status != StatusReady && b.Status != StatusNotReady {
		errs = append(errs, fmt.Errorf("heartbeat: status %q must be ready or not_ready", b.Status))
	}
	if len(b.Checks) > MaxChecks {
		errs = append(errs, fmt.Errorf("heartbeat: at most %d checks", MaxChecks))
	}
	for _, c := range b.Checks {
		if !health.CodePattern.MatchString(c.Name) || !health.CodePattern.MatchString(c.Code) {
			errs = append(errs, errors.New("heartbeat: check names and codes must be fixed identifiers"))
			break
		}
		switch health.Status(c.Status) {
		case health.StatusOK, health.StatusDegraded, health.StatusFailing:
		default:
			errs = append(errs, fmt.Errorf("heartbeat: check status %q is invalid", c.Status))
		}
		if c.DurationMS < 0 {
			errs = append(errs, errors.New("heartbeat: check duration must not be negative"))
		}
	}
	if b.StaleAfter < MinStaleAfter || b.StaleAfter > MaxStaleAfter {
		errs = append(errs, fmt.Errorf("heartbeat: stale_after must be between %s and %s", MinStaleAfter, MaxStaleAfter))
	}
	return errors.Join(errs...)
}

// ValidInstanceID reports whether id is a lowercase canonical UUID.
func ValidInstanceID(id string) bool { return uuidPattern.MatchString(id) }

// NewInstanceID returns a random (version 4) UUID for one process.
func NewInstanceID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32], nil
}

// LeaseOwner is the step lease owner of a worker instance, so the leases
// it holds can be attributed to its heartbeat.
func LeaseOwner(role, instanceID string) string { return role + "-" + instanceID }

// Instance is a recorded instance as read back (database time).
type Instance struct {
	InstanceID string
	Role       string
	Label      string
	Version    string
	Status     Status
	Checks     []Check
	StaleAfter time.Duration
	StartedAt  time.Time
	LastSeenAt time.Time
	// StoppedAt is set for a stopped instance.
	StoppedAt *time.Time
	// Stale: not stopped and not refreshed within StaleAfter.
	Stale bool
}

// RoleSummary counts the instances of one role.
type RoleSummary struct {
	Role string
	// Ready and NotReady count fresh (not stale) instances.
	Ready    int
	NotReady int
	// Stale counts instances that stopped refreshing without a graceful
	// shutdown.
	Stale   int
	Stopped int
	// Truncated reports that the role has more instances than were
	// listed (the counts above still cover all of them).
	Truncated bool
}

// Deployed reports whether any instance of the role was recorded.
func (r RoleSummary) Deployed() bool { return r.Ready+r.NotReady+r.Stale+r.Stopped > 0 }

// Status is the role's overall state: failing without a fresh ready
// instance, degraded when a fresh instance is not ready, ok otherwise.
// Stale and stopped instances alone do not change it. An optional role
// that was never deployed (no instance recorded) is ok.
func (r RoleSummary) Status() health.Status {
	switch {
	case !r.Deployed() && Optional(r.Role):
		return health.StatusOK
	case r.Ready == 0:
		return health.StatusFailing
	case r.NotReady > 0:
		return health.StatusDegraded
	}
	return health.StatusOK
}

// Overview is the system health view: a summary per role (every role in
// Roles, also those without instances) and the instances, bounded per
// role.
type Overview struct {
	Roles     []RoleSummary
	Instances []Instance
	// Truncated reports that some role has more instances than were
	// listed (see RoleSummary.Truncated); the summaries always count all
	// of them.
	Truncated bool
	// At is the database time of the read.
	At time.Time
}

// Status is the system's overall state: the worst role status.
func (o Overview) Status() health.Status {
	st := health.StatusOK
	for _, r := range o.Roles {
		switch r.Status() {
		case health.StatusFailing:
			return health.StatusFailing
		case health.StatusDegraded:
			st = health.StatusDegraded
		}
	}
	return st
}

// Worker is a worker-embedding instance with the step leases it holds.
type Worker struct {
	Instance
	LeaseOwner  string
	ActiveSteps int
	// OldestStartedAt and LeaseExpiresAt are set while it holds leases.
	OldestStartedAt *time.Time
	LeaseExpiresAt  *time.Time
}
