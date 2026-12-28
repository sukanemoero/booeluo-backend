package federation

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// MaterializedBinding is an internal compiler result, never an HTTP input.
type MaterializedBinding struct {
	Role string
	Profile jobs.Profile
	Space *vectors.Space
	Member *vectors.Member
}

// PreparedReprocess carries the verified receipt and server-compiled plan.
// It is internal to admission and never deserialized from an HTTP request.
type PreparedReprocess struct {
	Snapshot StoredSnapshot
	Plan jobs.Plan
	Bindings []MaterializedBinding
	NativeSource *NativeMediaSource
}
