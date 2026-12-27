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
