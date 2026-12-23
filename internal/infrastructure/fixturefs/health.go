package fixturefs

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// Health check names and codes of the input adapter.
const (
	CheckFixtures = "fixtures"
	CheckStaging  = "staging_inputs"

	CodeFixturesUnreadable = "fixtures_unreadable"
	CodeStagingUnreadable  = "staging_unreadable"
)

// NewDirCheck returns a checker named name that fails with code unless dir
// is a directory this process can list.
func NewDirCheck(name, dir, code string) health.Checker {
	return health.CheckFunc(name, func(context.Context) health.Result {
		f, err := os.Open(dir)
		if err != nil {
			return health.Failing(code, err)
		}
		defer f.Close()
		if _, err := f.Readdirnames(1); err != nil && !errors.Is(err, io.EOF) {
			return health.Failing(code, err)
		}
		return health.OK()
	})
}
