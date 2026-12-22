package staging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"syscall"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// Health check name and codes of the staging adapter.
const (
	CheckStaging = "staging"

	CodeStagingNotWritable = "staging_not_writable"
	CodeStagingQuotaLow    = "staging_quota_low"
	CodeStagingSpaceLow    = "staging_space_low"
)

// LowQuotaFraction is the remaining share of the quota below which the
// staging check reports staging_quota_low (degraded).
const LowQuotaFraction = 0.1

// NewCheck returns the "staging" checker: the staging directory accepts a
// new temporary file (failing with staging_not_writable otherwise); it is
// degraded with staging_quota_low when less than LowQuotaFraction of the
// quota is left, and with staging_space_low when the file system has less
// free space than the unused quota. The probe file uses the temporary file
// naming, so a probe left by a crash is removed by the cleanup loop.
func NewCheck(s *Store) health.Checker {
	return health.CheckFunc(CheckStaging, func(context.Context) health.Result {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return health.Failing(CodeStagingNotWritable, err)
		}
		name := TmpDir + "/" + hex.EncodeToString(b[:]) + ".part"
		f, err := s.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return health.Failing(CodeStagingNotWritable, err)
		}
		_, werr := f.Write([]byte{0})
		cerr := f.Close()
		rerr := s.root.Remove(name)
		if err := firstErr(werr, cerr, rerr); err != nil {
			return health.Failing(CodeStagingNotWritable, err)
		}
		u := s.Usage()
		left := u.Quota - u.Used - u.Reserved
		if float64(left) < LowQuotaFraction*float64(u.Quota) {
			return health.Degraded(CodeStagingQuotaLow, fmt.Errorf("%d of %d quota bytes left", left, u.Quota))
		}
		var st syscall.Statfs_t
		if err := syscall.Statfs(s.root.Name(), &st); err == nil {
			if free := int64(st.Bavail) * int64(st.Bsize); free < left { //nolint:gosec // block counts fit int64
				return health.Degraded(CodeStagingSpaceLow, fmt.Errorf("file system has %d bytes free, unused quota is %d", free, left))
			}
		}
		return health.OK()
	})
}

func firstErr(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}
