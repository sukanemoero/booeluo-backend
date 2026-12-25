package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"
)

// CheckDir verifies at startup that dir, the value of a directory setting,
// is a directory this process can list. The error names the setting, its
// environment variable, the path, the cause and purpose (what to mount
// there), so an operator can act on it without knowing the adapter.
func CheckDir(setting, dir, purpose string) error {
	f, err := os.Open(dir)
	if err == nil {
		defer f.Close()
		var fi os.FileInfo
		if fi, err = f.Stat(); err == nil && !fi.IsDir() {
			err = syscall.ENOTDIR
		}
	}
	if err == nil {
		return nil
	}
	cause := err.Error()
	switch {
	case errors.Is(err, fs.ErrNotExist):
		cause = "does not exist"
	case errors.Is(err, fs.ErrPermission):
		cause = fmt.Sprintf("is not readable by uid %d", os.Geteuid())
	case errors.Is(err, syscall.ENOTDIR):
		cause = "is not a directory"
	}
	env := EnvPrefix + strings.ToUpper(strings.ReplaceAll(setting, ".", "_"))
	return &dirError{msg: fmt.Sprintf("%s: %q %s: mount %s there, or set %s (%s) to an existing directory",
		setting, dir, cause, purpose, setting, env), err: err}
}

// dirError keeps the cause for errors.Is without repeating it in the text.
type dirError struct {
	msg string
	err error
}

func (e *dirError) Error() string { return e.msg }
func (e *dirError) Unwrap() error { return e.err }
