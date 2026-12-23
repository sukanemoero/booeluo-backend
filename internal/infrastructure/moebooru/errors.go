package moebooru

import (
	"errors"
	"net/url"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// Error is an adapter error. It wraps exactly one booru.Err* class and,
// optionally, the underlying cause (a network, context or local read
// error). Its message names the operation and the request path only:
// never a query string, credential, request body or response body bytes.
type Error struct {
	// Class is one of the booru.Err* values.
	Class error
	// Op is the operation, e.g. "upload" or "GET /post.json".
	Op string
	// Status is the HTTP status code, 0 without a response.
	Status int
	msg    string
	cause  error
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("moebooru: ")
	b.WriteString(e.Op)
	b.WriteString(": ")
	b.WriteString(e.Class.Error())
	if e.msg != "" {
		b.WriteString(": ")
		b.WriteString(e.msg)
	}
	return b.String()
}

// Unwrap returns the class and the cause (if any).
func (e *Error) Unwrap() []error {
	if e.cause == nil {
		return []error{e.Class}
	}
	return []error{e.Class, e.cause}
}

// maxReasonBytes bounds an upstream "reason" quoted in an error.
const maxReasonBytes = 200

// newError builds an Error; msg is already sanitized and redacted.
func newError(class error, op string, status int, msg string, cause error) *Error {
	return &Error{Class: class, Op: op, Status: status, msg: msg, cause: cause}
}

// stripURL removes *url.Error wrappers: their message contains the full
// request URL, which carries the API key on authenticated reads.
func stripURL(err error) error {
	var ue *url.Error
	for errors.As(err, &ue) && ue.Err != nil {
		err = ue.Err
	}
	return err
}

// sanitize makes an upstream string safe to quote: bounded, single line,
// printable.
func sanitize(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	if len(s) > maxReasonBytes {
		s = s[:maxReasonBytes] + "..."
	}
	return strings.TrimSpace(s)
}

var _ error = (*Error)(nil)

// classes lists the booru error classes (for tests and the mock).
var classes = []error{booru.ErrInvalidInput, booru.ErrUnauthorized, booru.ErrNotFound, booru.ErrUnavailable,
	booru.ErrThrottled, booru.ErrUncertain, booru.ErrUnsupported, booru.ErrTooLarge, booru.ErrPreconditionFailed}

// ClassOf returns the booru.Err* class err wraps, or nil.
func ClassOf(err error) error {
	for _, c := range classes {
		if errors.Is(err, c) {
			return c
		}
	}
	return nil
}
