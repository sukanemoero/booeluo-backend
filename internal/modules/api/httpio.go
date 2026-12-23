package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// apiError is a safe client-facing error: an HTTP status, a stable code
// and a fixed message. Internal error text is never part of it.
type apiError struct {
	status  int
	code    string
	message string
	// retryAfter sets a Retry-After header (seconds) when positive.
	retryAfter int
}

func (e *apiError) Error() string { return e.code }

func newError(status int, code, message string) *apiError {
	return &apiError{status: status, code: code, message: message}
}

var (
	errUnauthorized     = newError(http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")
	errForbidden        = newError(http.StatusForbidden, "forbidden", "this principal may not use this endpoint")
	errRouteNotFound    = newError(http.StatusNotFound, "not_found", "no such endpoint")
	errMethodNotAllowed = newError(http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed for this endpoint")
	errJobNotFound      = newError(http.StatusNotFound, "job_not_found", "job not found")
	errInternal         = newError(http.StatusInternalServerError, "internal_error", "internal error; retry later or report the request ID")
	errUnavailable      = &apiError{status: http.StatusServiceUnavailable, code: "unavailable",
		message: "a dependency is temporarily unavailable; retry later", retryAfter: 1}
	errTimeout = &apiError{status: http.StatusServiceUnavailable, code: "timeout",
		message: "the request did not complete in time; retry later", retryAfter: 1}
	errBodyTooLarge    = newError(http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds the size limit")
	errMediaType       = newError(http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
	errUnexpectedBody  = newError(http.StatusBadRequest, "unexpected_body", "this endpoint takes no request body")
	errTooManyStreams  = &apiError{status: http.StatusServiceUnavailable, code: "too_many_streams", message: "event stream limit reached; retry later", retryAfter: 5}
	errShuttingDown    = &apiError{status: http.StatusServiceUnavailable, code: "shutting_down", message: "the server is shutting down; retry later", retryAfter: 1}
	errInvalidArgument = newError(http.StatusBadRequest, "invalid_argument", "the request is invalid")
)

func badRequest(code, message string) *apiError {
	return newError(http.StatusBadRequest, code, message)
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

func (s *Server) writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		s.log.Error("encode response", "request_id", requestID(r.Context()), "error", err)
		s.writeError(w, r, errInternal)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, e *apiError) {
	if e.retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.retryAfter))
	}
	s.writeJSON(w, r, e.status, errorBody{Error: errorDetail{Code: e.code, Message: e.message, RequestID: requestID(r.Context())}})
}

// storeError maps an unexpected store error to a safe response and logs
// the detail under the request ID. Domain errors with a route-specific
// meaning are mapped by the handlers before calling it.
func (s *Server) storeError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var e *apiError
	switch {
	case errors.Is(err, jobs.ErrRetryable):
		e = errUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		e = errTimeout
	case errors.Is(err, context.Canceled):
		// The client went away; nothing useful can be sent.
		e = errTimeout
	case errors.Is(err, jobs.ErrInvalidArgument):
		e = errInvalidArgument
	default:
		e = errInternal
	}
	level := s.log.Error
	if e != errInternal {
		level = s.log.Warn
	}
	level("store operation failed", "request_id", requestID(r.Context()), "op", op, "error", err)
	s.writeError(w, r, e)
}

// decodeJSON strictly decodes a single JSON object of at most
// MaxBodyBytes: Content-Type application/json, no unknown fields, no
// trailing data.
func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) *apiError {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" {
		return errMediaType
	}
	if r.ContentLength > s.opts.MaxBodyBytes {
		return errBodyTooLarge
	}
	body := http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return jsonError(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			if e := jsonError(err); e == errBodyTooLarge {
				return e
			}
		}
		return badRequest("invalid_json", "the body must be exactly one JSON object")
	}
	return nil
}

func jsonError(err error) *apiError {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		return errBodyTooLarge
	}
	var ute *json.UnmarshalTypeError
	if errors.As(err, &ute) {
		return badRequest("invalid_json", "a field has the wrong type")
	}
	if errors.Is(err, io.EOF) {
		return badRequest("invalid_json", "the body is empty")
	}
	if msg := err.Error(); len(msg) > 0 && containsUnknownField(msg) {
		return badRequest("unknown_field", "the body contains an unknown field")
	}
	return badRequest("invalid_json", "the body is not valid JSON")
}

func containsUnknownField(msg string) bool {
	const p = "json: unknown field "
	return len(msg) >= len(p) && msg[:len(p)] == p
}

// requireEmptyBody rejects a request body on endpoints that take none.
func (s *Server) requireEmptyBody(w http.ResponseWriter, r *http.Request) *apiError {
	if r.ContentLength == 0 || r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	n, err := io.Copy(io.Discard, io.LimitReader(http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes), 1))
	if err != nil {
		return jsonError(err)
	}
	if n > 0 {
		return errUnexpectedBody
	}
	return nil
}

// timestamp formats t in UTC RFC 3339 with sub-second precision.
func timestamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// optTimestamp formats an optional time (nil stays null).
func optTimestamp(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := timestamp(*t)
	return &s
}
