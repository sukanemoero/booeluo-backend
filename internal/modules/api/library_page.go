package api

import (
	"encoding/base64"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func libraryReadAllowed(p *principal) bool {
	return !p.dynamic || slices.Contains(p.scopes, "backend.jobs.read") || slices.Contains(p.scopes, "backend.jobs.write")
}

func libraryPageLimit(q url.Values) (int, *apiError) {
	if !q.Has("limit") {
		return 20, nil
	}
	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit < 1 || limit > 100 {
		return 0, badRequest("invalid_parameter", "limit must be an integer between 1 and 100")
	}
	return limit, nil
}

func libraryCursorScope(p *principal, route string, filters ...string) string {
	fields := append([]string{"library-page.v1", route, p.name, strconv.FormatBool(p.admin)}, filters...)
	scope := jobs.RequestHash(fields...)
	return base64.RawURLEncoding.EncodeToString(scope[:])
}

func libraryCursor(scope, id string, revision int) *string {
	value := base64.RawURLEncoding.EncodeToString([]byte(scope + "." + id + "." + strconv.Itoa(revision)))
	return &value
}

func readLibraryCursor(q url.Values, scope string, revisionKey bool) (string, int, *apiError) {
	if !q.Has("cursor") {
		return "", 0, nil
	}
	invalid := badRequest("invalid_cursor", "cursor is malformed or belongs to another query")
	cursor := q.Get("cursor")
	if cursor == "" || len(cursor) > 512 {
		return "", 0, invalid
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != cursor {
		return "", 0, invalid
	}
	offset := strings.Split(string(raw), ".")
	if len(offset) != 3 || offset[0] != scope || !uuidRe.MatchString(offset[1]) {
		return "", 0, invalid
	}
	revision, err := strconv.Atoi(offset[2])
	if err != nil || revision < 0 || revision > maxRevision || (revision > 0) != revisionKey {
		return "", 0, invalid
	}
	return offset[1], revision, nil
}
