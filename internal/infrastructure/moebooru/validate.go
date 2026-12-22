package moebooru

import (
	"fmt"
	"path"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// Limits of upload fields checked before anything is sent.
const (
	maxTags        = 200
	maxTagBytes    = 128
	maxSourceBytes = 2048
	maxFileName    = 255
)

// metatagRe matches tags Moebooru interprets as commands when a post is
// created or a duplicate merges tags (Post::TagMethods at the pinned
// revision): commit_metatags handles hold, unhold, show, hide, +flag and
// source:<value>; commit_tags handles pool:, -pool:, rating:, parent:,
// child: and the bare ratings q, s, e. They could hold, hide or flag a
// post, rewrite its source, move it into a pool, reparent another post or
// change a rating, so the adapter refuses them.
var metatagRe = regexp.MustCompile(`(?i)^((?:-pool|pool|rating|parent|child|source):|[qse]$|hold$|unhold$|show$|hide$|\+flag$)`)

// tagAlteringChars are removed by Moebooru's Tag.scan_tags; a tag
// containing them would be stored differently from what was sent.
const tagAlteringChars = "%,"

var md5Re = regexp.MustCompile(`^[0-9a-f]{32}$`)

// ValidMD5 reports whether s is a lower-case hex MD5 digest.
func ValidMD5(s string) bool { return md5Re.MatchString(s) }

// ValidateUpload checks req against the adapter's rules (shared with the
// mock). maxBytes is the configured upload limit. The error wraps
// booru.ErrTooLarge or booru.ErrInvalidInput and names no field value.
func ValidateUpload(req booru.UploadRequest, maxBytes int64) error {
	inv := func(format string, a ...any) error {
		return newError(booru.ErrInvalidInput, "upload", 0, fmt.Sprintf(format, a...), nil)
	}
	switch {
	case req.Body == nil:
		return inv("no body")
	case req.Size <= 0:
		// Moebooru ignores an empty file and would then fetch an http(s)
		// source URL itself; never send one.
		return inv("size must be positive")
	case req.Size > maxBytes:
		return newError(booru.ErrTooLarge, "upload", 0, fmt.Sprintf("size %d exceeds the limit of %d bytes", req.Size, maxBytes), nil)
	}
	if len(req.Tags) > maxTags {
		return inv("at most %d tags", maxTags)
	}
	for i, t := range req.Tags {
		switch {
		case t == "" || len(t) > maxTagBytes || !utf8.ValidString(t):
			return inv("tag %d must be 1..%d bytes of UTF-8", i, maxTagBytes)
		case strings.IndexFunc(t, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0:
			return inv("tag %d contains whitespace or control characters", i)
		case metatagRe.MatchString(t):
			return inv("tag %d is a Moebooru metatag", i)
		case strings.ContainsAny(t, tagAlteringChars):
			return inv("tag %d contains %% or , (Moebooru would drop them)", i)
		}
	}
	switch req.Rating {
	case "", booru.RatingSafe, booru.RatingQuestionable, booru.RatingExplicit:
	default:
		return inv("rating must be s, q or e")
	}
	if len(req.Source) > maxSourceBytes || !utf8.ValidString(req.Source) ||
		strings.IndexFunc(req.Source, unicode.IsControl) >= 0 {
		return inv("source must be at most %d bytes of UTF-8 without control characters", maxSourceBytes)
	}
	if _, err := fileName(req.Filename); err != nil {
		return err
	}
	return nil
}

// fileName returns the multipart file name for name: its base name, or
// "upload" when empty (backslashes count as path separators). Names
// with control characters or quotes are refused.
func fileName(name string) (string, error) {
	if name == "" {
		return "upload", nil
	}
	base := path.Base(strings.ReplaceAll(name, "\\", "/"))
	if base == "." || base == "/" || base == ".." || len(base) > maxFileName || !utf8.ValidString(base) ||
		strings.IndexFunc(base, func(r rune) bool { return unicode.IsControl(r) || r == '"' }) >= 0 {
		return "", newError(booru.ErrInvalidInput, "upload", 0, "invalid file name", nil)
	}
	return base, nil
}

// ValidateIDs checks a GetPosts ID list and returns it without duplicates.
func ValidateIDs(ids []int64) ([]int64, error) {
	if len(ids) > booru.MaxPostsPerRequest {
		return nil, newError(booru.ErrInvalidInput, "get posts", 0, fmt.Sprintf("at most %d IDs", booru.MaxPostsPerRequest), nil)
	}
	seen := make(map[int64]bool, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, newError(booru.ErrInvalidInput, "get posts", 0, "post IDs must be positive", nil)
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, nil
}
