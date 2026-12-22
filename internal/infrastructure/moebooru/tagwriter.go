package moebooru

// Tag writer (S5 writeback). Separate from the booru.Client port on
// purpose: the Client never writes tags outside an upload; only the
// writeback module constructs a TagWriter, and only when its mode allows
// sending.
//
// Upstream semantics (reports/writeback-spike.md):
//   - POST /post/update.json with post[old_tags] present merges:
//     new = (current + tags) - old_tags + (current & tags). old_tags="" is
//     purely additive; old_tags=<t> tags="" removes exactly t. Omitting
//     old_tags replaces the whole tag list, so this writer always sends it.
//   - Metatags and type prefixes inside tags mutate other fields or other
//     objects, so every tag is re-checked here to be a plain name.
//   - The stock image has no precondition and an unlocked merge. The
//     optional writeback guard (deploy/moebooru/booeluo_writeback_guard.rb)
//     adds a row lock, the top-level booeluo_expected_tags precondition
//     (409 booeluo_precondition_failed) and
//     GET /booeluo/writeback_capabilities.json.
//
// Outcomes: 200 with success=true is applied as far as the Booru reports
// (callers read back); 409 with the guard's reason after sending a
// precondition is ErrPreconditionFailed (nothing applied); 401/403
// ErrUnauthorized; 404 ErrNotFound; 420/422/424 ErrInvalidInput (refused);
// anything else, a malformed body or a transport error is ErrUncertain (the
// update may have been applied: reconcile, never resend blindly).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// ErrPreconditionFailed reports that the writeback guard refused an update
// because the post's tags differed from the expected set (nothing applied).
var ErrPreconditionFailed = booru.ErrPreconditionFailed

// guardParam is the writeback guard's precondition parameter.
const guardParam = "booeluo_expected_tags"

// guardReason is the guard's 409 reason.
const guardReason = "booeluo_precondition_failed"

// maxWriteTags bounds one update.
const maxWriteTags = 64

var plainTagRe = regexp.MustCompile(`^[a-z0-9_()!?'.][a-z0-9_()!?'.-]{0,99}$`)

// reservedTags are names Moebooru interprets as commands.
var reservedTags = map[string]bool{"hold": true, "unhold": true, "show": true, "hide": true, "q": true, "s": true, "e": true, "tagme": true}

// TagState is a post's tag view.
type TagState struct {
	PostID int64
	Tags   []string
	Change int64
	Status string
	Held   bool
}

// TagWriter performs tag-only updates through the Client's credentials and
// transport.
type TagWriter struct {
	c         *Client
	automatic bool
}

// NewTagWriter wraps c.
func NewTagWriter(c *Client) *TagWriter { return &TagWriter{c: c} }

// NewAutomaticTagWriter only uses the guard-v2 route. A stock/v1 server
// cannot ignore a precondition on that route: there is no unsafe fallback.
func NewAutomaticTagWriter(c *Client) *TagWriter { return &TagWriter{c: c, automatic: true} }

const automaticTagPath = "/booeluo/writeback_tags.json"

func (w *TagWriter) updatePath() string {
	if w.automatic {
		return automaticTagPath
	}
	return "/post/update.json"
}

// Instance returns the configured instance identity.
func (w *TagWriter) Instance() booru.InstanceID { return w.c.instance }

// ReadPost reads one post's tags, change, status and held flag (deleted
// posts included). booru.ErrNotFound when absent.
func (w *TagWriter) ReadPost(ctx context.Context, id int64) (TagState, error) {
	const op = "read post tags"
	if id <= 0 {
		return TagState{}, newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	raw, status, err := w.c.getPostJSON(ctx, op, "id:"+strconv.FormatInt(id, 10)+" deleted:all", 2, nil)
	if err != nil {
		return TagState{}, err
	}
	var list []struct {
		ID     int64  `json:"id"`
		Tags   string `json:"tags"`
		Change int64  `json:"change"`
		Status string `json:"status"`
		IsHeld bool   `json:"is_held"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return TagState{}, w.c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	for _, p := range list {
		if p.ID == id {
			return TagState{PostID: id, Tags: splitTags(p.Tags), Change: p.Change, Status: p.Status, Held: p.IsHeld}, nil
		}
	}
	return TagState{}, newError(booru.ErrNotFound, op, status, "post not found", nil)
}

// AddTags adds tags (old_tags=""), with the guard precondition when
// expected is non-nil.
func (w *TagWriter) AddTags(ctx context.Context, id int64, tags, expected []string) error {
	return w.update(ctx, "add tags", id, "", tags, expected)
}

// RemoveTags removes exactly tags (old_tags=<tags>, tags=""), with the guard
// precondition when expected is non-nil.
func (w *TagWriter) RemoveTags(ctx context.Context, id int64, tags, expected []string) error {
	return w.update(ctx, "remove tags", id, strings.Join(tags, " "), nil, expected)
}

func checkTags(op string, tags []string) error {
	if len(tags) == 0 || len(tags) > maxWriteTags {
		return newError(booru.ErrInvalidInput, op, 0, "tag count out of range", nil)
	}
	for _, t := range tags {
		if !plainTagRe.MatchString(t) || reservedTags[t] {
			return newError(booru.ErrInvalidInput, op, 0, "not a plain tag name", nil)
		}
	}
	return nil
}

func (w *TagWriter) update(ctx context.Context, op string, id int64, oldTags string, tags, expected []string) error {
	if w.automatic {
		if oldTags != "" || expected == nil {
			return newError(booru.ErrInvalidInput, op, 0, "automatic writes require additive tags and an expected set", nil)
		}
		v, err := w.GuardVersion(ctx)
		if err != nil {
			return err
		}
		if v < 2 {
			return newError(booru.ErrUnsupported, op, 0, "guard v2 is required", nil)
		}
	}
	if id <= 0 {
		return newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	if oldTags != "" {
		if err := checkTags(op, strings.Fields(oldTags)); err != nil {
			return err
		}
	} else if err := checkTags(op, tags); err != nil {
		return err
	}
	for _, t := range expected {
		// Expected tags are read from the Booru; refuse anything that
		// could not be a stored tag name (whitespace would split it).
		if t == "" || strings.ContainsAny(t, " \t\r\n") {
			return newError(booru.ErrInvalidInput, op, 0, "invalid expected tag", nil)
		}
	}
	form := url.Values{}
	form.Set("username", w.c.username)
	form.Set("api_key", w.c.apiKey)
	form.Set("id", strconv.FormatInt(id, 10))
	// Always present: without old_tags upstream replaces the tag list.
	form.Set("post[old_tags]", oldTags)
	form.Set("post[tags]", strings.Join(tags, " "))
	if expected != nil {
		e := append([]string(nil), expected...)
		sort.Strings(e)
		form.Set(guardParam, strings.Join(e, " "))
	}
	ctx, cancel := context.WithTimeout(ctx, w.c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, w.c.apiURL(w.updatePath(), nil).String(),
		strings.NewReader(form.Encode()))
	if err != nil {
		return w.c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := w.c.api.Do(hr)
	if err != nil {
		return w.c.fail(booru.ErrUncertain, op, 0, "request may have been applied", err)
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, w.c.maxResponse)
	var body struct {
		Success *bool  `json:"success"`
		Reason  string `json:"reason"`
	}
	parsed := rerr == nil && json.Unmarshal(raw, &body) == nil
	switch resp.StatusCode {
	case http.StatusOK:
		if parsed && body.Success != nil && *body.Success {
			return nil
		}
		return w.c.fail(booru.ErrUncertain, op, resp.StatusCode, "malformed response", nil)
	case http.StatusConflict:
		if expected != nil && parsed && body.Reason == guardReason {
			return w.c.fail(ErrPreconditionFailed, op, resp.StatusCode, "", nil)
		}
		return w.c.fail(booru.ErrUncertain, op, resp.StatusCode, "unexpected conflict", nil)
	case http.StatusUnauthorized, http.StatusForbidden:
		return w.c.fail(booru.ErrUnauthorized, op, resp.StatusCode, w.c.reason(raw), nil)
	case http.StatusNotFound:
		return w.c.fail(booru.ErrNotFound, op, resp.StatusCode, "", nil)
	case 420, http.StatusUnprocessableEntity, 424:
		return w.c.fail(booru.ErrInvalidInput, op, resp.StatusCode, w.c.reason(raw), nil)
	}
	return w.c.fail(booru.ErrUncertain, op, resp.StatusCode, "unexpected status", nil)
}

// GuardVersion reads GET /booeluo/writeback_capabilities.json: the guard
// version, or 0 when the endpoint is absent (stock image). No credentials
// are sent; the endpoint is static.
func (w *TagWriter) GuardVersion(ctx context.Context) (int, error) {
	const op = "writeback capabilities"
	ctx, cancel := context.WithTimeout(ctx, w.c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, w.c.apiURL("/booeluo/writeback_capabilities.json", nil).String(), nil)
	if err != nil {
		return 0, w.c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := w.c.api.Do(hr)
	if err != nil {
		return 0, w.c.fail(booru.ErrUnavailable, op, 0, "", err)
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, w.c.maxResponse)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return 0, nil
	case resp.StatusCode != http.StatusOK:
		if class := readStatusClass(resp.StatusCode); class != nil {
			return 0, w.c.fail(class, op, resp.StatusCode, "", nil)
		}
	case rerr != nil:
		return 0, w.c.fail(booru.ErrUnavailable, op, resp.StatusCode, "response", rerr)
	}
	var caps struct {
		Version      int    `json:"booeluo_writeback_guard"`
		AdditivePath string `json:"additive_path"`
		RowLock      bool   `json:"post_row_lock"`
		Param        string `json:"expected_tags_precondition"`
		Conflict     int    `json:"precondition_status"`
	}
	if err := json.Unmarshal(raw, &caps); err != nil {
		return 0, w.c.fail(booru.ErrUnsupported, op, resp.StatusCode, "malformed response", nil)
	}
	if caps.Version < 1 || !caps.RowLock || caps.Param != guardParam || caps.Conflict != http.StatusConflict {
		return 0, nil
	}
	if w.automatic && (caps.Version < 2 || caps.AdditivePath != automaticTagPath) {
		return 0, nil
	}
	return caps.Version, nil
}

// VerifyPrecondition sends a no-op update (old_tags="", tags="") with an
// expected set that cannot match (a random tag name that is not on the
// post) and requires ErrPreconditionFailed, then reads the post back and
// requires its tags unchanged. Call only after GuardVersion > 0: on a
// stock Booru the no-op is applied unconditionally (and rewrites the
// post's tag rows through the unlocked path).
func (w *TagWriter) VerifyPrecondition(ctx context.Context, id int64) error {
	const op = "verify precondition"
	before, err := w.ReadPost(ctx, id)
	if err != nil {
		return err
	}
	probe := "booeluo_cas_probe_" + strconv.FormatInt(id, 36) + "_" + strconv.FormatInt(before.Change, 36)
	expected := append(append([]string(nil), before.Tags...), probe)
	form := url.Values{}
	form.Set("username", w.c.username)
	form.Set("api_key", w.c.apiKey)
	form.Set("id", strconv.FormatInt(id, 10))
	form.Set("post[old_tags]", "")
	form.Set("post[tags]", "")
	sort.Strings(expected)
	form.Set(guardParam, strings.Join(expected, " "))
	rctx, cancel := context.WithTimeout(ctx, w.c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(rctx, http.MethodPost, w.c.apiURL(w.updatePath(), nil).String(),
		strings.NewReader(form.Encode()))
	if err != nil {
		return w.c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := w.c.api.Do(hr)
	if err != nil {
		return w.c.fail(booru.ErrUncertain, op, 0, "", err)
	}
	raw, _ := readLimited(resp.Body, w.c.maxResponse)
	drainClose(resp.Body)
	var body struct {
		Reason string `json:"reason"`
	}
	if resp.StatusCode != http.StatusConflict || json.Unmarshal(raw, &body) != nil || body.Reason != guardReason {
		return w.c.fail(booru.ErrUnsupported, op, resp.StatusCode, "mismatching precondition was not refused", nil)
	}
	after, err := w.ReadPost(ctx, id)
	if err != nil {
		return err
	}
	if strings.Join(after.Tags, " ") != strings.Join(before.Tags, " ") && !sameTags(after.Tags, before.Tags) {
		return w.c.fail(booru.ErrUnsupported, op, 0, "tags changed during the refused probe", nil)
	}
	return nil
}

func sameTags(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]string(nil), a...)
	y := append([]string(nil), b...)
	sort.Strings(x)
	sort.Strings(y)
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}
