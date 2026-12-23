package moebooru

// Browser and Editor (S7a BFF) over the pinned upstream API
// (fc5b4e2810d799075cfc28b350d6a819ea8f3100):
//
//   - post.json (GET, v1 array; api_version=2&include_tags=1 for tag types):
//     native tag search with metatags; the page size is the limit parameter
//     unless the query carries limit: (callers refuse that metatag).
//   - tag/index.json?name=<prefix>*&order=count|name|date&limit=: tag
//     index; type is the numeric tag_type.
//   - pool/index.json?query=&page= (20 per page) and pool/show.json?id=
//     (metadata; its posts are read through post.json?tags=pool:<id>,
//     which keeps pool order and the v1 post format).
//   - favorite/list_users.json?id=: {"favorited_users": "a,b"}.
//   - post/update.json (POST, member): tags merged with post[old_tags]
//     semantics, post[rating], post[source]; the optional writeback guard
//     precondition booeluo_expected_tags.
//   - post/destroy.json (POST): soft delete (status deleted) when the
//     account may delete the post; a second call on a deleted post without
//     destroy=1 answers success "already deleted". destroy=1 (permanent) is
//     never sent.
//   - /history is HTML only at this revision: no history read exists.
//
// Credentials are query parameters on GETs and form fields on POSTs, as in
// the rest of the adapter; errors never contain them.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

var (
	_ booru.Browser = (*Client)(nil)
	_ booru.Editor  = (*Client)(nil)
)

// Upstream tag type codes (Tag::TYPES at the pinned revision).
var tagTypeNames = map[int]string{0: "general", 1: "artist", 3: "copyright", 4: "character", 5: "circle", 6: "faults"}

// apiBrowsePost adds the display fields to apiPost.
type apiBrowsePost struct {
	apiPost
	Score          int     `json:"score"`
	ParentID       *int64  `json:"parent_id"`
	HasChildren    bool    `json:"has_children"`
	IsHeld         bool    `json:"is_held"`
	IsRatingLocked bool    `json:"is_rating_locked"`
	SampleURL      *string `json:"sample_url"`
	PreviewURL     *string `json:"preview_url"`
	SampleWidth    int     `json:"sample_width"`
	SampleHeight   int     `json:"sample_height"`
	PreviewWidth   int     `json:"preview_width"`
	PreviewHeight  int     `json:"preview_height"`
}

func (p apiBrowsePost) browse() (booru.BrowsePost, error) {
	base, err := p.post()
	if err != nil {
		return booru.BrowsePost{}, err
	}
	out := booru.BrowsePost{Post: base, Score: p.Score, HasChildren: p.HasChildren, IsHeld: p.IsHeld,
		IsRatingLocked: p.IsRatingLocked, SampleWidth: p.SampleWidth, SampleHeight: p.SampleHeight,
		PreviewWidth: p.PreviewWidth, PreviewHeight: p.PreviewHeight}
	if p.ParentID != nil {
		out.ParentID = *p.ParentID
	}
	if base.Status != booru.PostDeleted {
		if p.SampleURL != nil {
			out.SampleURL = *p.SampleURL
		}
		if p.PreviewURL != nil {
			out.PreviewURL = *p.PreviewURL
		}
	}
	return out, nil
}

func (c *Client) parseBrowse(op string, status int, list []apiBrowsePost) ([]booru.BrowsePost, error) {
	out := make([]booru.BrowsePost, 0, len(list))
	for _, ap := range list {
		p, err := ap.browse()
		if err != nil {
			return nil, c.fail(booru.ErrUnsupported, op, status, "malformed post", err)
		}
		out = append(out, p)
	}
	return out, nil
}

// MaxBrowseLimit bounds one search page.
const MaxBrowseLimit = 100

// SearchPosts implements booru.Browser: post.json?tags=&page=&limit=<limit+1>.
func (c *Client) SearchPosts(ctx context.Context, q booru.PostQuery) (booru.PostPage, error) {
	const op = "search posts"
	if q.Limit < 1 || q.Limit > MaxBrowseLimit || q.Page < 1 || q.Page > 1000 || len(q.Tags) > 2048 {
		return booru.PostPage{}, newError(booru.ErrInvalidInput, op, 0, "page or limit out of range", nil)
	}
	// Upstream pages by limit; reading limit+1 from page offset would need
	// another page size, so the extra post is read from the next page's
	// first slot with a second, one-post request only when this page is
	// full.
	raw, status, err := c.getPostJSON(ctx, op, q.Tags, q.Limit, url.Values{"page": {strconv.Itoa(q.Page)}})
	if err != nil {
		return booru.PostPage{}, err
	}
	var list []apiBrowsePost
	if err := json.Unmarshal(raw, &list); err != nil {
		return booru.PostPage{}, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	if len(list) > q.Limit {
		list = list[:q.Limit]
	}
	posts, err := c.parseBrowse(op, status, list)
	if err != nil {
		return booru.PostPage{}, err
	}
	page := booru.PostPage{Posts: posts}
	if len(posts) == q.Limit && !strings.Contains(q.Tags, "order:random") {
		// Is there a post after this page? page*limit+1 with limit 1.
		next := q.Page*q.Limit + 1
		if next <= 1000*MaxBrowseLimit {
			raw, _, err := c.getPostJSON(ctx, op, q.Tags, 1, url.Values{"page": {strconv.Itoa(next)}})
			if err != nil {
				return booru.PostPage{}, err
			}
			var more []json.RawMessage
			if err := json.Unmarshal(raw, &more); err != nil {
				return booru.PostPage{}, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
			}
			page.HasMore = len(more) > 0
		}
	}
	return page, nil
}

// GetPost implements booru.Browser (v2 API with tag types).
func (c *Client) GetPost(ctx context.Context, id int64) (booru.BrowsePost, booru.TagTypes, error) {
	const op = "get post"
	if id <= 0 {
		return booru.BrowsePost{}, nil, newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	raw, status, err := c.getPostJSON(ctx, op, idQuery([]int64{id}), 1,
		url.Values{"api_version": {"2"}, "include_tags": {"1"}})
	if err != nil {
		return booru.BrowsePost{}, nil, err
	}
	var doc struct {
		Posts *[]apiBrowsePost            `json:"posts"`
		Tags  *map[string]json.RawMessage `json:"tags"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Posts == nil || doc.Tags == nil {
		return booru.BrowsePost{}, nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	posts, err := c.parseBrowse(op, status, *doc.Posts)
	if err != nil {
		return booru.BrowsePost{}, nil, err
	}
	for _, p := range posts {
		if p.ID != id {
			continue
		}
		types := booru.TagTypes{}
		for _, t := range p.Tags {
			v, ok := (*doc.Tags)[t]
			if !ok {
				continue
			}
			var ty *string
			if err := json.Unmarshal(v, &ty); err != nil {
				return booru.BrowsePost{}, nil, c.fail(booru.ErrUnsupported, op, status, "malformed tag type", nil)
			}
			if ty != nil {
				types[t] = *ty
			}
		}
		return p, types, nil
	}
	return booru.BrowsePost{}, nil, newError(booru.ErrNotFound, op, status, "post not found", nil)
}

// getJSON runs an authenticated GET {endpoint}{path} and returns the bounded
// body of a 200 response.
func (c *Client) getJSON(ctx context.Context, op, p string, q url.Values) ([]byte, int, error) {
	if q == nil {
		q = url.Values{}
	}
	q.Set("username", c.username)
	q.Set("api_key", c.apiKey)
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, c.apiURL(p, q).String(), nil)
	if err != nil {
		return nil, 0, c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := c.api.Do(hr)
	if err != nil {
		return nil, 0, c.fail(booru.ErrUnavailable, op, 0, "", err)
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, c.maxResponse)
	if resp.StatusCode == http.StatusNotFound {
		return nil, resp.StatusCode, newError(booru.ErrNotFound, op, resp.StatusCode, "", nil)
	}
	if class := readStatusClass(resp.StatusCode); class != nil {
		return nil, resp.StatusCode, c.fail(class, op, resp.StatusCode, c.reason(raw), nil)
	}
	if rerr != nil {
		if errors.Is(rerr, errTooLarge) {
			return nil, resp.StatusCode, c.fail(booru.ErrTooLarge, op, resp.StatusCode, "response too large", nil)
		}
		return nil, resp.StatusCode, c.fail(booru.ErrUnavailable, op, resp.StatusCode, "response", rerr)
	}
	return raw, resp.StatusCode, nil
}

var tagPrefixRe = regexp.MustCompile(`^[^\s*%\\]{0,100}$`)

// Tags implements booru.Browser: tag/index.json with a name prefix.
func (c *Client) Tags(ctx context.Context, q booru.TagQuery) ([]booru.Tag, error) {
	const op = "list tags"
	if q.Limit < 1 || q.Limit > 50 || !tagPrefixRe.MatchString(q.Prefix) {
		return nil, newError(booru.ErrInvalidInput, op, 0, "invalid tag query", nil)
	}
	order := q.Order
	switch order {
	case "", "count":
		order = "count"
	case "name", "date":
	default:
		return nil, newError(booru.ErrInvalidInput, op, 0, "invalid order", nil)
	}
	v := url.Values{"order": {order}, "limit": {strconv.Itoa(q.Limit)}}
	if q.Prefix != "" {
		// A name containing * is matched with LIKE as given (prefix
		// match); without it upstream matches anywhere in the name.
		v.Set("name", q.Prefix+"*")
	}
	raw, status, err := c.getJSON(ctx, op, "/tag/index.json", v)
	if err != nil {
		return nil, err
	}
	var list []struct {
		ID        int64  `json:"id"`
		Name      string `json:"name"`
		Count     int    `json:"count"`
		Type      int    `json:"type"`
		Ambiguous bool   `json:"ambiguous"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	if len(list) > q.Limit {
		list = list[:q.Limit]
	}
	out := make([]booru.Tag, 0, len(list))
	for _, t := range list {
		name, ok := tagTypeNames[t.Type]
		if !ok {
			name = strconv.Itoa(t.Type)
		}
		out = append(out, booru.Tag{ID: t.ID, Name: t.Name, Count: t.Count, Type: name, Ambiguous: t.Ambiguous})
	}
	return out, nil
}

type apiPool struct {
	ID          int64           `json:"id"`
	Name        string          `json:"name"`
	Description *string         `json:"description"`
	PostCount   int             `json:"post_count"`
	IsPublic    bool            `json:"is_public"`
	CreatedAt   json.RawMessage `json:"created_at"`
	UpdatedAt   json.RawMessage `json:"updated_at"`
}

// railsTime parses an upstream timestamp: an RFC 3339 string (Rails
// as_json) or Unix seconds.
func railsTime(raw json.RawMessage) time.Time {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UTC()
		}
		return time.Time{}
	}
	var n int64
	if json.Unmarshal(raw, &n) == nil && n > 0 {
		return time.Unix(n, 0).UTC()
	}
	return time.Time{}
}

func (p apiPool) pool() booru.Pool {
	out := booru.Pool{ID: p.ID, Name: p.Name, PostCount: p.PostCount, IsPublic: p.IsPublic,
		CreatedAt: railsTime(p.CreatedAt), UpdatedAt: railsTime(p.UpdatedAt)}
	if p.Description != nil {
		out.Description = *p.Description
	}
	return out
}

// Pools implements booru.Browser: pool/index.json (20 per page).
func (c *Client) Pools(ctx context.Context, query string, page int) ([]booru.Pool, error) {
	const op = "list pools"
	if page < 1 || page > 1000 || len(query) > 200 {
		return nil, newError(booru.ErrInvalidInput, op, 0, "invalid pool query", nil)
	}
	v := url.Values{"page": {strconv.Itoa(page)}}
	if query != "" {
		v.Set("query", query)
	}
	raw, status, err := c.getJSON(ctx, op, "/pool/index.json", v)
	if err != nil {
		return nil, err
	}
	var list []apiPool
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	if len(list) > 100 {
		list = list[:100]
	}
	out := make([]booru.Pool, 0, len(list))
	for _, p := range list {
		out = append(out, p.pool())
	}
	return out, nil
}

// Pool implements booru.Browser.
func (c *Client) Pool(ctx context.Context, id int64, page, limit int) (booru.Pool, booru.PostPage, error) {
	const op = "get pool"
	if id <= 0 {
		return booru.Pool{}, booru.PostPage{}, newError(booru.ErrInvalidInput, op, 0, "pool id must be positive", nil)
	}
	raw, status, err := c.getJSON(ctx, op, "/pool/show.json", url.Values{"id": {strconv.FormatInt(id, 10)}})
	if err != nil {
		if status >= 300 && status < 400 {
			// Upstream redirects to the pool index for an unknown pool.
			return booru.Pool{}, booru.PostPage{}, newError(booru.ErrNotFound, op, status, "pool not found", nil)
		}
		return booru.Pool{}, booru.PostPage{}, err
	}
	var p apiPool
	if err := json.Unmarshal(raw, &p); err != nil {
		return booru.Pool{}, booru.PostPage{}, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	if p.ID != id {
		// Upstream redirects (HTML) for an unknown pool; a JSON body with
		// another ID is not this pool.
		return booru.Pool{}, booru.PostPage{}, newError(booru.ErrNotFound, op, status, "pool not found", nil)
	}
	posts, err := c.SearchPosts(ctx, booru.PostQuery{Tags: "pool:" + strconv.FormatInt(id, 10), Page: page, Limit: limit})
	if err != nil {
		return booru.Pool{}, booru.PostPage{}, err
	}
	return p.pool(), posts, nil
}

// MaxFavoritedBy bounds FavoritedBy.
const MaxFavoritedBy = 200

// FavoritedBy implements booru.Browser.
func (c *Client) FavoritedBy(ctx context.Context, id int64) ([]string, error) {
	const op = "favorited by"
	if id <= 0 {
		return nil, newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	raw, status, err := c.getJSON(ctx, op, "/favorite/list_users.json", url.Values{"id": {strconv.FormatInt(id, 10)}})
	if err != nil {
		return nil, err
	}
	var doc struct {
		Users *string `json:"favorited_users"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Users == nil {
		return nil, c.fail(booru.ErrUnsupported, op, status, "malformed response", nil)
	}
	out := []string{}
	for _, u := range strings.Split(*doc.Users, ",") {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, u)
		}
	}
	return out, nil
}

// OpenMedia implements booru.Browser through OpenOriginal's same-origin,
// credential-free, bounded read.
func (c *Client) OpenMedia(ctx context.Context, p booru.BrowsePost, v booru.MediaVariant) (io.ReadCloser, error) {
	var u string
	switch v {
	case booru.MediaOriginal:
		u = p.FileURL
	case booru.MediaSample:
		u = p.SampleURL
	case booru.MediaPreview:
		u = p.PreviewURL
	default:
		return nil, newError(booru.ErrInvalidInput, "GET media", 0, "unknown variant", nil)
	}
	if p.Status == booru.PostDeleted || u == "" {
		return nil, newError(booru.ErrNotFound, "GET media", 0, "post has no such file", nil)
	}
	return c.OpenOriginal(ctx, booru.Post{ID: p.ID, FileURL: u})
}

// ---- Editor -------------------------------------------------------------------

// postForm runs an authenticated form POST and classifies the outcome like
// TagWriter.update.
func (c *Client) postForm(ctx context.Context, op, p string, form url.Values, guarded bool) error {
	form.Set("username", c.username)
	form.Set("api_key", c.apiKey)
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL(p, nil).String(), strings.NewReader(form.Encode()))
	if err != nil {
		return c.fail(booru.ErrInvalidInput, op, 0, "build request", nil)
	}
	hr.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("User-Agent", userAgent)
	resp, err := c.api.Do(hr)
	if err != nil {
		return c.fail(booru.ErrUncertain, op, 0, "request may have been applied", err)
	}
	defer drainClose(resp.Body)
	raw, rerr := readLimited(resp.Body, c.maxResponse)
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
		return c.fail(booru.ErrUncertain, op, resp.StatusCode, "malformed response", nil)
	case http.StatusConflict:
		if guarded && parsed && body.Reason == guardReason {
			return c.fail(booru.ErrPreconditionFailed, op, resp.StatusCode, "", nil)
		}
		return c.fail(booru.ErrUncertain, op, resp.StatusCode, "unexpected conflict", nil)
	case http.StatusUnauthorized, http.StatusForbidden:
		return c.fail(booru.ErrUnauthorized, op, resp.StatusCode, c.reason(raw), nil)
	case http.StatusNotFound:
		return c.fail(booru.ErrNotFound, op, resp.StatusCode, "", nil)
	case 420, http.StatusUnprocessableEntity, 424:
		return c.fail(booru.ErrInvalidInput, op, resp.StatusCode, c.reason(raw), nil)
	case 421, http.StatusTooManyRequests:
		return c.fail(booru.ErrThrottled, op, resp.StatusCode, "", nil)
	}
	return c.fail(booru.ErrUncertain, op, resp.StatusCode, "unexpected status", nil)
}

// UpdatePost implements booru.Editor: post/update.json with merge-semantics
// tag deltas (post[old_tags] is always present when tags are sent, so the
// tag list is never replaced), rating and source.
func (c *Client) UpdatePost(ctx context.Context, id int64, e booru.PostEdit) error {
	const op = "update post"
	if id <= 0 {
		return newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	for _, list := range [][]string{e.AddTags, e.RemoveTags} {
		if len(list) == 0 {
			continue
		}
		if err := checkTags(op, list); err != nil {
			return err
		}
	}
	for _, t := range e.AddTags {
		for _, r := range e.RemoveTags {
			if t == r {
				return newError(booru.ErrInvalidInput, op, 0, "a tag is both added and removed", nil)
			}
		}
	}
	if e.Rating != "" && e.Rating != booru.RatingSafe && e.Rating != booru.RatingQuestionable && e.Rating != booru.RatingExplicit {
		return newError(booru.ErrInvalidInput, op, 0, "invalid rating", nil)
	}
	if e.Source != nil && (len(*e.Source) > 1024 || strings.ContainsAny(*e.Source, "\x00\r\n")) {
		return newError(booru.ErrInvalidInput, op, 0, "invalid source", nil)
	}
	for _, t := range e.ExpectedTags {
		if t == "" || strings.ContainsAny(t, " \t\r\n") {
			return newError(booru.ErrInvalidInput, op, 0, "invalid expected tag", nil)
		}
	}
	tags := len(e.AddTags) > 0 || len(e.RemoveTags) > 0 || e.TouchTags
	if !tags && e.Rating == "" && e.Source == nil {
		return newError(booru.ErrInvalidInput, op, 0, "nothing to change", nil)
	}
	form := url.Values{}
	form.Set("id", strconv.FormatInt(id, 10))
	if tags {
		form.Set("post[old_tags]", strings.Join(e.RemoveTags, " "))
		form.Set("post[tags]", strings.Join(e.AddTags, " "))
	}
	if e.Rating != "" {
		form.Set("post[rating]", string(e.Rating))
	}
	if e.Source != nil {
		form.Set("post[source]", *e.Source)
	}
	guarded := e.ExpectedTags != nil
	if guarded {
		if !tags {
			return newError(booru.ErrInvalidInput, op, 0, "a guarded edit must send a tag delta", nil)
		}
		exp := append([]string(nil), e.ExpectedTags...)
		sort.Strings(exp)
		form.Set(guardParam, strings.Join(exp, " "))
	}
	return c.postForm(ctx, op, "/post/update.json", form, guarded)
}

// DeletePost implements booru.Editor: one post/destroy.json without
// destroy=1 (soft delete; "already deleted" is success).
func (c *Client) DeletePost(ctx context.Context, id int64, reason string) error {
	const op = "delete post"
	if id <= 0 {
		return newError(booru.ErrInvalidInput, op, 0, "post id must be positive", nil)
	}
	if reason == "" || len(reason) > 200 || strings.ContainsAny(reason, "\x00\r\n") {
		return newError(booru.ErrInvalidInput, op, 0, "invalid reason", nil)
	}
	form := url.Values{"id": {strconv.FormatInt(id, 10)}, "reason": {reason}}
	return c.postForm(ctx, op, "/post/destroy.json", form, false)
}

// GuardVersion implements booru.Editor (TagWriter.GuardVersion).
func (c *Client) GuardVersion(ctx context.Context) (int, error) {
	return NewTagWriter(c).GuardVersion(ctx)
}

// VerifyGuard implements booru.Editor (TagWriter.VerifyPrecondition).
func (c *Client) VerifyGuard(ctx context.Context, id int64) error {
	return NewTagWriter(c).VerifyPrecondition(ctx, id)
}
