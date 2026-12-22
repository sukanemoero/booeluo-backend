package api

// S7a Booru BFF (/v1/booru/...): ordinary Booru operations through the
// Moebooru adapter, without any Processing data. Identity is the configured
// instance plus the external post ID. Reads are open to every authenticated
// principal (the Booru is the shared collection the service account reads);
// Processing links (asset IDs) are added only for assets the caller may
// read, and media of a post bound to a quarantined asset is refused to
// everyone. Edits follow api.booru.edits and the S5 rules: plain tag deltas
// only (merge semantics), a stale check against the post's change counter,
// the writeback guard precondition when guarded, no edit of a post frozen by
// an open writeback incident, and soft delete only (administrators; a post
// bound to an asset needs an open deletion intent).

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// UpstreamRevision is the pinned Moebooru revision the adapter follows.
const UpstreamRevision = "fc5b4e2810d799075cfc28b350d6a819ea8f3100"

// Booru edit modes (config api.booru.edits).
const (
	BooruEditsOff       = "off"
	BooruEditsGuarded   = "guarded"
	BooruEditsUnguarded = "unguarded"
)

// BooruOptions configures the BFF.
type BooruOptions struct {
	// EditMode is off (default), guarded or unguarded.
	EditMode string
	// GuardTTL caches the detected writeback guard version (default 10m).
	GuardTTL time.Duration
}

func (o BooruOptions) mode() string {
	if o.EditMode == "" {
		return BooruEditsOff
	}
	return o.EditMode
}

func (o BooruOptions) validate() []error {
	switch o.mode() {
	case BooruEditsOff, BooruEditsGuarded, BooruEditsUnguarded:
		return nil
	}
	return []error{errors.New("api: booru edit mode must be off, guarded or unguarded")}
}

// PostLink is the Processing binding of a Booru post.
type PostLink = views.PostLink

// BooruLinks reads the Processing side of Booru posts
// (postgres.BooruLinkStore).
type BooruLinks interface {
	// Links returns the bindings of the given posts of instance (absent:
	// not bound).
	Links(ctx context.Context, v knowledge.Viewer, instance string, ids []int64) (map[int64]PostLink, error)
	// OpenIncident reports an open writeback incident (post frozen).
	OpenIncident(ctx context.Context, instance string, id int64) (bool, error)
	// DeletionGate reports whether the post is bound to any asset and, if
	// so, whether every bound asset has an open deletion intent.
	DeletionGate(ctx context.Context, instance string, id int64) (bound, intentOpen bool, err error)
}

var (
	errBooruNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "the Booru BFF is not enabled on this server"}
	errBFFUnavailable = &apiError{status: http.StatusServiceUnavailable, code: "booru_unavailable",
		message: "the Booru could not be reached; retry later", retryAfter: 5}
	errBooruThrottled = &apiError{status: http.StatusServiceUnavailable, code: "booru_throttled",
		message: "the Booru rate limit was reached; retry later", retryAfter: 10}
	errBooruForbidden   = newError(http.StatusForbidden, "booru_forbidden", "the Booru account may not perform this operation")
	errBooruRefused     = newError(http.StatusUnprocessableEntity, "booru_refused", "the Booru refused the request")
	errBooruUncertain   = newError(http.StatusBadGateway, "outcome_uncertain", "the Booru may or may not have applied the change; re-read the post before acting again")
	errBooruUnsupported = newError(http.StatusBadGateway, "booru_unsupported", "the Booru returned an unexpected response")
	errBooruTooLarge    = newError(http.StatusBadGateway, "booru_response_too_large", "the Booru response exceeded a configured limit")
	errPostNotFound     = newError(http.StatusNotFound, "not_found", "post not found")
	errStale            = newError(http.StatusConflict, "stale", "the post changed since it was read; re-read it and retry")
	errEditUnsupported  = newError(http.StatusConflict, "edit_unsupported", "this edit is not supported by this server's Booru configuration")
	errPostFrozen       = newError(http.StatusConflict, "post_frozen", "an open writeback incident freezes edits of this post")
	errPostDeleted      = newError(http.StatusConflict, "post_deleted", "the post is deleted")
	errRatingLocked     = newError(http.StatusConflict, "rating_locked", "the post's rating is locked")
	errIntentRequired   = newError(http.StatusConflict, "deletion_intent_required", "the post backs a Processing asset; record a deletion intent for it first")
	errMediaUnavailable = newError(http.StatusNotFound, "media_unavailable", "this media is not available")
)

func (s *Server) booruError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var e *apiError
	switch {
	case errors.Is(err, booru.ErrNotFound):
		e = errPostNotFound
	case errors.Is(err, booru.ErrPreconditionFailed):
		e = errStale
	case errors.Is(err, booru.ErrUncertain):
		e = errBooruUncertain
	case errors.Is(err, booru.ErrUnauthorized):
		e = errBooruForbidden
	case errors.Is(err, booru.ErrInvalidInput):
		e = errBooruRefused
	case errors.Is(err, booru.ErrThrottled):
		e = errBooruThrottled
	case errors.Is(err, booru.ErrTooLarge):
		e = errBooruTooLarge
	case errors.Is(err, booru.ErrUnsupported):
		e = errBooruUnsupported
	case errors.Is(err, booru.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		e = errBFFUnavailable
	default:
		s.storeError(w, r, op, err)
		return
	}
	s.log.Warn("booru operation failed", "request_id", requestID(r.Context()), "op", op, "code", e.code, "error", err)
	s.writeError(w, r, e)
}

// --- capabilities ----------------------------------------------------------------

type booruOp struct {
	Supported   bool   `json:"supported"`
	Reason      string `json:"reason,omitempty"`
	Concurrency string `json:"concurrency,omitempty"`
}

type booruCapsBody struct {
	InstanceID       string             `json:"instance_id"`
	Adapter          string             `json:"adapter"`
	UpstreamRevision string             `json:"upstream_revision"`
	EditMode         string             `json:"edit_mode"`
	GuardVersion     *int               `json:"guard_version,omitempty"`
	Operations       map[string]booruOp `json:"operations"`
}

// guardState caches the detected writeback guard.
type guardState struct {
	mu       sync.Mutex
	version  int
	checked  time.Time
	verified bool
}

func (s *Server) guardVersion(ctx context.Context) (int, error) {
	g := &s.guard
	ttl := s.opts.Booru.GuardTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.checked.IsZero() && s.opts.Now().Sub(g.checked) < ttl {
		return g.version, nil
	}
	v, err := s.st.BooruEditor.GuardVersion(ctx)
	if err != nil {
		return 0, err
	}
	if v != g.version {
		g.verified = false
	}
	g.version, g.checked = v, s.opts.Now()
	return v, nil
}

// editSupport computes the edit operations for caller p. A nil error with
// guardErr set means the guard could not be detected (reported, not
// fatal).
func (s *Server) editSupport(ctx context.Context, p *principal) (map[string]booruOp, int) {
	ops := map[string]booruOp{}
	mode := s.opts.Booru.mode()
	set := func(op booruOp) {
		for _, k := range []string{"edit_tags", "edit_rating", "edit_source", "delete"} {
			ops[k] = op
		}
	}
	guard := 0
	switch {
	case mode == BooruEditsOff || s.st.BooruEditor == nil:
		set(booruOp{Supported: false, Reason: "edits_disabled"})
	case mode == BooruEditsGuarded:
		v, err := s.guardVersion(ctx)
		guard = v
		if err != nil || v < 1 {
			set(booruOp{Supported: false, Reason: "guard_unavailable"})
		} else {
			set(booruOp{Supported: true, Concurrency: "guarded_precondition"})
		}
	default: // unguarded (refused by configuration in production)
		v, _ := s.guardVersion(ctx)
		guard = v
		set(booruOp{Supported: true, Concurrency: "best_effort_change_check"})
	}
	if d := ops["delete"]; d.Supported {
		d.Concurrency = "not_applicable"
		if !p.admin {
			d = booruOp{Supported: false, Reason: "admin_only"}
		}
		ops["delete"] = d
	}
	return ops, guard
}

func (s *Server) booruCapabilities(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	edit, guard := s.editSupport(r.Context(), p)
	ops := map[string]booruOp{
		"search":          {Supported: true},
		"post":            {Supported: true},
		"tags":            {Supported: true},
		"pools":           {Supported: true},
		"media":           {Supported: true},
		"favorites_read":  {Supported: true},
		"favorites_write": {Supported: false, Reason: "shared_service_account"},
		"history":         {Supported: false, Reason: "upstream_html_only"},
	}
	for k, v := range edit {
		ops[k] = v
	}
	body := booruCapsBody{InstanceID: string(s.st.Booru.Instance()), Adapter: "moebooru", UpstreamRevision: UpstreamRevision,
		EditMode: s.opts.Booru.mode(), Operations: ops}
	if s.opts.Booru.mode() != BooruEditsOff {
		body.GuardVersion = &guard
	}
	s.writeJSON(w, r, http.StatusOK, body)
}

// --- representations ---------------------------------------------------------------

type booruMediaView struct {
	Original string `json:"original,omitempty"`
	Sample   string `json:"sample,omitempty"`
	Preview  string `json:"preview,omitempty"`
}

type processingMetadataView struct {
	NSFW *contentrating.Metadata `json:"nsfw,omitempty"`
}

type processingLinkView struct {
	AssetID      string `json:"asset_id"`
	Revision     int    `json:"revision"`
	StorageState string `json:"storage_state,omitempty"`
	AssetPath    string `json:"asset_path"`
	Metadata     *processingMetadataView `json:"metadata,omitempty"`
}

type booruPostView struct {
	InstanceID      string              `json:"instance_id"`
	ID              int64               `json:"id"`
	Tags            []string            `json:"tags"`
	Rating          string              `json:"rating"`
	Status          string              `json:"status"`
	MD5             string              `json:"md5,omitempty"`
	FileExt         string              `json:"file_ext,omitempty"`
	FileSize        int64               `json:"file_size,omitempty"`
	Width           int                 `json:"width"`
	Height          int                 `json:"height"`
	SampleWidth     int                 `json:"sample_width,omitempty"`
	SampleHeight    int                 `json:"sample_height,omitempty"`
	PreviewWidth    int                 `json:"preview_width,omitempty"`
	PreviewHeight   int                 `json:"preview_height,omitempty"`
	Source          string              `json:"source"`
	Score           int                 `json:"score"`
	Change          int64               `json:"change"`
	ParentID        *int64              `json:"parent_id"`
	HasChildren     bool                `json:"has_children"`
	IsHeld          bool                `json:"is_held"`
	IsRatingLocked  bool                `json:"is_rating_locked"`
	CreatedAt       *string             `json:"created_at,omitempty"`
	UpdatedAt       *string             `json:"updated_at,omitempty"`
	Media           booruMediaView      `json:"media"`
	MediaRestricted string              `json:"media_restricted,omitempty"`
	Processing      *processingLinkView `json:"processing,omitempty"`
}

type booruPostDetailView struct {
	booruPostView
	TagTypes map[string]string  `json:"tag_types"`
	Edit     map[string]booruOp `json:"edit"`
}

func booruMediaPath(id int64, v booru.MediaVariant) string {
	return "/v1/booru/posts/" + strconv.FormatInt(id, 10) + "/media/" + string(v)
}

func newBooruPostView(instance string, p booru.BrowsePost, link *PostLink) booruPostView {
	tags := p.Tags
	if tags == nil {
		tags = []string{}
	}
	v := booruPostView{InstanceID: instance, ID: p.ID, Tags: tags, Rating: string(p.Rating), Status: string(p.Status),
		MD5: p.MD5, FileExt: p.FileExt, FileSize: p.FileSize, Width: p.Width, Height: p.Height,
		SampleWidth: p.SampleWidth, SampleHeight: p.SampleHeight, PreviewWidth: p.PreviewWidth, PreviewHeight: p.PreviewHeight,
		Source: p.Source, Score: p.Score, Change: p.Change, HasChildren: p.HasChildren, IsHeld: p.IsHeld,
		IsRatingLocked: p.IsRatingLocked, CreatedAt: optTime(p.CreatedAt), UpdatedAt: optTime(p.UpdatedAt)}
	if p.ParentID > 0 {
		pid := p.ParentID
		v.ParentID = &pid
	}
	switch {
	case link != nil && link.Quarantined:
		v.MediaRestricted = "quarantined"
	case p.Status == booru.PostDeleted:
		v.MediaRestricted = "deleted"
	default:
		if p.FileURL != "" {
			v.Media.Original = booruMediaPath(p.ID, booru.MediaOriginal)
		}
		if p.SampleURL != "" {
			v.Media.Sample = booruMediaPath(p.ID, booru.MediaSample)
		}
		if p.PreviewURL != "" {
			v.Media.Preview = booruMediaPath(p.ID, booru.MediaPreview)
		}
	}
	if link != nil && link.Visible && !link.Quarantined {
		v.Processing = &processingLinkView{AssetID: link.AssetID, Revision: link.Revision, StorageState: link.StorageState,
			AssetPath: "/v1/assets/" + link.AssetID}
		if p.Status != booru.PostDeleted && link.NSFW != nil && link.NSFW.Valid() {
			v.Processing.Metadata = &processingMetadataView{NSFW: link.NSFW}
		}
	}
	return v
}

func (s *Server) postLinks(ctx context.Context, p *principal, ids []int64) (map[int64]PostLink, error) {
	if s.st.BooruLinks == nil || len(ids) == 0 {
		return map[int64]PostLink{}, nil
	}
	return s.st.BooruLinks.Links(ctx, viewer(p), string(s.st.Booru.Instance()), ids)
}

// --- GET /v1/booru/posts ----------------------------------------------------------------

var booruSorts = []string{"id_desc", "id", "score", "score_asc", "mpixels", "mpixels_asc", "landscape", "portrait",
	"change", "change_desc", "random"}

// MaxBooruQueryTerms bounds a native tag query.
const MaxBooruQueryTerms = 32

func splitQuery(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		switch r {
		case ' ', '\t', '\n', '\v', '\f', '\r':
			return true
		}
		return false
	})
}

// buildTagQuery validates the native query and appends the sort metatag.
// buildTagQuery validates a native tag query. md5: is refused for
// non-administrators: an exact content lookup would tell a client that
// someone else stored the same image (the duplicate-post oracle closed in
// docs/security.md); browsing the shared collection remains possible.
func buildTagQuery(tags, sort string, admin bool) (string, *apiError) {
	if len(tags) > 1024 || strings.ContainsAny(tags, "\x00") {
		return "", badRequest("invalid_query", "tags must be at most 1024 bytes")
	}
	terms := splitQuery(tags)
	if len(terms) > MaxBooruQueryTerms {
		return "", badRequest("invalid_query", "at most 32 search terms are allowed")
	}
	for _, t := range terms {
		lt := strings.ToLower(strings.TrimLeft(t, "-~"))
		if strings.HasPrefix(lt, "limit:") {
			return "", badRequest("invalid_query", "the limit: metatag is not allowed; use the limit parameter")
		}
		if !admin && strings.HasPrefix(lt, "md5:") {
			return "", badRequest("invalid_query", "the md5: metatag is reserved to administrators")
		}
		if sort != "" && strings.HasPrefix(lt, "order:") {
			return "", badRequest("invalid_query", "use either the sort parameter or an order: metatag")
		}
	}
	if sort != "" {
		if !slices.Contains(booruSorts, sort) {
			return "", badRequest("invalid_parameter", "unknown sort")
		}
		terms = append(terms, "order:"+sort)
	}
	return strings.Join(terms, " "), nil
}

func intParam(q map[string][]string, name string, def, lo, hi int) (int, *apiError) {
	vs, ok := q[name]
	if !ok {
		return def, nil
	}
	n, err := strconv.Atoi(vs[0])
	if err != nil || n < lo || n > hi {
		return 0, badRequest("invalid_parameter", name+" must be an integer between "+strconv.Itoa(lo)+" and "+strconv.Itoa(hi))
	}
	return n, nil
}

type booruPageBody struct {
	InstanceID string          `json:"instance_id"`
	Query      string          `json:"query"`
	Page       int             `json:"page"`
	Limit      int             `json:"limit"`
	HasMore    bool            `json:"has_more"`
	Posts      []booruPostView `json:"posts"`
}

func (s *Server) listBooruPosts(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "tags", "sort", "page", "limit")
	}
	var page, limit int
	var tags string
	if e == nil {
		page, e = intParam(q, "page", 1, 1, 1000)
	}
	if e == nil {
		limit, e = intParam(q, "limit", 40, 1, 100)
	}
	if e == nil {
		tags, e = buildTagQuery(q.Get("tags"), q.Get("sort"), p.admin)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	res, err := s.st.Booru.SearchPosts(r.Context(), booru.PostQuery{Tags: tags, Page: page, Limit: limit})
	if err != nil {
		s.booruError(w, r, "search posts", err)
		return
	}
	s.writePostPage(w, r, p, tags, page, limit, res)
}

func (s *Server) writePostPage(w http.ResponseWriter, r *http.Request, p *principal, query string, page, limit int, res booru.PostPage) {
	ids := make([]int64, len(res.Posts))
	for i, bp := range res.Posts {
		ids[i] = bp.ID
	}
	links, err := s.postLinks(r.Context(), p, ids)
	if err != nil {
		s.storeError(w, r, "booru links", err)
		return
	}
	inst := string(s.st.Booru.Instance())
	out := booruPageBody{InstanceID: inst, Query: query, Page: page, Limit: limit, HasMore: res.HasMore,
		Posts: make([]booruPostView, 0, len(res.Posts))}
	for _, bp := range res.Posts {
		var l *PostLink
		if v, ok := links[bp.ID]; ok {
			l = &v
		}
		out.Posts = append(out.Posts, newBooruPostView(inst, bp, l))
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// --- GET /v1/booru/posts/{post_id} ------------------------------------------------------

func postIDParam(r *http.Request, name string) (int64, bool) {
	v := r.PathValue(name)
	if v == "" || len(v) > 16 || v[0] == '0' {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	return n, err == nil && n > 0 && n <= 1<<53-1
}

func (s *Server) postDetail(ctx context.Context, p *principal, id int64) (booruPostDetailView, *PostLink, error) {
	bp, types, err := s.st.Booru.GetPost(ctx, id)
	if err != nil {
		return booruPostDetailView{}, nil, err
	}
	links, err := s.postLinks(ctx, p, []int64{id})
	if err != nil {
		return booruPostDetailView{}, nil, err
	}
	var l *PostLink
	if v, ok := links[id]; ok {
		l = &v
	}
	if types == nil {
		types = booru.TagTypes{}
	}
	edit, _ := s.editSupport(ctx, p)
	if bp.Status == booru.PostDeleted {
		for k, v := range edit {
			if v.Supported {
				edit[k] = booruOp{Supported: false, Reason: "post_deleted"}
			}
		}
	}
	if bp.IsRatingLocked && edit["edit_rating"].Supported {
		edit["edit_rating"] = booruOp{Supported: false, Reason: "rating_locked"}
	}
	return booruPostDetailView{booruPostView: newBooruPostView(string(s.st.Booru.Instance()), bp, l),
		TagTypes: map[string]string(types), Edit: edit}, l, nil
}

func (s *Server) getBooruPost(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "post_id")
	if !ok {
		s.writeError(w, r, errPostNotFound)
		return
	}
	d, _, err := s.postDetail(r.Context(), p, id)
	if err != nil {
		s.booruError(w, r, "get post", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, d)
}

// --- PATCH /v1/booru/posts/{post_id} ------------------------------------------------------

type postEditRequest struct {
	ExpectedChange *int64   `json:"expected_change"`
	AddTags        []string `json:"add_tags"`
	RemoveTags     []string `json:"remove_tags"`
	Rating         *string  `json:"rating"`
	Source         *string  `json:"source"`
}

var plainTagRe = regexp.MustCompile(`^[a-z0-9_()!?'.][a-z0-9_()!?'.-]{0,99}$`)

// reservedTags are names Moebooru interprets as commands in a tag list.
var reservedTags = map[string]bool{"hold": true, "unhold": true, "show": true, "hide": true, "flag": true,
	"q": true, "s": true, "e": true, "tagme": true}

func checkEditTags(list []string) *apiError {
	if len(list) > 64 {
		return badRequest("invalid_tags", "at most 64 tags per edit")
	}
	seen := map[string]bool{}
	for _, t := range list {
		if !plainTagRe.MatchString(t) || reservedTags[t] || seen[t] {
			return badRequest("invalid_tags", "tags must be distinct plain tag names (no metatags, prefixes or reserved words)")
		}
		seen[t] = true
	}
	return nil
}

func (s *Server) requireEditable(ctx context.Context, op string, p *principal) (*apiError, bool) {
	edit, _ := s.editSupport(ctx, p)
	if o := edit[op]; !o.Supported {
		if o.Reason == "admin_only" {
			return errForbidden, false
		}
		return errEditUnsupported, false
	}
	return nil, s.opts.Booru.mode() == BooruEditsGuarded
}

func (s *Server) editBooruPost(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "post_id")
	if !ok {
		s.writeError(w, r, errPostNotFound)
		return
	}
	var req postEditRequest
	if e := s.decodeJSON(w, r, &req); e != nil {
		s.writeError(w, r, e)
		return
	}
	if req.ExpectedChange == nil || *req.ExpectedChange < 0 {
		s.writeError(w, r, badRequest("invalid_argument", "expected_change is required"))
		return
	}
	for _, list := range [][]string{req.AddTags, req.RemoveTags} {
		if e := checkEditTags(list); e != nil {
			s.writeError(w, r, e)
			return
		}
	}
	for _, a := range req.AddTags {
		if slices.Contains(req.RemoveTags, a) {
			s.writeError(w, r, badRequest("invalid_tags", "a tag cannot be both added and removed"))
			return
		}
	}
	edit := booru.PostEdit{AddTags: req.AddTags, RemoveTags: req.RemoveTags, Source: req.Source}
	if req.Rating != nil {
		switch booru.Rating(*req.Rating) {
		case booru.RatingSafe, booru.RatingQuestionable, booru.RatingExplicit:
			edit.Rating = booru.Rating(*req.Rating)
		default:
			s.writeError(w, r, badRequest("invalid_argument", "rating must be s, q or e"))
			return
		}
	}
	if req.Source != nil && (len(*req.Source) > 1024 || strings.ContainsAny(*req.Source, "\x00\r\n")) {
		s.writeError(w, r, badRequest("invalid_argument", "source must be one line of at most 1024 bytes"))
		return
	}
	needed := []string{}
	if len(req.AddTags)+len(req.RemoveTags) > 0 {
		needed = append(needed, "edit_tags")
	}
	if req.Rating != nil {
		needed = append(needed, "edit_rating")
	}
	if req.Source != nil {
		needed = append(needed, "edit_source")
	}
	if len(needed) == 0 {
		s.writeError(w, r, badRequest("invalid_argument", "nothing to change"))
		return
	}
	guarded := false
	for _, op := range needed {
		e, g := s.requireEditable(r.Context(), op, p)
		if e != nil {
			s.writeError(w, r, e)
			return
		}
		guarded = g
	}
	ctx := r.Context()
	inst := string(s.st.Booru.Instance())
	if s.st.BooruLinks != nil {
		frozen, err := s.st.BooruLinks.OpenIncident(ctx, inst, id)
		if err != nil {
			s.storeError(w, r, "booru incident", err)
			return
		}
		if frozen {
			s.writeError(w, r, errPostFrozen)
			return
		}
	}
	cur, _, err := s.st.Booru.GetPost(ctx, id)
	if err != nil {
		s.booruError(w, r, "read post", err)
		return
	}
	switch {
	case cur.Status == booru.PostDeleted:
		s.writeError(w, r, errPostDeleted)
		return
	case cur.Change != *req.ExpectedChange:
		s.writeError(w, r, errStale)
		return
	case edit.Rating != "" && cur.IsRatingLocked && edit.Rating != cur.Rating:
		s.writeError(w, r, errRatingLocked)
		return
	}
	if guarded {
		if e := s.verifyGuard(ctx, id); e != nil {
			s.writeError(w, r, e)
			return
		}
		edit.ExpectedTags = append([]string{}, cur.Tags...)
		edit.TouchTags = true
	}
	s.log.Info("booru post edit", "request_id", requestID(ctx), "principal", p.name, "post_id", id,
		"add", len(edit.AddTags), "remove", len(edit.RemoveTags), "rating", edit.Rating != "", "source", edit.Source != nil,
		"guarded", guarded)
	if err := s.st.BooruEditor.UpdatePost(ctx, id, edit); err != nil {
		s.booruError(w, r, "update post", err)
		return
	}
	d, _, err := s.postDetail(ctx, p, id)
	if err != nil {
		s.booruError(w, r, "read back post", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, d)
}

// verifyGuard actively verifies the guard once per detected version.
func (s *Server) verifyGuard(ctx context.Context, id int64) *apiError {
	g := &s.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.verified {
		return nil
	}
	if err := s.st.BooruEditor.VerifyGuard(ctx, id); err != nil {
		s.log.Warn("booru writeback guard verification failed", "request_id", requestID(ctx), "error", err)
		return errEditUnsupported
	}
	g.verified = true
	return nil
}

// --- DELETE /v1/booru/posts/{post_id} -----------------------------------------------------

func (s *Server) deleteBooruPost(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "post_id")
	if !ok {
		s.writeError(w, r, errPostNotFound)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "reason")
	}
	if e == nil {
		e = s.requireEmptyBody(w, r)
	}
	reason := q.Get("reason")
	if e == nil && (reason == "" || len(reason) > 200 || strings.ContainsAny(reason, "\x00\r\n")) {
		e = badRequest("invalid_argument", "reason is required (one line, at most 200 bytes)")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	if e, _ := s.requireEditable(r.Context(), "delete", p); e != nil {
		s.writeError(w, r, e)
		return
	}
	ctx := r.Context()
	cur, _, err := s.st.Booru.GetPost(ctx, id)
	if err != nil {
		s.booruError(w, r, "read post", err)
		return
	}
	if cur.Status != booru.PostDeleted {
		if s.st.BooruLinks == nil {
			s.writeError(w, r, errIntentRequired)
			return
		}
		bound, open, err := s.st.BooruLinks.DeletionGate(ctx, string(s.st.Booru.Instance()), id)
		if err != nil {
			s.storeError(w, r, "deletion gate", err)
			return
		}
		if bound && !open {
			s.writeError(w, r, errIntentRequired)
			return
		}
		s.log.Info("booru post delete", "request_id", requestID(ctx), "principal", p.name, "post_id", id, "bound", bound)
		if err := s.st.BooruEditor.DeletePost(ctx, id, reason); err != nil {
			s.booruError(w, r, "delete post", err)
			return
		}
	}
	d, _, err := s.postDetail(ctx, p, id)
	if err != nil {
		s.booruError(w, r, "read back post", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, d)
}

// --- favorites, tags, pools -------------------------------------------------------------

func (s *Server) booruFavorites(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "post_id")
	if !ok {
		s.writeError(w, r, errPostNotFound)
		return
	}
	users, err := s.st.Booru.FavoritedBy(r.Context(), id)
	if err != nil {
		s.booruError(w, r, "favorited by", err)
		return
	}
	const max = 200
	truncated := len(users) > max
	if truncated {
		users = users[:max]
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"post_id": id, "users": users, "truncated": truncated})
}

type booruTagView struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Count     int    `json:"count"`
	Type      string `json:"type"`
	Ambiguous bool   `json:"ambiguous"`
}

func (s *Server) booruTags(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "q", "order", "limit")
	}
	var limit int
	if e == nil {
		limit, e = intParam(q, "limit", 10, 1, 50)
	}
	prefix := q.Get("q")
	if e == nil && (len(prefix) > 100 || strings.ContainsAny(prefix, "*%\\ \t\r\n\x00")) {
		e = badRequest("invalid_parameter", "q must be a tag name prefix without wildcards or whitespace")
	}
	order := q.Get("order")
	if e == nil && order != "" && order != "count" && order != "name" && order != "date" {
		e = badRequest("invalid_parameter", "order must be count, name or date")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	tags, err := s.st.Booru.Tags(r.Context(), booru.TagQuery{Prefix: prefix, Order: order, Limit: limit})
	if err != nil {
		s.booruError(w, r, "list tags", err)
		return
	}
	out := make([]booruTagView, 0, len(tags))
	for _, t := range tags {
		out = append(out, booruTagView(t))
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"tags": out})
}

type booruPoolView struct {
	ID          int64   `json:"id"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	PostCount   int     `json:"post_count"`
	IsPublic    bool    `json:"is_public"`
	CreatedAt   *string `json:"created_at,omitempty"`
	UpdatedAt   *string `json:"updated_at,omitempty"`
}

func newPoolView(p booru.Pool) booruPoolView {
	return booruPoolView{ID: p.ID, Name: p.Name, Description: p.Description, PostCount: p.PostCount, IsPublic: p.IsPublic,
		CreatedAt: optTime(p.CreatedAt), UpdatedAt: optTime(p.UpdatedAt)}
}

func (s *Server) booruPools(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "q", "page")
	}
	var page int
	if e == nil {
		page, e = intParam(q, "page", 1, 1, 1000)
	}
	if e == nil && (len(q.Get("q")) > 200 || strings.ContainsAny(q.Get("q"), "\x00\r\n")) {
		e = badRequest("invalid_parameter", "q must be one line of at most 200 bytes")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	pools, err := s.st.Booru.Pools(r.Context(), q.Get("q"), page)
	if err != nil {
		s.booruError(w, r, "list pools", err)
		return
	}
	out := make([]booruPoolView, 0, len(pools))
	for _, pl := range pools {
		out = append(out, newPoolView(pl))
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"page": page, "pools": out})
}

func (s *Server) booruPool(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "pool_id")
	if !ok {
		s.writeError(w, r, errNotFound)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "page")
	}
	var page int
	if e == nil {
		page, e = intParam(q, "page", 1, 1, 1000)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	const limit = 40
	pool, posts, err := s.st.Booru.Pool(r.Context(), id, page, limit)
	if err != nil {
		if errors.Is(err, booru.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.booruError(w, r, "get pool", err)
		return
	}
	ids := make([]int64, len(posts.Posts))
	for i, bp := range posts.Posts {
		ids[i] = bp.ID
	}
	links, err := s.postLinks(r.Context(), p, ids)
	if err != nil {
		s.storeError(w, r, "booru links", err)
		return
	}
	inst := string(s.st.Booru.Instance())
	views := make([]booruPostView, 0, len(posts.Posts))
	for _, bp := range posts.Posts {
		var l *PostLink
		if v, ok := links[bp.ID]; ok {
			l = &v
		}
		views = append(views, newBooruPostView(inst, bp, l))
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		booruPoolView
		Page    int             `json:"page"`
		HasMore bool            `json:"has_more"`
		Posts   []booruPostView `json:"posts"`
	}{newPoolView(pool), page, posts.HasMore, views})
}

var booruRouteTable = []routeSpec{
	{http.MethodGet, "/v1/booru", authClient, false, (*Server).booruCapabilities},
	{http.MethodGet, "/v1/booru/posts", authClient, false, (*Server).listBooruPosts},
	{http.MethodGet, "/v1/booru/posts/{post_id}", authClient, false, (*Server).getBooruPost},
	{http.MethodPatch, "/v1/booru/posts/{post_id}", authClient, false, (*Server).editBooruPost},
	{http.MethodDelete, "/v1/booru/posts/{post_id}", authAdmin, false, (*Server).deleteBooruPost},
	{http.MethodGet, "/v1/booru/posts/{post_id}/media/{variant}", authClient, true, (*Server).booruPostMedia},
	{http.MethodGet, "/v1/booru/posts/{post_id}/favorites", authClient, false, (*Server).booruFavorites},
	{http.MethodGet, "/v1/booru/tags", authClient, false, (*Server).booruTags},
	{http.MethodGet, "/v1/booru/pools", authClient, false, (*Server).booruPools},
	{http.MethodGet, "/v1/booru/pools/{pool_id}", authClient, false, (*Server).booruPool},
}
