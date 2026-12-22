// Package mock is a deterministic in-memory booru.Client for tests of the
// ingestion and metadata modules. It follows the verified Moebooru
// behavior that matters to callers:
//
//   - a duplicate upload (same stored MD5) returns the existing post with
//     Duplicate set and merges the submitted tags into it (recorded in
//     TagMerges), also for deleted posts;
//   - the stored bytes may differ from the submitted bytes (Transform, e.g.
//     to emulate JPEG metadata stripping), and Post.MD5 is the MD5 of the
//     stored bytes;
//   - a new post may stay invisible to FindByMD5 for a number of lookups
//     (VisibilityDelay), as after a timeout upstream;
//   - injected faults (FailNext) include FaultUncertain, which creates the
//     post but returns booru.ErrUncertain;
//   - GetPostMetadata reports a type for every tag of the returned posts,
//     like upstream: the type set with SetTagType, "general" for a tag
//     without one (upstream's default for a tag without a type row), and no
//     type at all (upstream null) for a tag whose type was set to "";
//   - edits follow the behavior verified live (B4, pinned revision): a
//     tag edit (SetTags, a duplicate's tag merge) advances Change but not
//     UpdatedAt; a source-only edit (SetSource) advances UpdatedAt but not
//     Change; rating and status edits (SetRating, SetStatus, Delete) and
//     ReplaceContent advance both. Remove makes a post disappear entirely
//     (missing from every read), which upstream only does on expunge.
//
// Inputs are validated with the adapter's own rules (moebooru.ValidateUpload,
// ValidMD5, ValidateIDs). Time is deterministic: post N is created at
// Epoch + N seconds.
package mock

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"image"
	_ "image/gif"  // dimensions of uploaded GIFs
	_ "image/jpeg" // dimensions of uploaded JPEGs
	_ "image/png"  // dimensions of uploaded PNGs
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
)

// Epoch is the creation time of post 0; post N is created at Epoch+N s.
var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Op names a Client method for fault injection and the call log.
type Op string

// Operations.
const (
	OpProbe        Op = "probe"
	OpUpload       Op = "upload"
	OpFindByMD5    Op = "find_by_md5"
	OpGetPosts     Op = "get_posts"
	OpOpenOriginal Op = "open_original"
	// OpGetPostMetadata has its own fault queue (GetPosts faults do not
	// apply to it).
	OpGetPostMetadata Op = "get_post_metadata"
)

// Fault is an injected outcome.
type Fault int

// Faults. Every fault except FaultUncertain has no side effect.
const (
	// FaultUncertain (uploads only) performs the upload (new post or
	// duplicate tag merge) and then returns booru.ErrUncertain.
	FaultUncertain Fault = iota + 1
	// FaultUncertainNoEffect returns booru.ErrUncertain without creating
	// anything (a request lost before it reached the Booru).
	FaultUncertainNoEffect
	FaultThrottled
	FaultUnauthorized
	FaultUnavailable
	FaultInvalidInput
	FaultUnsupported
)

var faultClass = map[Fault]error{
	FaultUncertain: booru.ErrUncertain, FaultUncertainNoEffect: booru.ErrUncertain,
	FaultThrottled: booru.ErrThrottled, FaultUnauthorized: booru.ErrUnauthorized,
	FaultUnavailable: booru.ErrUnavailable, FaultInvalidInput: booru.ErrInvalidInput,
	FaultUnsupported: booru.ErrUnsupported,
}

// TagMerge records a duplicate upload that merged tags into a post.
type TagMerge struct {
	PostID int64
	Tags   []string
}

// Call is one recorded method call.
type Call struct {
	Op  Op
	Err error
}

// Options configure a Mock.
type Options struct {
	Instance booru.InstanceID
	// MaxUploadBytes defaults to 64 MiB.
	MaxUploadBytes int64
	// Transform maps submitted to stored bytes (nil: identity).
	Transform func([]byte) []byte
	// VisibilityDelay hides a new post from this many FindByMD5 lookups
	// of its MD5 (0: visible at once).
	VisibilityDelay int
	// StartID is the ID of the first post (default 1).
	StartID int64
}

// Mock implements booru.Client. Safe for concurrent use.
type Mock struct {
	mu        sync.Mutex
	opts      Options
	posts     map[int64]*entry
	byMD5     map[string]int64
	nextID    int64
	change    int64
	edits     int64
	faults    map[Op][]Fault
	authOK    bool
	calls     []Call
	tagMerges []TagMerge
	// tagTypes maps a tag to its type ("" reports no type).
	tagTypes map[string]string
}

type entry struct {
	post   booru.Post
	data   []byte
	hidden int
}

var _ booru.Client = (*Mock)(nil)

// New returns an empty Mock.
func New(opts Options) *Mock {
	if opts.Instance == "" {
		opts.Instance = "mock"
	}
	if opts.MaxUploadBytes <= 0 {
		opts.MaxUploadBytes = 64 << 20
	}
	if opts.StartID <= 0 {
		opts.StartID = 1
	}
	return &Mock{opts: opts, posts: map[int64]*entry{}, byMD5: map[string]int64{}, nextID: opts.StartID,
		faults: map[Op][]Fault{}, authOK: true, tagTypes: map[string]string{}}
}

// FailNext queues faults for the next calls of op (one fault per call).
func (m *Mock) FailNext(op Op, faults ...Fault) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.faults[op] = append(m.faults[op], faults...)
}

// SetAuthorized makes every call fail with booru.ErrUnauthorized (false)
// until reset (true), like a revoked API key.
func (m *Mock) SetAuthorized(ok bool) {
	m.mu.Lock()
	m.authOK = ok
	m.mu.Unlock()
}

// Calls returns the call log.
func (m *Mock) Calls() []Call {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

// TagMerges returns the recorded duplicate tag merges.
func (m *Mock) TagMerges() []TagMerge {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]TagMerge, len(m.tagMerges))
	for i, t := range m.tagMerges {
		out[i] = TagMerge{PostID: t.PostID, Tags: slices.Clone(t.Tags)}
	}
	return out
}

// Delete marks a post deleted (its original stays stored, as upstream, but
// the post reports no file URL).
func (m *Mock) Delete(id int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.posts[id]
	if !ok {
		return false
	}
	e.post.Status = booru.PostDeleted
	e.post.FileURL = ""
	m.bump(e)
	return true
}

// SetTags replaces a post's tags (a tag-only edit: Change advances;
// UpdatedAt and content do not).
func (m *Mock) SetTags(id int64, tags []string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.posts[id]
	if !ok {
		return false
	}
	e.post.Tags = slices.Clone(tags)
	m.touch(e, true, false)
	return true
}

// Stored returns the stored bytes of a post.
func (m *Mock) Stored(id int64) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.posts[id]
	if !ok {
		return nil, false
	}
	return bytes.Clone(e.data), true
}

// bump records an edit that advances both Change and UpdatedAt.
func (m *Mock) bump(e *entry) { m.touch(e, true, true) }

// touch records an edit of e: change advances the global change sequence
// into e's Change, updated advances e's UpdatedAt (deterministically:
// Epoch + ID s + edit count ms).
func (m *Mock) touch(e *entry, change, updated bool) {
	m.edits++
	if change {
		m.change++
		e.post.Change = m.change
	}
	if updated {
		e.post.UpdatedAt = Epoch.Add(time.Duration(e.post.ID)*time.Second + time.Duration(m.edits)*time.Millisecond)
	}
}

// begin records a call and returns the injected fault (0 for none) or the
// unauthorized state. Called with m.mu held.
func (m *Mock) begin(op Op) (Fault, error) {
	if !m.authOK {
		return 0, fmt.Errorf("mock %s: %w", op, booru.ErrUnauthorized)
	}
	q := m.faults[op]
	if len(q) == 0 {
		return 0, nil
	}
	f := q[0]
	m.faults[op] = q[1:]
	if f == FaultUncertain && op == OpUpload {
		return f, nil
	}
	return f, fmt.Errorf("mock %s (injected): %w", op, faultClass[f])
}

func (m *Mock) record(op Op, err error) {
	m.calls = append(m.calls, Call{Op: op, Err: err})
}

// Instance implements booru.Client.
func (m *Mock) Instance() booru.InstanceID { return m.opts.Instance }

// Probe implements booru.Client.
func (m *Mock) Probe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mock probe: %w: %w", booru.ErrUnavailable, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, err := m.begin(OpProbe)
	m.record(OpProbe, err)
	return err
}

// Upload implements booru.Client.
func (m *Mock) Upload(ctx context.Context, req booru.UploadRequest) (booru.UploadResult, error) {
	if err := moebooru.ValidateUpload(req, m.opts.MaxUploadBytes); err != nil {
		m.mu.Lock()
		m.record(OpUpload, err)
		m.mu.Unlock()
		return booru.UploadResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return booru.UploadResult{}, fmt.Errorf("mock upload: %w: %w", booru.ErrUnavailable, err)
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, req.Size+1))
	if err != nil || int64(len(data)) != req.Size {
		err := fmt.Errorf("mock upload: body does not match size: %w", booru.ErrInvalidInput)
		m.mu.Lock()
		m.record(OpUpload, err)
		m.mu.Unlock()
		return booru.UploadResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	fault, ferr := m.begin(OpUpload)
	if ferr != nil {
		m.record(OpUpload, ferr)
		return booru.UploadResult{}, ferr
	}
	stored := data
	if m.opts.Transform != nil {
		stored = m.opts.Transform(bytes.Clone(data))
	}
	sum := md5.Sum(stored)
	h := hex.EncodeToString(sum[:])
	var res booru.UploadResult
	if id, ok := m.byMD5[h]; ok {
		e := m.posts[id]
		if len(req.Tags) > 0 {
			merged := slices.Clone(e.post.Tags)
			for _, t := range req.Tags {
				t = strings.ToLower(t)
				if !slices.Contains(merged, t) {
					merged = append(merged, t)
				}
			}
			slices.Sort(merged)
			e.post.Tags = merged
			m.tagMerges = append(m.tagMerges, TagMerge{PostID: id, Tags: slices.Clone(req.Tags)})
			m.touch(e, true, false)
		}
		res = booru.UploadResult{PostID: id, Duplicate: true}
	} else {
		id := m.nextID
		m.nextID++
		ext := strings.TrimPrefix(path.Ext(req.Filename), ".")
		if ext == "" {
			ext = "bin"
		}
		tags := make([]string, 0, len(req.Tags))
		for _, t := range req.Tags {
			tags = append(tags, strings.ToLower(t))
		}
		slices.Sort(tags)
		tags = slices.Compact(tags)
		if len(tags) == 0 {
			tags = []string{"tagme"}
		}
		rating := req.Rating
		if rating == "" {
			rating = booru.RatingQuestionable
		}
		e := &entry{data: bytes.Clone(stored), hidden: m.opts.VisibilityDelay, post: booru.Post{
			ID: id, MD5: h, FileSize: int64(len(stored)), FileExt: ext,
			FileURL: "/data/image/" + h[:2] + "/" + h[2:4] + "/" + h + "." + ext,
			Rating:  rating, Status: booru.PostActive, Tags: tags, Source: req.Source,
			CreatedAt: Epoch.Add(time.Duration(id) * time.Second),
		}}
		e.post.UpdatedAt = e.post.CreatedAt
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(stored)); err == nil {
			e.post.Width, e.post.Height = cfg.Width, cfg.Height
		}
		m.posts[id] = e
		m.byMD5[h] = id
		m.change++
		e.post.Change = m.change
		res = booru.UploadResult{PostID: id}
	}
	if fault == FaultUncertain {
		err := fmt.Errorf("mock upload (injected, post created): %w", booru.ErrUncertain)
		m.record(OpUpload, err)
		return booru.UploadResult{}, err
	}
	m.record(OpUpload, nil)
	return res, nil
}

// FindByMD5 implements booru.Client.
func (m *Mock) FindByMD5(ctx context.Context, md5hex string) ([]booru.Post, error) {
	if !moebooru.ValidMD5(md5hex) {
		return nil, fmt.Errorf("mock find by md5: %w", booru.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mock find by md5: %w: %w", booru.ErrUnavailable, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.begin(OpFindByMD5); err != nil {
		m.record(OpFindByMD5, err)
		return nil, err
	}
	m.record(OpFindByMD5, nil)
	id, ok := m.byMD5[md5hex]
	if !ok {
		return []booru.Post{}, nil
	}
	e := m.posts[id]
	if e.hidden > 0 {
		e.hidden--
		return []booru.Post{}, nil
	}
	return []booru.Post{clonePost(e.post)}, nil
}

// GetPosts implements booru.Client (ID descending, like upstream).
func (m *Mock) GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error) {
	ids, err := moebooru.ValidateIDs(ids)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mock get posts: %w: %w", booru.ErrUnavailable, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.begin(OpGetPosts); err != nil {
		m.record(OpGetPosts, err)
		return nil, err
	}
	m.record(OpGetPosts, nil)
	out := []booru.Post{}
	for _, id := range ids {
		if e, ok := m.posts[id]; ok {
			out = append(out, clonePost(e.post))
		}
	}
	slices.SortFunc(out, func(a, b booru.Post) int { return cmp.Compare(b.ID, a.ID) })
	return out, nil
}

// OpenOriginal implements booru.Client: the stored bytes of the post whose
// MD5 and file URL match p.
func (m *Mock) OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error) {
	if p.FileURL == "" {
		return nil, fmt.Errorf("mock open original: no file URL: %w", booru.ErrNotFound)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mock open original: %w: %w", booru.ErrUnavailable, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.begin(OpOpenOriginal); err != nil {
		m.record(OpOpenOriginal, err)
		return nil, err
	}
	for _, e := range m.posts {
		if e.post.MD5 == p.MD5 && strings.HasSuffix(p.FileURL, "/"+e.post.MD5+"."+e.post.FileExt) {
			m.record(OpOpenOriginal, nil)
			return io.NopCloser(bytes.NewReader(bytes.Clone(e.data))), nil
		}
	}
	err := fmt.Errorf("mock open original: %w", booru.ErrNotFound)
	m.record(OpOpenOriginal, err)
	return nil, err
}

func clonePost(p booru.Post) booru.Post {
	p.Tags = slices.Clone(p.Tags)
	return p
}

// ErrClass is a convenience for tests: the booru.Err* class of err.
func ErrClass(err error) error { return moebooru.ClassOf(err) }

// DefaultTagType is the type GetPostMetadata reports for a tag without a
// type set (upstream reports "general" for a tag without a type row).
const DefaultTagType = "general"

// SetTagType sets the type GetPostMetadata reports for tag; "" makes it
// report no type for the tag (upstream: a type value without a name).
// Like upstream (types are cached and not part of the post), it changes no
// post and no change sequence.
func (m *Mock) SetTagType(tag, typ string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tagTypes[tag] = typ
}

// edit applies f to post id and records the edit (see touch).
func (m *Mock) edit(id int64, change, updated bool, f func(e *entry)) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.posts[id]
	if !ok {
		return false
	}
	f(e)
	m.touch(e, change, updated)
	return true
}

// SetRating changes a post's rating (Change and UpdatedAt advance).
func (m *Mock) SetRating(id int64, r booru.Rating) bool {
	return m.edit(id, true, true, func(e *entry) { e.post.Rating = r })
}

// SetSource changes a post's source: UpdatedAt advances, Change does not
// (upstream does not bump the change sequence for a source-only edit).
func (m *Mock) SetSource(id int64, src string) bool {
	return m.edit(id, false, true, func(e *entry) { e.post.Source = src })
}

// SetStatus changes a post's status (Change and UpdatedAt advance). A
// deleted status also clears the file URL (see Delete).
func (m *Mock) SetStatus(id int64, st booru.PostStatus) bool {
	return m.edit(id, true, true, func(e *entry) {
		e.post.Status = st
		if st == booru.PostDeleted {
			e.post.FileURL = ""
		}
	})
}

// ReplaceContent replaces a post's stored bytes (a content replacement:
// MD5, size and file URL follow the new bytes; Change advances). It returns
// false for an unknown post or when another post already stores data.
func (m *Mock) ReplaceContent(id int64, data []byte) bool {
	sum := md5.Sum(data)
	h := hex.EncodeToString(sum[:])
	m.mu.Lock()
	if other, ok := m.byMD5[h]; ok && other != id {
		m.mu.Unlock()
		return false
	}
	m.mu.Unlock()
	return m.edit(id, true, true, func(e *entry) {
		delete(m.byMD5, e.post.MD5)
		e.data = bytes.Clone(data)
		e.post.MD5, e.post.FileSize = h, int64(len(data))
		if e.post.Status != booru.PostDeleted {
			e.post.FileURL = "/data/image/" + h[:2] + "/" + h[2:4] + "/" + h + "." + e.post.FileExt
		}
		m.byMD5[h] = id
	})
}

// Remove makes a post disappear from every read (an expunged post).
func (m *Mock) Remove(id int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.posts[id]
	if !ok {
		return false
	}
	delete(m.byMD5, e.post.MD5)
	delete(m.posts, id)
	return true
}

// GetPostMetadata implements booru.Client: the posts of GetPosts and the
// type of each of their tags (see SetTagType). Faults are injected with
// OpGetPostMetadata.
func (m *Mock) GetPostMetadata(ctx context.Context, ids []int64) ([]booru.Post, booru.TagTypes, error) {
	ids, err := moebooru.ValidateIDs(ids)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("mock get post metadata: %w: %w", booru.ErrUnavailable, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.begin(OpGetPostMetadata); err != nil {
		m.record(OpGetPostMetadata, err)
		return nil, nil, err
	}
	m.record(OpGetPostMetadata, nil)
	out := []booru.Post{}
	types := booru.TagTypes{}
	for _, id := range ids {
		e, ok := m.posts[id]
		if !ok {
			continue
		}
		out = append(out, clonePost(e.post))
		for _, t := range e.post.Tags {
			ty, set := m.tagTypes[t]
			if !set {
				ty = DefaultTagType
			}
			if ty != "" {
				types[t] = ty
			}
		}
	}
	slices.SortFunc(out, func(a, b booru.Post) int { return cmp.Compare(b.ID, a.ID) })
	return out, types, nil
}
