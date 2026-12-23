package writeback_test

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

// fakeBooru simulates the Moebooru tag merge
// (new = (current + tags) - old_tags + (current & tags)), with an optional
// writeback guard (expected-tags precondition) and fault injection.
type fakeBooru struct {
	mu       sync.Mutex
	instance string
	posts    map[int64]*fakePost
	change   int64
	guard    int // advertised guard version (0: stock)
	// honorPrecondition: the guard actually enforces expected tags (a
	// broken guard advertises but ignores it).
	honorPrecondition bool
	// next write faults: "ambiguous_applied", "ambiguous_lost", "reject",
	// "unauthorized".
	faults []string
	// beforeWrite runs inside a write before the merge (simulates a
	// concurrent native edit that commits first).
	beforeWrite func(p *fakePost)
	// loseOnWrite: tags the (stock, unlocked) server erases while applying
	// the next write (a lost update caused by a concurrent writer).
	loseOnWrite []string
	writes      []fakeWrite
}

type fakePost struct {
	tags   []string
	change int64
	status string
	held   bool
}

type fakeWrite struct {
	PostID   int64
	Old      []string
	Tags     []string
	Expected []string
}

func newFakeBooru(instance string) *fakeBooru {
	return &fakeBooru{instance: instance, posts: map[int64]*fakePost{}, honorPrecondition: true}
}

func (f *fakeBooru) add(id int64, tags ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.change++
	f.posts[id] = &fakePost{tags: norm(tags), change: f.change, status: "active"}
}

func (f *fakeBooru) setTags(id int64, tags ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.change++
	f.posts[id].tags, f.posts[id].change = norm(tags), f.change
}

func (f *fakeBooru) tags(id int64) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.posts[id].tags)
}

func (f *fakeBooru) writeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.writes)
}

func norm(tags []string) []string {
	out := []string{}
	seen := map[string]bool{}
	for _, t := range tags {
		if t != "" && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out
}

func (f *fakeBooru) Instance() string { return f.instance }

func (f *fakeBooru) ReadPost(_ context.Context, id int64) (writeback.PostState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.posts[id]
	if !ok {
		return writeback.PostState{}, writeback.ErrPostNotFound
	}
	return writeback.PostState{PostID: id, Tags: slices.Clone(p.tags), Change: p.change, Status: p.status, Held: p.held}, nil
}

func (f *fakeBooru) write(id int64, old, tags, expected []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes = append(f.writes, fakeWrite{PostID: id, Old: old, Tags: tags, Expected: expected})
	fault := ""
	if len(f.faults) > 0 {
		fault, f.faults = f.faults[0], f.faults[1:]
	}
	switch fault {
	case "reject":
		return writeback.ErrRejected
	case "unauthorized":
		return writeback.ErrUnauthorized
	case "ambiguous_lost":
		return writeback.ErrAmbiguous
	}
	p, ok := f.posts[id]
	if !ok {
		return writeback.ErrPostNotFound
	}
	if f.beforeWrite != nil {
		hook := f.beforeWrite
		f.beforeWrite = nil
		hook(p)
		f.change++
		p.change = f.change
	}
	if expected != nil && f.guard > 0 && f.honorPrecondition && strings.Join(norm(expected), " ") != strings.Join(p.tags, " ") {
		return writeback.ErrPreconditionFailed
	}
	cur := p.tags
	set := map[string]bool{}
	for _, t := range cur {
		set[t] = true
	}
	for _, t := range tags {
		set[t] = true
	}
	for _, t := range old {
		if !slices.Contains(tags, t) {
			delete(set, t)
		}
	}
	for _, t := range f.loseOnWrite {
		delete(set, t)
	}
	f.loseOnWrite = nil
	var out []string
	for t := range set {
		out = append(out, t)
	}
	f.change++
	p.tags, p.change = norm(out), f.change
	if fault == "ambiguous_applied" {
		return writeback.ErrAmbiguous
	}
	return nil
}

func (f *fakeBooru) AddTags(_ context.Context, id int64, tags, expected []string) error {
	return f.write(id, nil, tags, expected)
}

func (f *fakeBooru) RemoveTags(_ context.Context, id int64, tags, expected []string) error {
	return f.write(id, tags, nil, expected)
}

func (f *fakeBooru) GuardCapability(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.guard, nil
}

func (f *fakeBooru) VerifyPrecondition(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.guard == 0 || !f.honorPrecondition {
		return writeback.ErrRejected
	}
	if _, ok := f.posts[id]; !ok {
		return writeback.ErrPostNotFound
	}
	return nil
}
