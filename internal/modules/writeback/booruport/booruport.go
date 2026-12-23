// Package booruport adapts the Moebooru TagWriter to the writeback.Booru
// port, mapping adapter error classes to writeback outcomes. Errors keep
// the adapter error in the chain (its message is already redacted).
package booruport

import (
	"context"
	"errors"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

// Moebooru implements writeback.Booru.
type Moebooru struct{ W *moebooru.TagWriter }

var _ writeback.Booru = Moebooru{}

// Instance implements writeback.Booru.
func (m Moebooru) Instance() string { return string(m.W.Instance()) }

// ReadPost implements writeback.Booru.
func (m Moebooru) ReadPost(ctx context.Context, id int64) (writeback.PostState, error) {
	s, err := m.W.ReadPost(ctx, id)
	if err != nil {
		return writeback.PostState{}, mapRead(err)
	}
	return writeback.PostState{PostID: s.PostID, Tags: s.Tags, Change: s.Change, Status: s.Status, Held: s.Held}, nil
}

// AddTags implements writeback.Booru.
func (m Moebooru) AddTags(ctx context.Context, id int64, tags, expected []string) error {
	return mapWrite(m.W.AddTags(ctx, id, tags, expected))
}

// RemoveTags implements writeback.Booru.
func (m Moebooru) RemoveTags(ctx context.Context, id int64, tags, expected []string) error {
	return mapWrite(m.W.RemoveTags(ctx, id, tags, expected))
}

// GuardCapability implements writeback.Booru.
func (m Moebooru) GuardCapability(ctx context.Context) (int, error) {
	v, err := m.W.GuardVersion(ctx)
	if err != nil {
		return 0, mapRead(err)
	}
	return v, nil
}

// VerifyPrecondition implements writeback.Booru.
func (m Moebooru) VerifyPrecondition(ctx context.Context, id int64) error {
	if err := m.W.VerifyPrecondition(ctx, id); err != nil {
		return mapRead(err)
	}
	return nil
}

func wrap(class, err error) error { return fmt.Errorf("%w: %w", class, err) }

func mapRead(err error) error {
	switch {
	case errors.Is(err, booru.ErrNotFound):
		return wrap(writeback.ErrPostNotFound, err)
	case errors.Is(err, booru.ErrUnauthorized):
		return wrap(writeback.ErrUnauthorized, err)
	case errors.Is(err, booru.ErrInvalidInput):
		return wrap(writeback.ErrRejected, err)
	}
	return wrap(writeback.ErrUnavailable, err)
}

func mapWrite(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, moebooru.ErrPreconditionFailed):
		return wrap(writeback.ErrPreconditionFailed, err)
	case errors.Is(err, booru.ErrUnauthorized):
		return wrap(writeback.ErrUnauthorized, err)
	case errors.Is(err, booru.ErrNotFound):
		return wrap(writeback.ErrPostNotFound, err)
	case errors.Is(err, booru.ErrInvalidInput):
		return wrap(writeback.ErrRejected, err)
	}
	// ErrUncertain and anything unexpected: the update may have applied.
	return wrap(writeback.ErrAmbiguous, err)
}
