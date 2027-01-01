package graph

import (
	"context"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

type characterStore interface {
	Characters(context.Context, knowledge.Viewer, knowledge.CharacterQuery) ([]knowledge.Character, error)
	CharacterDetail(context.Context, knowledge.Viewer, knowledge.CharacterQuery) (knowledge.Character, []knowledge.Character, []knowledge.CharacterImage, error)
}

func (s *Service) CharactersEnabled() bool {
	if s == nil {
		return false
	}
	_, ok := s.st.(characterStore)
	return ok
}

func (s *Service) Characters(ctx context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) ([]knowledge.Character, error) {
	st, ok := s.st.(characterStore)
	if !ok {
		return nil, jobs.ErrInvalidArgument
	}
	return st.Characters(ctx, v, q)
}

func (s *Service) CharacterDetail(ctx context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) (knowledge.Character, []knowledge.Character, []knowledge.CharacterImage, error) {
	st, ok := s.st.(characterStore)
	if !ok {
		return knowledge.Character{}, nil, nil, jobs.ErrInvalidArgument
	}
	return st.CharacterDetail(ctx, v, q)
}
