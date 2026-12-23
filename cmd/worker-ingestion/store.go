package main

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// newStorageStore returns the fenced storage.Store of the role (a variable
// so tests can substitute it).
var newStorageStore = func(pool *pgxpool.Pool) (storage.Store, error) {
	return postgres.NewStorageStore(pool), nil
}
