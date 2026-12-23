package main

import (
	"github.com/jackc/pgx/v5/pgxpool"

	coremeta "github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// newMetadataStore returns the fenced metadata.Store of the role (a variable
// so tests can substitute it).
var newMetadataStore = func(pool *pgxpool.Pool) (coremeta.Store, error) {
	return postgres.NewMetadataStore(pool), nil
}
