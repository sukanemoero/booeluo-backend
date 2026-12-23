package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

func TestSchemaErrorCode(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("%w: schema \"env_a\" is not the current schema", ErrSchemaMissing), CodeSchemaMissing},
		{fmt.Errorf("%w: schema_migrations table is missing", ErrSchemaNotMigrated), health.CodeSchemaNotReady},
		{fmt.Errorf("%w: checksum differs", ErrSchemaIncompatible), health.CodeSchemaNotReady},
		{errors.New("postgres: verify schema: connection refused"), health.CodeDatabaseUnavailable},
	} {
		if got := schemaErrorCode(tc.err); got != tc.want {
			t.Errorf("schemaErrorCode(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
	for _, c := range []string{CodeSchemaMissing, CodePgvectorMissing, CodeProfileMissing, CodeProfileMismatch} {
		if !health.CodePattern.MatchString(c) {
			t.Errorf("code %q does not match %s", c, health.CodePattern)
		}
	}
}

// Every constructor bound to a schema requires a valid postgres.schema:
// there is no "whatever the search_path resolves to" mode.
func TestSchemaRequired(t *testing.T) {
	for _, s := range []string{"", "Upper", "pg_catalog", "information_schema", `a"b`, "a,b"} {
		if _, err := NewMigrator(nil, s, nil); err == nil {
			t.Errorf("NewMigrator(%q) accepted", s)
		}
		if _, err := NewSchemaCheck(nil, s); err == nil {
			t.Errorf("NewSchemaCheck(%q) accepted", s)
		}
		if _, err := NewReadiness(nil, s); err == nil {
			t.Errorf("NewReadiness(%q) accepted", s)
		}
	}
	for _, s := range []string{"public", "env_a"} {
		m, err := NewMigrator(nil, s, nil)
		if err != nil || m.Schema() != s {
			t.Errorf("NewMigrator(%q) = %v, %v", s, m, err)
		}
	}
}
