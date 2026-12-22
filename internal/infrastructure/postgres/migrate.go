package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

//go:embed migrations/*.sql
var embeddedMigrations embed.FS

// ErrSchemaNotMigrated: the schema has no migrations applied or is missing
// known migrations. Application roles must report not ready.
var ErrSchemaNotMigrated = errors.New("postgres: schema is not migrated")

// ErrSchemaIncompatible: the database contains migrations this binary does
// not know, a recorded checksum differs from the embedded file, or applied
// versions have a gap. Nothing is applied in this state.
var ErrSchemaIncompatible = errors.New("postgres: schema is incompatible")

// ErrSchemaMissing: the configured schema is not the connection's current
// schema: it does not exist, or the user lacks USAGE on it. PostgreSQL
// silently skips such a schema on the search_path, so without this check
// the tables of public would be used instead. Nothing is applied in this
// state.
var ErrSchemaMissing = errors.New("postgres: schema does not exist")

// ErrMigrationLockTimeout: another migrator held the migration advisory lock
// for longer than the configured lock timeout. Nothing was applied.
var ErrMigrationLockTimeout = errors.New("postgres: timed out waiting for the migration lock")

// Migration lock timing.
const (
	// DefaultMigrationLockTimeout bounds the wait for the migration lock
	// when Migrator.LockTimeout is zero.
	DefaultMigrationLockTimeout = 60 * time.Second
	// migrationUnlockTimeout bounds releasing the lock, independent of the
	// caller's (possibly canceled) context.
	migrationUnlockTimeout = 5 * time.Second
	// migrationLockPoll is the interval between pg_try_advisory_lock calls.
	migrationLockPoll = 250 * time.Millisecond
)

// migrationLockKey is the pg_advisory_lock key serializing migrations
// (arbitrary constant, "booeluo1" in ASCII). It is database-wide on purpose:
// extension creation is database-wide too.
const migrationLockKey int64 = 0x626f6f656c756f31

// Migration is one versioned schema change.
type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string // hex SHA-256 of SQL
}

var migrationNameRe = regexp.MustCompile(`^(\d{4})_([a-z0-9_]+)\.sql$`)

// LoadMigrations reads NNNN_name.sql files from fsys, ordered by version.
// Versions must be unique, start at 1 and be contiguous.
func LoadMigrations(fsys fs.FS) ([]Migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("postgres: read migrations: %w", err)
	}
	var ms []Migration
	for _, e := range entries {
		m := migrationNameRe.FindStringSubmatch(e.Name())
		if e.IsDir() || m == nil {
			return nil, fmt.Errorf("postgres: unexpected migration entry %q (want NNNN_name.sql)", e.Name())
		}
		v, _ := strconv.Atoi(m[1])
		b, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, fmt.Errorf("postgres: read migration %s: %w", e.Name(), err)
		}
		sum := sha256.Sum256(b)
		ms = append(ms, Migration{Version: v, Name: m[2], SQL: string(b), Checksum: hex.EncodeToString(sum[:])})
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].Version < ms[j].Version })
	for i, m := range ms {
		if m.Version != i+1 {
			return nil, fmt.Errorf("postgres: migration versions must be contiguous from 1; found %04d at position %d", m.Version, i+1)
		}
	}
	if len(ms) == 0 {
		return nil, errors.New("postgres: no migrations found")
	}
	return ms, nil
}

// Migrations returns the migrations embedded in this binary.
func Migrations() ([]Migration, error) {
	sub, err := fs.Sub(embeddedMigrations, "migrations")
	if err != nil {
		return nil, err
	}
	return LoadMigrations(sub)
}

// Migrator applies and verifies migrations in the connection's current
// schema (the first existing schema on search_path).
type Migrator struct {
	// CreateSchema makes Apply create a missing schema (CREATE SCHEMA IF
	// NOT EXISTS, under the migration lock) instead of failing with
	// ErrSchemaMissing. It needs the CREATE privilege on the database and
	// is never used for an existing schema.
	CreateSchema bool

	// LockTimeout bounds how long Apply waits for the database-wide
	// migration lock held by another migrator; zero selects
	// DefaultMigrationLockTimeout. Advisory locks ignore lock_timeout, so
	// Apply polls pg_try_advisory_lock until the deadline.
	LockTimeout time.Duration

	// schema is the schema the pool's search_path selects (postgres.schema;
	// see SearchPath). Apply and Verify fail with ErrSchemaMissing unless
	// it exists and is current_schema().
	schema     string
	pool       *pgxpool.Pool
	migrations []Migration
	log        *slog.Logger
}

// NewMigrator returns a migrator for the embedded migrations in schema,
// the schema pool's search_path selects (postgres.schema). schema must be
// a valid postgres.schema (config.ValidPostgresSchema); there is no "any
// current schema" mode.
func NewMigrator(pool *pgxpool.Pool, schema string, log *slog.Logger) (*Migrator, error) {
	ms, err := Migrations()
	if err != nil {
		return nil, err
	}
	return newMigrator(pool, schema, ms, log)
}

func newMigrator(pool *pgxpool.Pool, schema string, ms []Migration, log *slog.Logger) (*Migrator, error) {
	if err := config.ValidPostgresSchema(schema); err != nil {
		return nil, fmt.Errorf("postgres: migrator schema: %w", err)
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Migrator{schema: schema, pool: pool, migrations: ms, log: log}, nil
}

// Schema returns the schema the migrator applies to and verifies.
func (m *Migrator) Schema() string { return m.schema }

type appliedMigration struct {
	version  int
	name     string
	checksum string
}

// Apply applies pending migrations in version order, each in its own
// transaction together with its schema_migrations record, while holding a
// database-wide advisory lock. It refuses to run when the recorded history
// is incompatible. It returns the versions applied (empty when up to date).
// If the lock is not obtained within LockTimeout it returns
// ErrMigrationLockTimeout.
func (m *Migrator) Apply(ctx context.Context) ([]int, error) {
	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("postgres: acquire: %w", err)
	}
	defer conn.Release()

	if err := m.lock(ctx, conn.Conn()); err != nil {
		return nil, err
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), migrationUnlockTimeout)
		defer cancel()
		var released bool
		if err := conn.QueryRow(uctx, "SELECT pg_advisory_unlock($1)", migrationLockKey).Scan(&released); err != nil || !released {
			// Never return a connection that may still hold the lock;
			// closing the session releases it.
			m.log.Warn("migration lock release failed; closing connection", "error", err)
			_ = conn.Conn().Close(uctx)
		}
	}()

	if m.CreateSchema {
		if err := m.createSchema(ctx, conn.Conn()); err != nil {
			return nil, err
		}
	}
	if err := m.checkSchema(ctx, conn.Conn()); err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    integer     PRIMARY KEY CHECK (version >= 1),
		name       text        NOT NULL,
		checksum   text        NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
		applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return nil, fmt.Errorf("postgres: create schema_migrations: %w", err)
	}
	applied, err := readApplied(ctx, conn.Conn())
	if err != nil {
		return nil, err
	}
	pending, err := m.check(applied)
	if err != nil {
		return nil, err
	}
	var done []int
	for _, mg := range pending {
		err := WithTx(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, mg.SQL); err != nil {
				return fmt.Errorf("postgres: migration %04d_%s: %w", mg.Version, mg.Name, err)
			}
			_, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
				mg.Version, mg.Name, mg.Checksum)
			return err
		})
		if err != nil {
			return done, err
		}
		m.log.Info("migration applied", "version", mg.Version, "name", mg.Name)
		done = append(done, mg.Version)
	}
	return done, nil
}

// createSchema creates m.schema when it does not exist. The existence check
// comes first so an existing schema never needs the CREATE privilege on the
// database. The name was validated by newMigrator and is quoted, never
// interpolated raw.
func (m *Migrator) createSchema(ctx context.Context, conn *pgx.Conn) error {
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", m.schema).Scan(&exists); err != nil {
		return fmt.Errorf("postgres: look up schema %q: %w", m.schema, err)
	}
	if exists {
		return nil
	}
	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{m.schema}.Sanitize()); err != nil {
		return fmt.Errorf("postgres: create schema %q: %w", m.schema, err)
	}
	m.log.Info("schema created", "schema", m.schema)
	return nil
}

// checkSchema requires the connection's current schema to be m.schema.
func (m *Migrator) checkSchema(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) error {
	var current *string
	if err := q.QueryRow(ctx, "SELECT current_schema()").Scan(&current); err != nil {
		return fmt.Errorf("postgres: verify schema: %w", err)
	}
	if current == nil || *current != m.schema {
		got := "none"
		if current != nil {
			got = *current
		}
		return fmt.Errorf("%w: schema %q is not the current schema (current: %s): it does not exist or the user lacks USAGE on it; create it (migrate -create-schema) or grant USAGE",
			ErrSchemaMissing, m.schema, got)
	}
	return nil
}

// lock polls pg_try_advisory_lock until it succeeds, ctx ends or the lock
// timeout elapses.
func (m *Migrator) lock(ctx context.Context, conn *pgx.Conn) error {
	timeout := m.LockTimeout
	if timeout <= 0 {
		timeout = DefaultMigrationLockTimeout
	}
	deadline := time.Now().Add(timeout)
	for logged := false; ; logged = true {
		var ok bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", migrationLockKey).Scan(&ok); err != nil {
			// The outcome is unknown (e.g. canceled mid-call); closing the
			// session guarantees the pool never keeps a lock holder.
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), migrationUnlockTimeout)
			_ = conn.Close(cctx)
			cancel()
			return fmt.Errorf("postgres: migration lock: %w", err)
		}
		if ok {
			return nil
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return fmt.Errorf("%w (waited %s)", ErrMigrationLockTimeout, timeout)
		}
		if !logged {
			m.log.Info("waiting for the migration lock held by another migrator", "timeout", timeout)
		}
		t := time.NewTimer(min(wait, migrationLockPoll))
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("postgres: migration lock: %w", ctx.Err())
		case <-t.C:
		}
	}
}

// Verify checks that the schema exists and is current (ErrSchemaMissing),
// that every embedded migration is applied there with a matching checksum
// and that no unknown migration is recorded. Application roles call
// it at startup and fail readiness on error. It never changes the schema.
func (m *Migrator) Verify(ctx context.Context) error {
	if err := m.checkSchema(ctx, m.pool); err != nil {
		return err
	}
	var exists bool
	err := m.pool.QueryRow(ctx,
		"SELECT to_regclass(quote_ident(current_schema()) || '.schema_migrations') IS NOT NULL").Scan(&exists)
	if err != nil {
		return fmt.Errorf("postgres: verify schema: %w", err)
	}
	if !exists {
		return fmt.Errorf("%w: schema_migrations table is missing", ErrSchemaNotMigrated)
	}
	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("postgres: acquire: %w", err)
	}
	defer conn.Release()
	applied, err := readApplied(ctx, conn.Conn())
	if err != nil {
		return err
	}
	pending, err := m.check(applied)
	if err != nil {
		return err
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: %d pending migration(s), first %04d_%s", ErrSchemaNotMigrated, len(pending), pending[0].Version, pending[0].Name)
	}
	return nil
}

func readApplied(ctx context.Context, conn *pgx.Conn) ([]appliedMigration, error) {
	rows, err := conn.Query(ctx, "SELECT version, name, checksum FROM schema_migrations ORDER BY version")
	if err != nil {
		return nil, fmt.Errorf("postgres: read schema_migrations: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (appliedMigration, error) {
		var a appliedMigration
		err := r.Scan(&a.version, &a.name, &a.checksum)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: read schema_migrations: %w", err)
	}
	return out, nil
}

// check compares the recorded history with the known migrations and returns
// the pending ones. Applied versions must be exactly a prefix of the known
// list with identical checksums.
func (m *Migrator) check(applied []appliedMigration) ([]Migration, error) {
	if len(applied) > len(m.migrations) {
		last := applied[len(applied)-1]
		return nil, fmt.Errorf("%w: database has migration %04d_%s unknown to this binary", ErrSchemaIncompatible, last.version, last.name)
	}
	for i, a := range applied {
		k := m.migrations[i]
		if a.version != k.Version {
			if a.version > len(m.migrations) {
				return nil, fmt.Errorf("%w: database has migration %04d_%s unknown to this binary", ErrSchemaIncompatible, a.version, a.name)
			}
			return nil, fmt.Errorf("%w: applied migrations have a gap before %04d", ErrSchemaIncompatible, a.version)
		}
		if a.checksum != k.Checksum {
			return nil, fmt.Errorf("%w: checksum of applied migration %04d_%s differs from this binary", ErrSchemaIncompatible, a.version, a.name)
		}
	}
	return m.migrations[len(applied):], nil
}
