// Package dbprivileges checks the Processing PostgreSQL privilege model
// (deploy/postgres/provision.sql, docs/security.md) against a provisioned,
// migrated database: the runtime role can do the Processing workload's DML
// but no DDL, TRUNCATE or administration and owns nothing; the migration role
// owns the schema objects, can migrate (also into a new schema, with
// -create-schema semantics) and verify, but is no superuser and cannot create
// roles or databases; future objects of the migration role are usable by the
// runtime role without manual grants.
//
// Gated by BOOELUO_DBPRIV_ADMIN_DSN; run by tests/acceptance/stack.sh (e2e)
// and tests/dbprivileges/adopt.sh. Inputs:
//
//	BOOELUO_DBPRIV_ADMIN_DSN      administrator (inspection only)
//	BOOELUO_DBPRIV_MIGRATOR_DSN   migration role (booeluo_migrator)
//	BOOELUO_DBPRIV_APP_DSN        runtime role (booeluo_app)
//	BOOELUO_DBPRIV_SCHEMA         Processing schema (default public)
//	BOOELUO_DBPRIV_EXPECT_SESSIONS=1
//	                              the long-running roles of a live stack are
//	                              connected: every one of them must use the
//	                              runtime role
//
// The probes run in transactions that are rolled back. The create-schema test
// creates a uniquely named schema as the migration role and drops it again
// (only that schema). Use a disposable database.
package dbprivileges

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

type env struct {
	admin, migrator, app string // DSNs
	schema               string
	migUser, appUser     string
}

func load(t *testing.T) env {
	t.Helper()
	e := env{admin: os.Getenv("BOOELUO_DBPRIV_ADMIN_DSN"), migrator: os.Getenv("BOOELUO_DBPRIV_MIGRATOR_DSN"),
		app: os.Getenv("BOOELUO_DBPRIV_APP_DSN"), schema: os.Getenv("BOOELUO_DBPRIV_SCHEMA")}
	if e.admin == "" {
		t.Skip("BOOELUO_DBPRIV_ADMIN_DSN is not set (run through tests/acceptance/stack.sh or tests/dbprivileges/adopt.sh)")
	}
	if e.migrator == "" || e.app == "" {
		t.Fatal("BOOELUO_DBPRIV_MIGRATOR_DSN and BOOELUO_DBPRIV_APP_DSN are required")
	}
	if e.schema == "" {
		e.schema = "public"
	}
	e.migUser, e.appUser = dsnUser(t, e.migrator), dsnUser(t, e.app)
	return e
}

func dsnUser(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || u.User == nil {
		t.Fatalf("DSN without user")
	}
	return u.User.Username()
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return c
}

// pool connects with the Processing search path of schema.
func pool(t *testing.T, dsn, schema string) *pgxpool.Pool {
	t.Helper()
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := postgres.SearchPath(schema)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = sp
	pc.ConnConfig.RuntimeParams["application_name"] = "booeluo-dbprivileges-test"
	pc.MaxConns = 2
	p, err := pgxpool.NewWithConfig(ctx(t), pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if err := p.Ping(ctx(t)); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return p
}

// denied runs stmt in a rolled-back transaction and requires
// insufficient_privilege (42501).
// Statements that cannot run in a transaction block (CREATE DATABASE, ALTER
// SYSTEM) are sent on their own; they are expected to fail anyway.
func denied(t *testing.T, p *pgxpool.Pool, stmt string) {
	t.Helper()
	var err error
	if strings.HasPrefix(stmt, "CREATE DATABASE") || strings.HasPrefix(stmt, "ALTER SYSTEM") {
		_, err = p.Exec(ctx(t), stmt)
	} else {
		tx, berr := p.Begin(ctx(t))
		if berr != nil {
			t.Fatal(berr)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		_, err = tx.Exec(ctx(t), stmt)
	}
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "42501" {
		t.Errorf("%q: got %v, want insufficient_privilege (42501)", stmt, err)
	}
}

func allowed(t *testing.T, p *pgxpool.Pool, stmt string, args ...any) {
	t.Helper()
	tx, err := p.Begin(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx(t), stmt, args...); err != nil {
		t.Errorf("%q: %v", stmt, err)
	}
}

func scalar[T any](t *testing.T, p *pgxpool.Pool, q string, args ...any) T {
	t.Helper()
	var v T
	if err := p.QueryRow(ctx(t), q, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}

func tables(t *testing.T, p *pgxpool.Pool, schema string) []string {
	t.Helper()
	rows, err := p.Query(ctx(t), `SELECT quote_ident(schemaname) || '.' || quote_ident(tablename) FROM pg_tables WHERE schemaname = $1 ORDER BY 1`, schema)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestRoleAttributes(t *testing.T) {
	e := load(t)
	admin := pool(t, e.admin, e.schema)
	for _, r := range []string{e.migUser, e.appUser} {
		var super, createdb, createrole, repl, bypass, login bool
		err := admin.QueryRow(ctx(t), `SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = $1`, r).
			Scan(&super, &createdb, &createrole, &repl, &bypass, &login)
		if err != nil {
			t.Fatalf("role %s: %v", r, err)
		}
		if super || createdb || createrole || repl || bypass || !login {
			t.Errorf("%s: super=%v createdb=%v createrole=%v replication=%v bypassrls=%v login=%v", r, super, createdb, createrole, repl, bypass, login)
		}
		if n := scalar[int64](t, admin, `SELECT count(*) FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member WHERE r.rolname = $1`, r); n != 0 {
			t.Errorf("%s is a member of %d role(s)", r, n)
		}
	}
	for dsn, want := range map[string]string{e.migrator: e.migUser, e.app: e.appUser} {
		p := pool(t, dsn, e.schema)
		if u := scalar[string](t, p, `SELECT current_user::text`); u != want {
			t.Errorf("logged in as %s, want %s", u, want)
		}
		if s := scalar[string](t, p, `SHOW is_superuser`); s != "off" {
			t.Errorf("%s: is_superuser = %s", want, s)
		}
	}
}

// Only the Processing logins can connect: PUBLIC has neither CONNECT nor
// TEMPORARY on the Processing database, so other logins on a shared server
// (Moebooru's roles) cannot connect to it.
func TestPublicCannotConnect(t *testing.T) {
	e := load(t)
	admin := pool(t, e.admin, e.schema)
	for _, priv := range []string{"CONNECT", "TEMPORARY"} {
		if scalar[bool](t, admin, `SELECT has_database_privilege('public', current_database(), $1)`, priv) {
			t.Errorf("PUBLIC has %s on the Processing database", priv)
		}
	}
	for _, r := range []string{e.migUser, e.appUser} {
		if !scalar[bool](t, admin, `SELECT has_database_privilege($1, current_database(), 'CONNECT')`, r) {
			t.Errorf("%s cannot connect", r)
		}
	}
}

// Ownership: the migration role owns every Processing relation and routine;
// the runtime role owns nothing; pgvector is installed.
func TestOwnership(t *testing.T) {
	e := load(t)
	admin := pool(t, e.admin, e.schema)
	if n := len(tables(t, admin, e.schema)); n < 10 {
		t.Fatalf("schema %s has %d tables; run migrate first", e.schema, n)
	}
	rows, err := admin.Query(ctx(t), `
		SELECT c.relname || ':' || pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = $1 AND c.relkind IN ('r','p','v','m','S','i') AND pg_get_userbyid(c.relowner) <> $2
		UNION ALL
		SELECT p.proname || ':' || pg_get_userbyid(p.proowner) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname = $1 AND pg_get_userbyid(p.proowner) <> $2
		   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e')`, e.schema, e.migUser)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(foreign) > 0 {
		t.Errorf("objects not owned by %s: %v", e.migUser, foreign)
	}
	if n := scalar[int64](t, admin, `
		SELECT (SELECT count(*) FROM pg_class WHERE relowner = r.oid) + (SELECT count(*) FROM pg_proc WHERE proowner = r.oid)
		     + (SELECT count(*) FROM pg_namespace WHERE nspowner = r.oid) + (SELECT count(*) FROM pg_database WHERE datdba = r.oid)
		  FROM pg_roles r WHERE r.rolname = $1`, e.appUser); n != 0 {
		t.Errorf("%s owns %d object(s)", e.appUser, n)
	}
	if !scalar[bool](t, admin, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')`) {
		t.Error("pgvector is not installed")
	}
}

// The runtime role reads and writes every Processing table (the workload
// itself is exercised by the stack end-to-end test) but cannot change the
// schema, truncate, escalate or administrate.
func TestRuntimeRole(t *testing.T) {
	e := load(t)
	app := pool(t, e.app, e.schema)
	ts := tables(t, app, e.schema)
	if len(ts) < 10 {
		t.Fatalf("schema %s has %d tables visible to %s", e.schema, len(ts), e.appUser)
	}
	for _, tb := range ts {
		allowed(t, app, "SELECT 1 FROM "+tb+" LIMIT 1")
		allowed(t, app, "SELECT 1 FROM "+tb+" LIMIT 1 FOR UPDATE SKIP LOCKED")
		for _, priv := range []string{"INSERT", "UPDATE", "DELETE"} {
			if !scalar[bool](t, app, `SELECT has_table_privilege(current_user, $1, $2)`, tb, priv) {
				t.Errorf("%s lacks %s on %s", e.appUser, priv, tb)
			}
		}
		for _, priv := range []string{"TRUNCATE", "REFERENCES", "TRIGGER"} {
			if scalar[bool](t, app, `SELECT has_table_privilege(current_user, $1, $2)`, tb, priv) {
				t.Errorf("%s has %s on %s", e.appUser, priv, tb)
			}
		}
		denied(t, app, "TRUNCATE "+tb)
		denied(t, app, "DROP TABLE "+tb)
		denied(t, app, "ALTER TABLE "+tb+" ADD COLUMN b2lp_probe integer")
	}
	// A real DML round trip on a table with an identity sequence
	// (job_events): UPDATE/DELETE of the outbox and a sequence-backed insert
	// are covered by the workload; here: an UPDATE that touches nothing.
	allowed(t, app, "UPDATE jobs SET updated_at = updated_at WHERE false")
	allowed(t, app, "DELETE FROM outbox WHERE false")
	q := pgx.Identifier{e.schema}.Sanitize()
	for _, stmt := range []string{
		"CREATE TABLE " + q + ".b2lp_priv_probe (id integer)",
		"CREATE TABLE public.b2lp_priv_probe (id integer)",
		"CREATE VIEW " + q + ".b2lp_priv_probe AS SELECT 1",
		"CREATE INDEX b2lp_priv_probe ON jobs (created_at)",
		"CREATE SCHEMA b2lp_priv_probe",
		"CREATE FUNCTION " + q + ".b2lp_priv_probe() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
		"CREATE TRIGGER b2lp_priv_probe BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION jobs_plan_immutable()",
		"ALTER TABLE jobs DISABLE TRIGGER ALL",
		"DROP FUNCTION jobs_plan_immutable() CASCADE",
		"DROP EXTENSION vector",
		"CREATE EXTENSION IF NOT EXISTS hstore",
		"CREATE ROLE b2lp_priv_probe",
		"ALTER ROLE " + pgx.Identifier{e.appUser}.Sanitize() + " SUPERUSER",
		"SET ROLE " + pgx.Identifier{e.migUser}.Sanitize(),
		"SELECT rolpassword FROM pg_authid",
		"COPY jobs FROM PROGRAM 'true'",
		"ALTER SYSTEM SET log_statement = 'all'",
	} {
		denied(t, app, stmt)
	}
	// Schema history: readable (roles verify the schema at startup).
	if n := scalar[int64](t, app, `SELECT count(*) FROM schema_migrations`); n < 1 {
		t.Errorf("schema_migrations has %d rows", n)
	}
	m, err := postgres.NewMigrator(app, e.schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Verify(ctx(t)); err != nil {
		t.Errorf("verify as %s: %v", e.appUser, err)
	}
}

// The migration role owns and migrates the schema but is no administrator.
func TestMigrationRole(t *testing.T) {
	e := load(t)
	mig := pool(t, e.migrator, e.schema)
	m, err := postgres.NewMigrator(mig, e.schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Verify(ctx(t)); err != nil {
		t.Errorf("verify as %s: %v", e.migUser, err)
	}
	applied, err := m.Apply(ctx(t))
	if err != nil || len(applied) != 0 {
		t.Errorf("re-apply as %s: applied %v, err %v", e.migUser, applied, err)
	}
	// Owner: DDL on its own tables is possible (rolled back).
	allowed(t, mig, "ALTER TABLE jobs ADD COLUMN b2lp_probe integer")
	for _, stmt := range []string{
		"CREATE ROLE b2lp_priv_probe",
		"CREATE DATABASE b2lp_priv_probe",
		"ALTER ROLE " + pgx.Identifier{e.migUser}.Sanitize() + " SUPERUSER",
		"ALTER SYSTEM SET log_statement = 'all'",
		"SELECT rolpassword FROM pg_authid",
		"COPY jobs FROM PROGRAM 'true'",
		"DROP EXTENSION vector",
		"SET ROLE " + pgx.Identifier{e.appUser}.Sanitize(),
	} {
		denied(t, mig, stmt)
	}
}

// -create-schema as the migration role: a new schema is created and migrated
// (pgvector's CREATE EXTENSION IF NOT EXISTS is a no-op for a non-superuser),
// and the runtime role can use it at once through the default privileges,
// without DDL rights. The schema is dropped afterwards.
func TestCreateSchemaAndDefaultPrivileges(t *testing.T) {
	e := load(t)
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	schema := "b2lp_priv_" + hex.EncodeToString(b)
	mig := pool(t, e.migrator, schema)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := mig.Exec(c, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Errorf("drop test schema %s: %v", schema, err)
		}
	})
	m, err := postgres.NewMigrator(mig, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.CreateSchema = true
	applied, err := m.Apply(ctx(t))
	if err != nil || len(applied) == 0 {
		t.Fatalf("create-schema apply as %s: applied %v, err %v", e.migUser, applied, err)
	}
	if err := m.Verify(ctx(t)); err != nil {
		t.Fatal(err)
	}
	app := pool(t, e.app, schema)
	am, err := postgres.NewMigrator(app, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := am.Verify(ctx(t)); err != nil {
		t.Errorf("runtime role cannot verify the new schema: %v", err)
	}
	ts := tables(t, app, schema)
	if len(ts) < 10 {
		t.Fatalf("new schema: %d tables visible", len(ts))
	}
	for _, tb := range ts {
		allowed(t, app, "SELECT 1 FROM "+tb+" LIMIT 1 FOR UPDATE")
		if !scalar[bool](t, app, `SELECT has_table_privilege(current_user, $1, 'INSERT') AND has_table_privilege(current_user, $1, 'UPDATE') AND has_table_privilege(current_user, $1, 'DELETE')`, tb) {
			t.Errorf("default privileges missing on %s", tb)
		}
		denied(t, app, "TRUNCATE "+tb)
	}
	// Identity sequence of job_events: usable through the default privileges.
	if !scalar[bool](t, app, `SELECT bool_and(has_sequence_privilege(current_user, c.oid, 'USAGE')) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind = 'S'`, schema) {
		t.Error("default sequence privileges missing")
	}
	denied(t, app, "CREATE TABLE "+pgx.Identifier{schema}.Sanitize()+".b2lp_priv_probe (id integer)")
	denied(t, app, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
}

// In a running stack, every long-running role is connected as the runtime
// role (never as the administrator or the migration role).
func TestLiveRolesUseRuntimeRole(t *testing.T) {
	e := load(t)
	if os.Getenv("BOOELUO_DBPRIV_EXPECT_SESSIONS") != "1" {
		t.Skip("BOOELUO_DBPRIV_EXPECT_SESSIONS=1 is not set (no live stack)")
	}
	admin := pool(t, e.admin, e.schema)
	rows, err := admin.Query(ctx(t), `SELECT application_name, string_agg(DISTINCT usename::text, ',') FROM pg_stat_activity
		WHERE datname = current_database() AND application_name LIKE 'booeluo-%' AND application_name <> 'booeluo-dbprivileges-test'
		GROUP BY application_name ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for rows.Next() {
		var app, users string
		if err := rows.Scan(&app, &users); err != nil {
			t.Fatal(err)
		}
		seen[app] = users
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{"booeluo-api", "booeluo-coordinator", "booeluo-outbox", "booeluo-worker-embedding"} {
		if seen[r] != e.appUser {
			t.Errorf("%s sessions use %q, want only %s (all: %v)", r, seen[r], e.appUser, seen)
		}
	}
	if m := seen["booeluo-migrate"]; m != "" && m != e.migUser {
		t.Errorf("migrate session uses %q", seen["booeluo-migrate"])
	}
}
