package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// booruMigrationPostgresPath is the YAML path of the native migration block.
const booruMigrationPostgresPath = "booru.migration.postgres"

// BooruNativeOptions are the inputs of LoadBooruNative.
type BooruNativeOptions struct {
	// Path is the configuration file (the same file the roles use).
	Path string
	// LookupEnv defaults to os.LookupEnv; ReadFile to the size-limited
	// regular-file reader of Load.
	LookupEnv func(string) (string, bool)
	ReadFile  func(string) ([]byte, error)
	// Migration also resolves booru.migration.postgres (the native
	// migration/setup credentials). Without it no migration secret is read.
	Migration bool
}

// BooruNative is the deployment-only view of the Booru configuration: the
// resolved native database connections (with secrets) of the Moebooru
// runtime and, when requested, of its migration step.
type BooruNative struct {
	InstanceID string
	PublicURL  string
	Runtime    PostgresConfig
	// Migration is set only with BooruNativeOptions.Migration.
	Migration *PostgresConfig
	Sources   PostgresSources
	Warnings  []string
}

// LoadBooruNative is the deployment/native-configuration boundary for
// booru.postgres. It is used only by the Moebooru deployment (cmd/
// booru-config), never by a Processing role, and it never resolves or reads
// a Processing credential: from the top-level postgres block (YAML and
// BOOELUO_POSTGRES_* environment) it takes only the endpoint settings that
// ResolveBooruPostgres inherits.
func LoadBooruNative(opts BooruNativeOptions) (*BooruNative, error) {
	if opts.LookupEnv == nil {
		opts.LookupEnv = os.LookupEnv
	}
	if opts.ReadFile == nil {
		opts.ReadFile = readFileLimited
	}
	if opts.Path == "" {
		return nil, errors.New("config: path is required")
	}
	raw, err := opts.ReadFile(opts.Path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", opts.Path, err)
	}
	cfg := defaults()
	if err := decodeStrict(raw, &cfg); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", opts.Path, err)
	}
	// Endpoint settings of the baseline only (no secret source is read).
	base := cfg.Postgres
	for env, set := range map[string]func(string) error{
		"POSTGRES_HOST":        func(v string) error { base.Host = v; return nil },
		"POSTGRES_PORT":        func(v string) (err error) { base.Port, err = strconv.Atoi(v); return err },
		"POSTGRES_SSLMODE":     func(v string) error { base.SSLMode = v; return nil },
		"POSTGRES_SSLROOTCERT": func(v string) error { base.SSLRootCert = v; return nil },
	} {
		if v, ok := opts.LookupEnv(EnvPrefix + env); ok && v != "" {
			if err := set(v); err != nil {
				return nil, fmt.Errorf("config: %s%s: %w", EnvPrefix, env, err)
			}
		}
	}
	base.SSLRootCertPEM = Secret{}
	if v, ok := opts.LookupEnv(EnvPrefix + "POSTGRES_SSLROOTCERT_PEM"); ok && v != "" {
		base.SSLRootCertPEM = NewSecret(v)
	} else if !cfg.Postgres.SSLRootCertPEM.Empty() {
		base.SSLRootCertPEM = cfg.Postgres.SSLRootCertPEM
	}

	rt, src, warns, err := ResolveBooruPostgres(base, cfg.Booru.Postgres,
		BooruResolveOptions{LookupEnv: opts.LookupEnv, ReadFile: opts.ReadFile})
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if rt.Schema != DefaultPostgresSchema {
		return nil, fmt.Errorf("config: booru.postgres.schema %q is not supported: Moebooru keeps every object in schema public (use a separate database)", rt.Schema)
	}
	n := &BooruNative{InstanceID: cfg.Booru.InstanceID, PublicURL: cfg.Booru.PublicURL, Runtime: rt, Sources: src, Warnings: warns}
	if opts.Migration {
		m, err := resolveBooruMigration(rt, cfg.Booru.Migration.Postgres, opts.LookupEnv, opts.ReadFile)
		if err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		n.Migration = &m
	}
	return n, nil
}

// resolveBooruMigration resolves booru.migration.postgres on top of the
// resolved runtime connection: it inherits host, port, database, schema,
// sslmode and (unless it sets TLS settings of its own) the CA; it never
// inherits user, password, secret directory or client certificate/key, and
// its user must differ from the runtime user (separate privileges).
// Environment: BOOELUO_BOORU_MIGRATION_POSTGRES_<FIELD>.
func resolveBooruMigration(rt PostgresConfig, o PostgresOverride, lookup func(string) (string, bool), readFile func(string) ([]byte, error)) (PostgresConfig, error) {
	path := booruMigrationPostgresPath
	ov := buildOverlay(path, "BOORU_MIGRATION", o, nil, lookup)
	if len(ov.errs) > 0 {
		return PostgresConfig{}, errors.Join(ov.errs...)
	}
	eff := PostgresConfig{Host: rt.Host, Port: rt.Port, Database: rt.Database, Schema: rt.Schema, SSLMode: rt.SSLMode}
	if !ov.groupPresent(pgTLS) {
		eff.SSLRootCert, eff.SSLRootCertPEM = rt.SSLRootCert, rt.SSLRootCertPEM
	}
	for key, e := range ov.set {
		setPostgresField(&eff, key, e.val)
	}
	r := &secrets.Resolver{ReadFile: readFile, LookupEnv: lookup}
	pw, err := r.Resolve(secrets.Source{Name: path + ".password", Value: eff.Password, File: eff.PasswordFile}, secrets.ModeLine)
	if err != nil {
		return PostgresConfig{}, err
	}
	eff.Password = pw
	if dir := eff.CNPGSecretDir; dir != "" {
		app, err := secrets.ReadCNPGAppSecret(dir)
		if err != nil {
			return PostgresConfig{}, fmt.Errorf("%s.cnpg_secret_dir: %w", path, err)
		}
		if !ov.present["user"] {
			eff.User = app.Username
		}
		if eff.Password.Empty() {
			eff.Password = app.Password
		}
	}
	m, err := resolveTLS(r, path+" TLS", eff.TLSDir,
		tlsItem{name: path + ".sslrootcert", file: eff.SSLRootCert, value: eff.SSLRootCertPEM, dirKey: secrets.TLSKeyCA},
		tlsItem{name: path + ".sslcert", file: eff.SSLCert, value: eff.SSLCertPEM, dirKey: secrets.TLSKeyCert},
		tlsItem{name: path + ".sslkey", file: eff.SSLKey, value: eff.SSLKeyPEM, dirKey: secrets.TLSKeyKey})
	if err != nil {
		return PostgresConfig{}, err
	}
	eff.TLS = m
	var errs []error
	if eff.User == "" {
		errs = append(errs, fmt.Errorf("%s.user is required: it is never inherited", path))
	} else if eff.User == rt.User {
		errs = append(errs, fmt.Errorf("%s.user must differ from booru.postgres.user: migration and runtime privileges are separate", path))
	}
	if eff.Password.Empty() {
		errs = append(errs, fmt.Errorf("%s password is required (password_file, cnpg_secret_dir or password): it is never inherited", path))
	}
	if eff.Database != rt.Database || eff.Schema != rt.Schema {
		errs = append(errs, fmt.Errorf("%s must use the database and schema of booru.postgres", path))
	}
	return eff, errors.Join(errs...)
}

// NativeDatabaseURL renders p as a libpq/Rails connection URL for the
// Moebooru native connection manager (MB_DATABASE_URL). TLS material must
// be given as files (sslrootcert, sslcert, sslkey); inline PEM is rejected
// because the native client reads paths. The result contains the password:
// it is handed to the native process environment only and must never be
// logged or written to a persistent file.
func NativeDatabaseURL(p PostgresConfig) (string, error) {
	if len(p.TLS.CA) > 0 && p.TLS.CAFile == "" || len(p.TLS.Cert) > 0 && p.TLS.CertFile == "" || !p.TLS.Key.Empty() && p.TLS.KeyFile == "" {
		return "", errors.New("booru native database: TLS material must be configured as files (sslrootcert/sslcert/sslkey or tls_dir), not inline PEM")
	}
	u := url.URL{Scheme: "postgres", Host: p.Host + ":" + strconv.Itoa(p.Port), Path: "/" + p.Database,
		User: url.UserPassword(p.User, p.Password.Reveal())}
	q := url.Values{}
	q.Set("sslmode", p.SSLMode)
	if p.TLS.CAFile != "" {
		q.Set("sslrootcert", p.TLS.CAFile)
	}
	if p.TLS.CertFile != "" {
		q.Set("sslcert", p.TLS.CertFile)
		q.Set("sslkey", p.TLS.KeyFile)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}
