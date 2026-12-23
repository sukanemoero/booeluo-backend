package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Resolution of module PostgreSQL overrides (see PostgresOverride for the
// contract). Load resolves the role's own block with resolveRolePostgres;
// booru.postgres is resolved only by ResolveBooruPostgres.

// booruPostgresPath is the YAML path of the Booru database block.
const booruPostgresPath = "booru.postgres"

// pgGroup classifies settings for whole-group replacement.
type pgGroup int

const (
	pgSingle pgGroup = iota // replaced field by field
	pgCred                  // password, password_file, cnpg_secret_dir
	pgTLS                   // sslrootcert, sslcert, sslkey, their _pem forms, tls_dir
)

type pgKind int

const (
	kindText   pgKind = iota // identifiers, host, sslmode
	kindInt                  // port, max_conns
	kindPath                 // file and directory paths
	kindSecret               // direct passwords and inline PEM
)

type pgField struct {
	key   string
	group pgGroup
	kind  pgKind
}

// postgresFields lists every PostgresConfig setting (YAML key order).
var postgresFields = []pgField{
	{"host", pgSingle, kindText}, {"port", pgSingle, kindInt}, {"database", pgSingle, kindText},
	{"user", pgSingle, kindText}, {"schema", pgSingle, kindText}, {"sslmode", pgSingle, kindText},
	{"sslrootcert", pgTLS, kindPath}, {"sslrootcert_pem", pgTLS, kindSecret},
	{"sslcert", pgTLS, kindPath}, {"sslcert_pem", pgTLS, kindSecret},
	{"sslkey", pgTLS, kindPath}, {"sslkey_pem", pgTLS, kindSecret},
	{"tls_dir", pgTLS, kindPath}, {"max_conns", pgSingle, kindInt},
	{"password_file", pgCred, kindPath}, {"password", pgCred, kindSecret}, {"cnpg_secret_dir", pgCred, kindPath},
}

// envSuffix is the environment variable suffix of a setting (HOST,
// SSLROOTCERT_PEM, ...).
func envSuffix(key string) string { return strings.ToUpper(key) }

// overrideValue returns the YAML value of key in o and whether it is set.
func overrideValue(o PostgresOverride, key string) (string, bool) {
	str := func(p *string) (string, bool) {
		if p == nil {
			return "", false
		}
		return *p, true
	}
	num := func(p *int) (string, bool) {
		if p == nil {
			return "", false
		}
		return strconv.Itoa(*p), true
	}
	sec := func(p *Secret) (string, bool) {
		if p == nil {
			return "", false
		}
		return p.Reveal(), true
	}
	switch key {
	case "host":
		return str(o.Host)
	case "port":
		return num(o.Port)
	case "database":
		return str(o.Database)
	case "user":
		return str(o.User)
	case "schema":
		return str(o.Schema)
	case "sslmode":
		return str(o.SSLMode)
	case "sslrootcert":
		return str(o.SSLRootCert)
	case "sslrootcert_pem":
		return sec(o.SSLRootCertPEM)
	case "sslcert":
		return str(o.SSLCert)
	case "sslcert_pem":
		return sec(o.SSLCertPEM)
	case "sslkey":
		return str(o.SSLKey)
	case "sslkey_pem":
		return sec(o.SSLKeyPEM)
	case "tls_dir":
		return str(o.TLSDir)
	case "max_conns":
		return num(o.MaxConns)
	case "password_file":
		return str(o.PasswordFile)
	case "password":
		return sec(o.Password)
	case "cnpg_secret_dir":
		return str(o.CNPGSecretDir)
	}
	return "", false
}

// setPostgresField stores a validated value. Integers were checked by
// validateOverrideValue.
func setPostgresField(p *PostgresConfig, key, v string) {
	n, _ := strconv.Atoi(v)
	switch key {
	case "host":
		p.Host = v
	case "port":
		p.Port = n
	case "database":
		p.Database = v
	case "user":
		p.User = v
	case "schema":
		p.Schema = v
	case "sslmode":
		p.SSLMode = v
	case "sslrootcert":
		p.SSLRootCert = v
	case "sslrootcert_pem":
		p.SSLRootCertPEM = NewSecret(v)
	case "sslcert":
		p.SSLCert = v
	case "sslcert_pem":
		p.SSLCertPEM = NewSecret(v)
	case "sslkey":
		p.SSLKey = v
	case "sslkey_pem":
		p.SSLKeyPEM = NewSecret(v)
	case "tls_dir":
		p.TLSDir = v
	case "max_conns":
		p.MaxConns = n
	case "password_file":
		p.PasswordFile = v
	case "password":
		p.Password = NewSecret(v)
	case "cnpg_secret_dir":
		p.CNPGSecretDir = v
	}
}

// clearPostgresGroup resets every setting of group g (and the resolved
// material it feeds).
func clearPostgresGroup(p *PostgresConfig, g pgGroup) {
	switch g {
	case pgCred:
		p.Password, p.PasswordFile, p.CNPGSecretDir = Secret{}, "", ""
	case pgTLS:
		p.SSLRootCert, p.SSLCert, p.SSLKey, p.TLSDir = "", "", "", ""
		p.SSLRootCertPEM, p.SSLCertPEM, p.SSLKeyPEM = Secret{}, Secret{}, Secret{}
		p.TLS = TLSMaterial{}
	}
}

// validateOverrideValue checks one explicitly set module value. name is
// the module path of the setting (e.g. api.postgres.host, with its
// environment variable when it came from one). Secret values are never
// included in the error.
func validateOverrideValue(name string, f pgField, v string) error {
	if v == "" {
		return fmt.Errorf("%s is set but empty", name)
	}
	switch f.kind {
	case kindInt:
		n, err := strconv.Atoi(v)
		lo, hi := 1, 65535
		if f.key == "max_conns" {
			lo, hi = MinPostgresMaxConns, MaxPostgresMaxConns
		}
		if err != nil || n < lo || n > hi {
			return fmt.Errorf("%s %q must be an integer between %d and %d", name, v, lo, hi)
		}
	case kindPath:
		if strings.ContainsAny(v, "\x00\n\r") {
			return fmt.Errorf("%s must be a single path", name)
		}
	case kindText:
		switch f.key {
		case "host":
			if !secrets.ValidHost(v) {
				return fmt.Errorf("%s %q must be a single host name or address (no lists, spaces or URL delimiters)", name, v)
			}
		case "database", "user":
			if !identRe.MatchString(v) {
				return fmt.Errorf("%s %q must match %s", name, v, identRe)
			}
		case "schema":
			if err := ValidPostgresSchema(v); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		case "sslmode":
			if !validSSLModes[v] {
				return fmt.Errorf("%s %q must be one of disable, allow, prefer, require, verify-ca, verify-full", name, v)
			}
		}
	}
	return nil
}

// overlayEntry is one valid, explicitly set module value.
type overlayEntry struct {
	val string
	src Source
}

// overlay is the explicitly set part of one <module>.postgres block:
// module environment over module YAML, per setting.
type overlay struct {
	path    string                  // e.g. api.postgres
	set     map[string]overlayEntry // valid values
	present map[string]bool         // set keys, valid or not
	errs    []error
}

// buildOverlay collects the explicit settings of a module block. yamlKeys
// are the keys present in the YAML block (a key with a null value is
// present but has a nil pointer: an explicit empty value). lookup may be
// nil (no environment).
func buildOverlay(path, envModule string, o PostgresOverride, yamlKeys map[string]bool, lookup func(string) (string, bool)) overlay {
	ov := overlay{path: path, set: map[string]overlayEntry{}, present: map[string]bool{}}
	for _, f := range postgresFields {
		name := path + "." + f.key
		var v string
		var src Source
		env := EnvPrefix + envModule + "_POSTGRES_" + envSuffix(f.key)
		ev, fromEnv := "", false
		if lookup != nil && envModule != "" {
			ev, fromEnv = lookup(env)
		}
		if fromEnv {
			v, src = ev, Source("env:"+env)
			name += " (" + env + ")"
		} else if yv, ok := overrideValue(o, f.key); ok {
			v, src = yv, Source("yaml:"+path+"."+f.key)
		} else if yamlKeys[f.key] {
			ov.present[f.key] = true
			ov.errs = append(ov.errs, fmt.Errorf("%s is set but empty", name))
			continue
		} else {
			continue
		}
		ov.present[f.key] = true
		if err := validateOverrideValue(name, f, v); err != nil {
			ov.errs = append(ov.errs, err)
			continue
		}
		ov.set[f.key] = overlayEntry{val: v, src: src}
	}
	return ov
}

// groupPresent reports whether any setting of g is explicitly set.
func (ov overlay) groupPresent(g pgGroup) bool {
	for _, f := range postgresFields {
		if f.group == g && ov.present[f.key] {
			return true
		}
	}
	return false
}

// validateBooruShape checks the YAML of booru.postgres without resolving
// anything: null keys and malformed literal values are rejected. It never
// looks up environment variables or reads files.
func validateBooruShape(o PostgresOverride, yamlKeys map[string]bool) []error {
	return buildOverlay(booruPostgresPath, "", o, yamlKeys, nil).errs
}

// roleModule names the <module>.postgres block of role r and its
// environment variable module (BOOELUO_<env>_POSTGRES_*). migrate (and an
// unknown role) has none: it always uses the top-level block.
func (c *Config) roleModule() (path, env string, o PostgresOverride) {
	switch c.Role {
	case RoleAPI:
		return "api.postgres", "API", c.API.Postgres
	case RoleCoordinator:
		return "coordinator.postgres", "COORDINATOR", c.Coordinator.Postgres
	case RoleOutbox:
		return "outbox.postgres", "OUTBOX", c.Outbox.Postgres
	case RoleWorkerEmbedding:
		return "embedding.postgres", "EMBEDDING", c.Embedding.Postgres
	case RoleWorkerIngestion:
		return "ingestion.postgres", "INGESTION", c.Ingestion.Postgres
	case RoleWorkerMetadata:
		return "metadata.postgres", "METADATA", c.Metadata.Postgres
	case RoleWorkerAttributes:
		return "attributes.postgres", "ATTRIBUTES", c.Attributes.Postgres
	case RoleWorkerVision:
		return "vision.postgres", "VISION", c.Vision.Postgres
	}
	return "", "", PostgresOverride{}
}

// baselineSources is the provenance of the resolved top-level block p
// (used when the role has no module override).
func baselineSources(p PostgresConfig, explicit postgresExplicit, lookup func(string) (string, bool), filled postgresFilled) PostgresSources {
	src := make(PostgresSources, len(postgresFields))
	cnpg := Source("cnpg:" + p.CNPGSecretDir)
	for _, f := range postgresFields {
		env := EnvPrefix + "POSTGRES_" + envSuffix(f.key)
		switch {
		case lookupSet(lookup, env):
			src[f.key] = Source("env:" + env)
		case explicit.yaml[f.key]:
			src[f.key] = Source("yaml:postgres." + f.key)
		default:
			src[f.key] = "default"
		}
	}
	for key, ok := range map[string]bool{"host": filled.host, "port": filled.port, "database": filled.database, "user": filled.user} {
		if ok {
			src[key] = cnpg
		}
	}
	// The password is the resolved value: a file wins over a direct
	// value, which wins over the secret directory.
	switch {
	case p.PasswordFile != "":
		src["password"] = src["password_file"]
	case filled.password:
		src["password"] = cnpg
	}
	return src
}

func lookupSet(lookup func(string) (string, bool), name string) bool {
	if lookup == nil {
		return false
	}
	_, ok := lookup(name)
	return ok
}

// resolveRolePostgres resolves cfg.Postgres for the role: the top-level
// baseline with its existing precedence, refined by the role's
// <module>.postgres block (module environment > module YAML > module
// cnpg_secret_dir > baseline, per setting; the credential and TLS groups
// replaced whole). Invalid module settings and violated module rules are
// recorded in cfg.overrideErrs (reported by Validate); failures to read a
// secret source are returned.
func resolveRolePostgres(cfg *Config, r *secrets.Resolver, explicit postgresExplicit, lookup func(string) (string, bool)) error {
	path, envModule, o := cfg.roleModule()
	var ov overlay
	if path != "" {
		ov = buildOverlay(path, envModule, o, explicit.modules[path], lookup)
		cfg.overrideErrs = append(cfg.overrideErrs, ov.errs...)
	}
	credSet, tlsSet := ov.groupPresent(pgCred), ov.groupPresent(pgTLS)

	base := cfg.Postgres
	filled, err := resolvePostgres(&base, r, explicit, !credSet, !tlsSet)
	if err != nil {
		return err
	}
	if len(ov.present) == 0 {
		// No override: exactly the top-level resolution.
		cfg.Postgres, cfg.postgresSources = base, baselineSources(base, explicit, lookup, filled)
		return nil
	}

	eff := base
	src := make(PostgresSources, len(postgresFields))
	for _, f := range postgresFields {
		src[f.key] = Source("inherited:postgres." + f.key)
	}
	for _, g := range []struct {
		group pgGroup
		set   bool
	}{{pgCred, credSet}, {pgTLS, tlsSet}} {
		if !g.set {
			continue
		}
		clearPostgresGroup(&eff, g.group)
		for _, f := range postgresFields {
			if f.group == g.group {
				src[f.key] = "default"
			}
		}
	}
	for key, e := range ov.set {
		setPostgresField(&eff, key, e.val)
		src[key] = e.src
	}

	// moduleSet reports whether the module (YAML, environment or its
	// secret directory) supplies key.
	cnpgFilled := map[string]bool{}
	moduleSet := func(key string) bool { return ov.present[key] || cnpgFilled[key] }

	if credSet {
		pw, err := r.Resolve(secrets.Source{Name: path + ".password", Value: eff.Password, File: eff.PasswordFile}, secrets.ModeLine)
		if err != nil {
			return err
		}
		eff.Password = pw
		if eff.PasswordFile != "" {
			src["password"] = src["password_file"]
		}
		if dir := eff.CNPGSecretDir; dir != "" {
			app, err := secrets.ReadCNPGAppSecret(dir)
			if err != nil {
				return fmt.Errorf("%s.cnpg_secret_dir: %w", path, err)
			}
			cnpg := Source("cnpg:" + dir)
			fill := func(key string, ok bool, apply func()) {
				if ok && !ov.present[key] {
					apply()
					src[key], cnpgFilled[key] = cnpg, true
				}
			}
			fill("host", app.Host != "", func() { eff.Host = app.Host })
			fill("port", app.Port != 0, func() { eff.Port = app.Port })
			fill("database", app.DBName != "", func() { eff.Database = app.DBName })
			fill("user", true, func() { eff.User = app.Username })
			if eff.Password.Empty() {
				eff.Password, src["password"] = app.Password, cnpg
			}
		}
	}
	if tlsSet {
		m, err := resolveTLS(r, path+" TLS", eff.TLSDir,
			tlsItem{name: path + ".sslrootcert", file: eff.SSLRootCert, value: eff.SSLRootCertPEM, dirKey: secrets.TLSKeyCA},
			tlsItem{name: path + ".sslcert", file: eff.SSLCert, value: eff.SSLCertPEM, dirKey: secrets.TLSKeyCert},
			tlsItem{name: path + ".sslkey", file: eff.SSLKey, value: eff.SSLKeyPEM, dirKey: secrets.TLSKeyKey})
		if err != nil {
			return err
		}
		eff.TLS = m
	}

	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	// A replaced credential group means the baseline secret directory was
	// not read, so settings it would have supplied are unknown.
	baselineUnknown := map[string]bool{}
	if credSet && base.CNPGSecretDir != "" {
		for key, isExplicit := range map[string]bool{"host": explicit.host, "port": explicit.port, "user": explicit.user, "database": explicit.database} {
			if isExplicit {
				continue
			}
			baselineUnknown[key] = true
			if key != "database" && !moduleSet(key) {
				add("%s.%s must be set: %s replaces the credential group, so postgres.cnpg_secret_dir (which may supply postgres.%s) is not read",
					path, key, path, key)
			}
		}
		if baselineUnknown["database"] {
			add("postgres.database must be set explicitly (YAML or BOOELUO_POSTGRES_DATABASE) when %s replaces the credential group: postgres.cnpg_secret_dir is not read, so the same-database rule cannot be checked",
				path)
		}
	}
	// Same logical database: database and schema equal the baseline.
	if moduleSet("database") && !baselineUnknown["database"] && eff.Database != base.Database {
		add("%s.database %q must equal postgres.database %q: every Processing role and migrate use the same logical database",
			path, eff.Database, base.Database)
	}
	if moduleSet("schema") && eff.Schema != base.Schema {
		add("%s.schema %q must equal postgres.schema %q: every Processing role and migrate use the same schema",
			path, eff.Schema, base.Schema)
	}
	// A client certificate/key is bound to the baseline target.
	if !tlsSet && (len(eff.TLS.Cert) > 0 || !eff.TLS.Key.Empty()) {
		changed := eff.Host != base.Host || eff.Port != base.Port || eff.Database != base.Database || eff.User != base.User ||
			baselineUnknown["host"] || baselineUnknown["port"] || baselineUnknown["user"]
		if changed {
			add("%s changes host, port, database or user but would inherit the postgres client certificate and key, which are bound to the baseline target; set the TLS settings of %s (sslcert/sslkey, their _pem forms or tls_dir)",
				path, path)
		}
	}
	cfg.overrideErrs = append(cfg.overrideErrs, errs...)
	cfg.Postgres, cfg.postgresSources, cfg.postgresModule = eff, src, path
	return nil
}

// postgresSettingName is the name of a postgres setting in validation
// messages: the module path when the role's module block supplied it.
func (c *Config) postgresSettingName(key string) string {
	s := string(c.postgresSources[key])
	if c.postgresModule != "" && s != "default" && !strings.HasPrefix(s, "inherited:") {
		return c.postgresModule + "." + key
	}
	return "postgres." + key
}

// BooruResolveOptions are the sources ResolveBooruPostgres may consult.
type BooruResolveOptions struct {
	// LookupEnv looks up BOOELUO_BOORU_POSTGRES_* variables. Nil: no
	// environment is consulted.
	LookupEnv func(string) (string, bool)
	// ReadFile reads booru.postgres.password_file and TLS files. Nil: the
	// size-limited regular-file reader Load uses. Secret and TLS
	// directories are always read from the file system (confined).
	ReadFile func(string) ([]byte, error)
}

// ResolveBooruPostgres resolves booru.postgres, Moebooru's own database
// connection, for the deployment/native-configuration layer. No Go role
// opens a pool with the result, and Load never calls it.
//
// base is the top-level Processing baseline (a resolved PostgresConfig).
// Only endpoint settings are inherited from it: host, port, sslmode, and,
// unless booru.postgres sets any TLS setting, the sslrootcert path and
// the inline sslrootcert_pem of base (a CA that base takes only from its
// tls_dir or from BOOELUO_POSTGRES_SSLROOTCERT_PEM is not inherited). User,
// database, schema, max_conns, the credential group (password,
// password_file, cnpg_secret_dir), tls_dir and the client certificate/key
// are never inherited. Per setting: BOOELUO_BOORU_POSTGRES_* > o (YAML) >
// booru.postgres.cnpg_secret_dir (fills only settings still unset) >
// inherited endpoint > default (port 5432, schema public, sslmode
// disable; max_conns 0 = native default).
//
// The result has the password and TLS material resolved (file > secret
// directory > direct value). database, user and a password source are
// required, as is a host (own or inherited); every problem is reported in
// one joined error naming booru.postgres settings, never values. Warnings
// name settings only.
func ResolveBooruPostgres(base PostgresConfig, o PostgresOverride, opts BooruResolveOptions) (PostgresConfig, PostgresSources, []string, error) {
	readFile := opts.ReadFile
	if readFile == nil {
		readFile = readFileLimited
	}
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	path := booruPostgresPath
	ov := buildOverlay(path, "BOORU", o, nil, lookup)
	if len(ov.errs) > 0 {
		return PostgresConfig{}, nil, nil, errors.Join(ov.errs...)
	}
	tlsSet := ov.groupPresent(pgTLS)

	eff := PostgresConfig{Port: 5432, Schema: DefaultPostgresSchema, SSLMode: "disable"}
	src := make(PostgresSources, len(postgresFields))
	for _, f := range postgresFields {
		src[f.key] = "default"
	}
	inherit := func(key string, ok bool, apply func()) {
		if ok {
			apply()
			src[key] = Source("inherited:postgres." + key)
		}
	}
	inherit("host", base.Host != "", func() { eff.Host = base.Host })
	inherit("port", base.Port != 0, func() { eff.Port = base.Port })
	inherit("sslmode", base.SSLMode != "", func() { eff.SSLMode = base.SSLMode })
	if !tlsSet {
		inherit("sslrootcert", base.SSLRootCert != "", func() { eff.SSLRootCert = base.SSLRootCert })
		inherit("sslrootcert_pem", !base.SSLRootCertPEM.Empty(), func() { eff.SSLRootCertPEM = base.SSLRootCertPEM })
	}
	for key, e := range ov.set {
		setPostgresField(&eff, key, e.val)
		src[key] = e.src
	}

	r := &secrets.Resolver{ReadFile: readFile, LookupEnv: lookup}
	pw, err := r.Resolve(secrets.Source{Name: path + ".password", Value: eff.Password, File: eff.PasswordFile}, secrets.ModeLine)
	if err != nil {
		return PostgresConfig{}, nil, nil, err
	}
	eff.Password = pw
	if eff.PasswordFile != "" {
		src["password"] = src["password_file"]
	}
	if dir := eff.CNPGSecretDir; dir != "" {
		app, err := secrets.ReadCNPGAppSecret(dir)
		if err != nil {
			return PostgresConfig{}, nil, nil, fmt.Errorf("%s.cnpg_secret_dir: %w", path, err)
		}
		cnpg := Source("cnpg:" + dir)
		fill := func(key string, ok bool, apply func()) {
			if ok && !ov.present[key] {
				apply()
				src[key] = cnpg
			}
		}
		fill("host", app.Host != "", func() { eff.Host = app.Host })
		fill("port", app.Port != 0, func() { eff.Port = app.Port })
		fill("database", app.DBName != "", func() { eff.Database = app.DBName })
		fill("user", true, func() { eff.User = app.Username })
		if eff.Password.Empty() {
			eff.Password, src["password"] = app.Password, cnpg
		}
	}
	m, err := resolveTLS(r, path+" TLS", eff.TLSDir,
		tlsItem{name: path + ".sslrootcert", file: eff.SSLRootCert, value: eff.SSLRootCertPEM, dirKey: secrets.TLSKeyCA},
		tlsItem{name: path + ".sslcert", file: eff.SSLCert, value: eff.SSLCertPEM, dirKey: secrets.TLSKeyCert},
		tlsItem{name: path + ".sslkey", file: eff.SSLKey, value: eff.SSLKeyPEM, dirKey: secrets.TLSKeyKey})
	if err != nil {
		return PostgresConfig{}, nil, nil, err
	}
	eff.TLS = m

	var errs []error
	if eff.Host == "" {
		errs = append(errs, fmt.Errorf("%s.host is required (set it, its cnpg_secret_dir host, or postgres.host)", path))
	}
	if eff.Database == "" {
		errs = append(errs, fmt.Errorf("%s.database is required: it is never inherited from postgres", path))
	}
	if eff.User == "" {
		errs = append(errs, fmt.Errorf("%s.user is required: it is never inherited from postgres", path))
	}
	if eff.Password.Empty() {
		errs = append(errs, fmt.Errorf("%s password is required (%s.password_file / BOOELUO_BOORU_POSTGRES_PASSWORD_FILE, %s.cnpg_secret_dir, or %s.password / BOOELUO_BOORU_POSTGRES_PASSWORD): it is never inherited from postgres",
			path, path, path, path))
	}
	if eff.SSLMode == "disable" && !eff.TLS.Empty() {
		errs = append(errs, fmt.Errorf("%s TLS material is configured but its sslmode is disable; set require, verify-ca or verify-full", path))
	}
	warnings := r.Warnings()
	if eff.Host != base.Host {
		for _, key := range []string{"sslmode", "sslrootcert", "sslrootcert_pem"} {
			if src[key] == Source("inherited:postgres."+key) {
				warnings = append(warnings, fmt.Sprintf("%s.host differs from postgres.host but %s.%s is inherited from postgres; set it explicitly for the Booru server",
					path, path, key))
			}
		}
	}
	if err := errors.Join(errs...); err != nil {
		return PostgresConfig{}, nil, warnings, err
	}
	return eff, src, warnings, nil
}
