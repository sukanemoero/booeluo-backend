package rootconfig

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	roleconfig "github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/dotenv"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// EnvPrefix is the prefix of every recognized environment/dotenv override
// this package reads (the same BOOELUO_* namespace as package config).
const EnvPrefix = "BOOELUO_"

// Environment variable names of the typed deployment overrides
// (CONFIGURATION.md "typed deployment overrides for engine/project/server
// binding and infrastructure choices"). Each is also a recognized dotenv
// key (section 3: "the same Go resolver").
const (
	EnvConfigPath = EnvPrefix + "CONFIG"
	EnvEngine     = EnvPrefix + "DEPLOY_ENGINE"
	EnvProject    = EnvPrefix + "DEPLOY_PROJECT"
	EnvStateDir   = EnvPrefix + "DEPLOY_STATE_DIR"
	EnvServerHost = EnvPrefix + "SERVER_HOST"
	EnvServerPort = EnvPrefix + "SERVER_PORT"
)

// DefaultConfigName is the root configuration file name an operator edits.
const DefaultConfigName = "booeluo.yaml"

// DefaultEnvName is the optional dotenv file name beside the selected
// configuration.
const DefaultEnvName = ".env"

// maxConfigFileBytes bounds the root configuration file (CFG05: bounded
// safe failure on a huge file).
const maxConfigFileBytes = 1 << 20

// CLIOverrides holds explicit command-line values of the typed deployment
// settings (CONFIGURATION.md section 3: "not a generic arbitrary --set").
// A nil field means the flag was not given.
type CLIOverrides struct {
	Engine     *string
	Project    *string
	StateDir   *string
	ServerHost *string
	ServerPort *int
}

// LoadOptions controls Load. Zero-valued function fields default to the
// process environment and file system.
type LoadOptions struct {
	// ConfigPath is an explicit configuration path (--config / Make
	// CONFIG). Empty means "not given on the command line": Load falls
	// back to BOOELUO_CONFIG, then DefaultConfigName, per
	// ResolveConfigPath.
	ConfigPath string
	// EnvFilePath is an explicit dotenv path (--env-file / Make
	// ENV_FILE). Empty means Load looks for DefaultEnvName beside the
	// selected configuration file and treats it as optional; a path
	// given here must exist.
	EnvFilePath string
	// CLI holds the typed deployment overrides.
	CLI CLIOverrides

	// LookupEnv defaults to os.LookupEnv.
	LookupEnv func(string) (string, bool)
	// ReadFile reads the configuration and dotenv files. Defaults to a
	// bounded regular-file reader.
	ReadFile func(string) ([]byte, error)
}

// ResolveConfigPath selects the root configuration path: an explicit CLI
// value, else the BOOELUO_CONFIG process environment variable, else
// DefaultConfigName (CONFIGURATION.md section 3). An explicitly set but
// empty environment variable is an error.
func ResolveConfigPath(cli string, lookupEnv func(string) (string, bool)) (string, error) {
	if cli != "" {
		return cli, nil
	}
	if lookupEnv != nil {
		if v, ok := lookupEnv(EnvConfigPath); ok {
			if v == "" {
				return "", fmt.Errorf("%s is set but empty", EnvConfigPath)
			}
			return v, nil
		}
	}
	return DefaultConfigName, nil
}

// readFileLimited reads a regular file of at most maxConfigFileBytes.
func readFileLimited(path string) ([]byte, error) {
	return secrets.ReadFileLimited(path, maxConfigFileBytes)
}

// Load strictly decodes a versioned root document. Runtime sections share the
// role configuration schema; startup validation and secret reads belong to the
// selected role. Loading a plan never contacts infrastructure.
func Load(opts LoadOptions) (*RootConfig, error) {
	if opts.LookupEnv == nil {
		opts.LookupEnv = os.LookupEnv
	}
	if opts.ReadFile == nil {
		opts.ReadFile = readFileLimited
	}

	path, err := ResolveConfigPath(opts.ConfigPath, opts.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("rootconfig: %w", err)
	}
	raw, err := opts.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("rootconfig: read %s: %w", path, err)
	}
	if len(raw) > maxConfigFileBytes {
		return nil, fmt.Errorf("rootconfig: %s exceeds %d bytes", path, maxConfigFileBytes)
	}

	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return nil, errors.New("cannot anchor configuration directory")
	}
	envPath := opts.EnvFilePath
	envExplicit := envPath != ""
	if !envExplicit {
		envPath = filepath.Join(dir, DefaultEnvName)
	} else {
		envPath = anchor(dir, envPath)
	}
	dotenvVals, err := loadDotenv(opts.ReadFile, envPath, envExplicit)
	if err != nil {
		return nil, fmt.Errorf("rootconfig: %w", err)
	}

	cfg, sources, legacyProviderFile, err := decodeDocument(raw)
	if err != nil {
		return nil, fmt.Errorf("rootconfig: %w", err)
	}
	if err := applyOverrides(&cfg, sources, opts.CLI, opts.LookupEnv, dotenvVals); err != nil {
		return nil, err
	}
	if v, ok := dotenv.Overlay(opts.LookupEnv, dotenvVals)("BOOELUO_PROVIDERS_CONFIG_FILE"); ok {
		legacyProviderFile = v
	}
	if err := cfg.ConflictsWithLegacyProviders(legacyProviderFile); err != nil {
		return nil, err
	}
	// A shared Booru database server inherits the server topology only, never
	// the processing credentials, database, or provisioning authority.
	d := &cfg.Deployment
	if sources["deployment.provisioning.processing.mode"] == SourceDefault && d.Postgres.Processing == TopologyExternal {
		d.Provisioning.Processing.Mode = ModeVerify
	}
	if sources["deployment.provisioning.booru.mode"] == SourceDefault &&
		(d.Booru == TopologyExternal || d.Postgres.Booru == TopologyExternal || (d.Postgres.Booru == TopologyShared && d.Postgres.Processing == TopologyExternal)) {
		d.Provisioning.Booru.Mode = ModeVerify
	}
	if d.Booru == TopologyExternal && (sources["deployment.postgres.booru"] != SourceDefault || sources["deployment.provisioning.booru.mode"] != SourceDefault || d.Provisioning.Booru.AdminUser != "" || d.Provisioning.Booru.AdminPasswordEnv != "") {
		return nil, errors.New("external Booru cannot configure a local Booru database or its provisioning")
	}
	cfg.Normalize(dir)
	cfg.sources = sources
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("rootconfig: invalid configuration:\n%w", err)
	}
	return &cfg, nil
}

// loadDotenv parses the optional dotenv file. An explicitly selected
// missing file fails; an absent default file is fine (CONFIGURATION.md
// section 3).
func loadDotenv(readFile func(string) ([]byte, error), path string, explicit bool) (map[string]string, error) {
	raw, err := readFile(path)
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	v, err := dotenv.Parse(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return v, nil
}

// inspectNode rejects aliases before any typed decode. In particular a merge
// key cannot hide a duplicate or change a setting's recorded provenance.
func inspectNode(n *yaml.Node, depth int) error {
	if depth > 64 || n.Kind == yaml.AliasNode || n.Anchor != "" {
		return fmt.Errorf("unsupported YAML nesting or alias on line %d", n.Line)
	}
	if n.Kind == yaml.MappingNode {
		seen := map[string]bool{}
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i]
			if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" || seen[key.Value] {
				return fmt.Errorf("invalid or duplicate mapping key on line %d", key.Line)
			}
			seen[key.Value] = true
		}
	}
	for _, child := range n.Content {
		if err := inspectNode(child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func atPath(n *yaml.Node, path string) *yaml.Node {
	for _, part := range strings.Split(path, ".") {
		if n == nil || n.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i < len(n.Content); i += 2 {
			if n.Content[i].Value == part {
				next = n.Content[i+1]
				break
			}
		}
		n = next
	}
	return n
}

func decodeDocument(raw []byte) (RootConfig, FieldSources, string, error) {
	cfg := Defaults()
	var doc yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&doc); err != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return cfg, nil, "", errors.New("expected a YAML configuration mapping")
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return cfg, nil, "", errors.New("expected exactly one YAML document")
	}
	root := doc.Content[0]
	if err := inspectNode(root, 0); err != nil {
		return cfg, nil, "", err
	}
	for _, section := range []string{"deployment", "deployment.postgres", "deployment.provisioning", "deployment.provisioning.processing", "deployment.provisioning.booru", "server", "ai", "monitoring", "booru"} {
		if n := atPath(root, section); n != nil && n.Kind != yaml.MappingNode {
			return cfg, nil, "", fmt.Errorf("%s must be a mapping", section)
		}
	}
	if atPath(root, "version") == nil {
		return cfg, nil, "", errors.New("version: 2 is required; use legacy commands for an unversioned configuration")
	}
	// Decode the whole document with the existing role schema inline. Only
	// non-secret deployment settings leave this function.
	var wire struct {
		roleconfig.Config `yaml:",inline"`
		Version           int              `yaml:"version"`
		Deployment        DeploymentConfig `yaml:"deployment"`
		Server            ServerConfig     `yaml:"server"`
		AI                AIConfig         `yaml:"ai"`
		Monitoring        MonitoringConfig `yaml:"monitoring"`
	}
	wire.Deployment, wire.Server = cfg.Deployment, cfg.Server
	wire.Booru.Enabled = cfg.Booru.Enabled
	dec = yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&wire); err != nil {
		return cfg, nil, "", errors.New("unknown field or invalid type in version-2 configuration")
	}
	cfg.Version, cfg.Deployment, cfg.Server, cfg.AI, cfg.Monitoring = wire.Version, wire.Deployment, wire.Server, wire.AI, wire.Monitoring
	cfg.Booru.Enabled = wire.Booru.Enabled
	sources := FieldSources{}
	for key := range cfg.scalarValues() {
		sources[key] = SourceDefault
		if n := atPath(root, key); n != nil {
			if n.ShortTag() == "!!null" {
				return cfg, nil, "", fmt.Errorf("%s must not be null", key)
			}
			sources[key] = Source("yaml:" + key)
		}
	}
	return cfg, sources, wire.Providers.ConfigFile, nil
}

func applyOverrides(c *RootConfig, sources FieldSources, cli CLIOverrides, lookup func(string) (string, bool), envFile map[string]string) error {
	var port *string
	if cli.ServerPort != nil {
		s := strconv.Itoa(*cli.ServerPort)
		port = &s
	}
	var err error
	pick := func(field, name string, flag *string, current string) string {
		var v string
		var ok bool
		switch {
		case flag != nil:
			v = *flag
			sources[field] = SourceCLI
		default:
			if v, ok = lookup(name); ok {
				sources[field] = Source("env:" + name)
			} else if v, ok = envFile[name]; ok {
				sources[field] = Source("dotenv:" + name)
			} else {
				return current
			}
		}
		if v == "" && err == nil {
			err = fmt.Errorf("%s: required override is empty", field)
		}
		return v
	}
	d := &c.Deployment
	d.Engine = Engine(pick("deployment.engine", EnvEngine, cli.Engine, string(d.Engine)))
	d.Project = pick("deployment.project", EnvProject, cli.Project, d.Project)
	d.StateDir = pick("deployment.state_dir", EnvStateDir, cli.StateDir, d.StateDir)
	d.Postgres.Processing = Topology(pick("deployment.postgres.processing", EnvPrefix+"DEPLOY_POSTGRES_PROCESSING", nil, string(d.Postgres.Processing)))
	d.Postgres.Booru = Topology(pick("deployment.postgres.booru", EnvPrefix+"DEPLOY_POSTGRES_BOORU", nil, string(d.Postgres.Booru)))
	d.Booru = Topology(pick("deployment.booru", EnvPrefix+"DEPLOY_BOORU", nil, string(d.Booru)))
	d.NATS = Topology(pick("deployment.nats", EnvPrefix+"DEPLOY_NATS", nil, string(d.NATS)))
	c.Server.Host = pick("server.host", EnvServerHost, cli.ServerHost, c.Server.Host)
	p := pick("server.port", EnvServerPort, port, strconv.Itoa(c.Server.Port))
	if err != nil {
		return err
	}
	c.Server.Port, err = strconv.Atoi(p)
	if err != nil {
		return errors.New("server.port must be an integer")
	}
	return nil
}
