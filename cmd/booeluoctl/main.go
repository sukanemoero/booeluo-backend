// Command booeluoctl reads the versioned installation configuration.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/rootconfig"
)

const usage = "usage: booeluoctl {config|validate|plan} [--config PATH] [--env-file PATH] [--engine ENGINE] [--project NAME] [--state-dir PATH] [--server-host HOST] [--server-port PORT]"

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "help", "-h", "--help":
		_, err := fmt.Fprintln(out, usage)
		return err
	case "config", "validate", "plan":
	default:
		return errors.New(usage)
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	// flag errors may echo arbitrary arguments, including malformed secrets.
	flags.SetOutput(io.Discard)
	var opts rootconfig.LoadOptions
	flags.StringVar(&opts.ConfigPath, "config", "", "root configuration")
	flags.StringVar(&opts.EnvFilePath, "env-file", "", "dotenv file relative to the configuration")
	for _, f := range []struct {
		name string
		dst  **string
	}{
		{"engine", &opts.CLI.Engine}, {"project", &opts.CLI.Project}, {"state-dir", &opts.CLI.StateDir}, {"server-host", &opts.CLI.ServerHost},
	} {
		flags.Func(f.name, "override "+f.name, func(v string) error { *f.dst = &v; return nil })
	}
	flags.Func("server-port", "published UI/API port", func(v string) error {
		n, err := strconv.Atoi(v)
		if err != nil {
			return errors.New("invalid port")
		}
		opts.CLI.ServerPort = &n
		return nil
	})
	if err := flags.Parse(args[1:]); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, usage)
		return err
	} else if err != nil || flags.NArg() != 0 {
		return errors.New(usage)
	}
	var pathErr error
	flags.Visit(func(f *flag.Flag) {
		if (f.Name == "config" || f.Name == "env-file") && f.Value.String() == "" {
			pathErr = fmt.Errorf("--%s requires a nonempty path", f.Name)
		}
	})
	if pathErr != nil {
		return pathErr
	}
	c, err := rootconfig.Load(opts)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	switch args[0] {
	case "validate":
		_, err = fmt.Fprintln(out, "Configuration syntax and deployment settings are valid.")
		return err
	case "config":
		return enc.Encode(c.Effective())
	default:
		return enc.Encode(desiredPlan(c))
	}
}

type plan struct {
	Unverified  []string                               `json:"unverified,omitempty"`
	Settings    map[string]rootconfig.EffectiveSetting `json:"settings"`
	Services    []string                               `json:"bundled_services"`
	External    []string                               `json:"external_dependencies"`
	Observation string                                 `json:"observation"`
}

// desiredPlan distinguishes local processes from external dependencies. It
// never observes the engine and cannot claim an installation is fresh or ready.
func desiredPlan(c *rootconfig.RootConfig) plan {
	p := plan{Settings: c.Effective(), External: []string{}, Observation: "not inspected"}
	add := func(name string, t rootconfig.Topology) {
		if t == rootconfig.TopologyExternal {
			p.External = append(p.External, name)
		} else {
			p.Services = append(p.Services, name)
		}
	}
	d := c.Deployment
	add("postgres", d.Postgres.Processing)
	if d.Booru == rootconfig.TopologyBundled && d.Postgres.Booru != rootconfig.TopologyShared {
		add("postgres-booru", d.Postgres.Booru)
	}
	add("nats", d.NATS)
	add("moebooru", d.Booru)
	p.Services = append(p.Services, "clamav", "api", "outbox", "coordinator", "worker-ingestion", "worker-metadata", "worker-attributes")
	if c.AI.Enabled {
		p.Unverified = append(p.Unverified, "AI profile and budget bindings")
	}
	if c.Monitoring.Enabled {
		p.Unverified = append(p.Unverified, "monitoring services")
	}
	return p
}
