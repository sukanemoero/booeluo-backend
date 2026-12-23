// Command booru-config is the deployment-only bridge between the booeluo
// configuration (booru.postgres, booru.migration.postgres) and Moebooru's
// native database configuration. It runs inside the Moebooru containers,
// never in a Processing role.
//
//	booru-config -config <file> check [-migration]
//	    validate and print the redacted effective native settings
//	booru-config -config <file> exec [-migration] -- <command> [args...]
//	    replace this process with <command>, with MB_DATABASE_URL set to the
//	    runtime connection (or, with -migration, the migration connection)
//
// The password reaches the native process only through its environment; it
// is never printed, logged or written to a file. BOOELUO_* variables are
// removed from the environment of <command>.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"syscall"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("booru-config", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", os.Getenv("BOOELUO_CONFIG"), "configuration file (default $BOOELUO_CONFIG)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprintln(stderr, "booru-config: action check or exec is required")
		return 2
	}
	action, rest := rest[0], rest[1:]
	sub := flag.NewFlagSet(action, flag.ContinueOnError)
	sub.SetOutput(stderr)
	migration := sub.Bool("migration", false, "use booru.migration.postgres (native migration/setup credentials)")
	if err := sub.Parse(rest); err != nil {
		return 2
	}
	n, err := config.LoadBooruNative(config.BooruNativeOptions{Path: *path, Migration: *migration})
	if err != nil {
		fmt.Fprintln(stderr, "booru-config:", err)
		return 1
	}
	for _, w := range n.Warnings {
		fmt.Fprintln(stderr, "booru-config: warning:", w)
	}
	target, label := n.Runtime, "booru.postgres"
	if *migration {
		target, label = *n.Migration, "booru.migration.postgres"
	}
	dsn, err := config.NativeDatabaseURL(target)
	if err != nil {
		fmt.Fprintln(stderr, "booru-config:", err)
		return 1
	}
	switch action {
	case "check":
		fmt.Fprintf(stdout, "%s: host=%s port=%d database=%s user=%s sslmode=%s ca_file=%q client_cert=%t\n",
			label, target.Host, target.Port, target.Database, target.User, target.SSLMode, target.TLS.CAFile, target.TLS.CertFile != "")
		if !*migration {
			keys := make([]string, 0, len(n.Sources))
			for k := range n.Sources {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Fprintf(stdout, "  %s: %s\n", k, n.Sources[k])
			}
		}
		return 0
	case "exec":
		cmd := sub.Args()
		if len(cmd) == 0 {
			fmt.Fprintln(stderr, "booru-config: exec needs -- <command> [args...]")
			return 2
		}
		bin, err := exec.LookPath(cmd[0])
		if err != nil {
			fmt.Fprintln(stderr, "booru-config:", err)
			return 1
		}
		err = syscall.Exec(bin, cmd, nativeEnv(os.Environ(), dsn))
		fmt.Fprintln(stderr, "booru-config: exec:", err)
		return 1
	default:
		fmt.Fprintf(stderr, "booru-config: unknown action %q\n", action)
		return 2
	}
}

// nativeEnv is environ without BOOELUO_* and any inherited database URL,
// plus MB_DATABASE_URL.
func nativeEnv(environ []string, dsn string) []string {
	out := make([]string, 0, len(environ)+1)
	for _, kv := range environ {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, config.EnvPrefix) || k == "MB_DATABASE_URL" || k == "DATABASE_URL" {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "MB_DATABASE_URL="+dsn)
}
