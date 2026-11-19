// Command tick-writer is the tick pipeline's database side: `migrate` brings the ticks database up
// to date (E3.1), `run` consumes the ticks topic (E3.2, with the handlers E3.3 and E3.4 add), and
// `healthcheck` is what the image's HEALTHCHECK runs.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run is main without the process: arguments, environment and output are passed in.
func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		return usage(stderr)
	}
	switch args[0] {
	case "migrate":
		return runMigrate(ctx, getenv, stdout, stderr)
	case "run":
		return runService(ctx, getenv, registeredHandlers(), stderr)
	case "healthcheck":
		return healthcheck(ctx, getenv, stderr)
	}
	return usage(stderr)
}

func usage(stderr io.Writer) int {
	_, _ = fmt.Fprintln(stderr, "usage: tick-writer migrate | run | healthcheck")
	return 2
}

func runMigrate(ctx context.Context, getenv func(string) string, stdout, stderr io.Writer) int {
	url := strings.TrimSpace(getenv("TICKS_DB_URL"))
	if url == "" {
		_, _ = fmt.Fprintln(stderr, "error: TICKS_DB_URL is not set (postgres://user:password@host:port/ticks)")
		return 2
	}
	res, err := migrate.Run(ctx, url, migrate.OptionsFromEnv(getenv))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "error:", err) // the URL, and so the password, is never printed
		return 1
	}
	if len(res.Applied) > 0 {
		_, _ = fmt.Fprintf(stdout, "migrate: applied %s\n", strings.Join(res.Applied, ", "))
	}
	if len(res.Changed) > 0 {
		_, _ = fmt.Fprintf(stdout, "migrate: changed %s\n", strings.Join(res.Changed, ", "))
	}
	if len(res.Applied) == 0 && len(res.Changed) == 0 {
		_, _ = fmt.Fprintln(stdout, "migrate: up to date")
	}
	return 0
}
