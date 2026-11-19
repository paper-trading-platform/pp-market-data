// Command tick-writer is the tick pipeline's database side. For now it has one subcommand,
// `migrate`; the consumer arrives with E3.2.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run is main without the process: arguments, environment and output are passed in.
func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) != 1 || args[0] != "migrate" {
		_, _ = fmt.Fprintln(stderr, "usage: tick-writer migrate")
		return 2
	}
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
