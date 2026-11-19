// Package migrate applies the ordered SQL migrations of the ticks database.
//
// The migrations are plain SQL files (migrations/NNNN_name.sql, embedded in the binary), each run
// in one transaction together with its row in schema_migrations. A run takes an advisory lock, so
// two writers starting together apply each file once. There is no migration library: the work is
// "run the next files in order", and the files must stay readable as SQL.
//
// After the files, every run converges what depends on configuration and not on a version: the
// read-only grants to marketdata_reader (if that role exists) and the optional compression and
// retention policies.
package migrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/migrations"
)

// Options are the wall-clock data policies, off unless set (ADR-017). Each is a PostgreSQL
// interval such as "7 days".
type Options struct {
	CompressAfter string
	RetainFor     string
}

// OptionsFromEnv reads TICKS_COMPRESS_AFTER and TICKS_RETAIN_FOR.
func OptionsFromEnv(getenv func(string) string) Options {
	return Options{
		CompressAfter: strings.TrimSpace(getenv("TICKS_COMPRESS_AFTER")),
		RetainFor:     strings.TrimSpace(getenv("TICKS_RETAIN_FOR")),
	}
}

// Result says what a run did.
type Result struct {
	// Applied lists the migrations this run applied, as NNNN_name. Empty when up to date.
	Applied []string
	// Changed lists what the run changed apart from migrations (policies switched on, off or
	// replaced). Empty when nothing changed.
	Changed []string
}

// lockKey is the advisory lock that serializes migrations of one database.
const lockKey int64 = 0x7469636b7772 // "tickwr"

// Names lists the migration files in order, as NNNN_name (no extension).
func Names() ([]string, error) { return namesIn(migrations.Files) }

func namesIn(files fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		return nil, fmt.Errorf("list migrations: %w", err)
	}
	var names []string
	for _, e := range entries {
		if n, ok := strings.CutSuffix(e.Name(), ".sql"); ok && !e.IsDir() {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	return names, nil
}

// Run brings the database at url up to date and returns what it applied.
func Run(ctx context.Context, url string, opts Options) (Result, error) {
	return run(ctx, url, opts, migrations.Files)
}

func run(ctx context.Context, url string, opts Options, files fs.FS) (Result, error) {
	names, err := namesIn(files)
	if err != nil {
		return Result{}, err
	}
	opts.CompressAfter, opts.RetainFor = strings.TrimSpace(opts.CompressAfter), strings.TrimSpace(opts.RetainFor)
	if err := validInterval("TICKS_COMPRESS_AFTER", opts.CompressAfter); err != nil {
		return Result{}, err
	}
	if err := validInterval("TICKS_RETAIN_FOR", opts.RetainFor); err != nil {
		return Result{}, err
	}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return Result{}, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockKey); err != nil {
		return Result{}, fmt.Errorf("take the migration lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, lockKey) }()

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version int PRIMARY KEY, name text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return Result{}, fmt.Errorf("create schema_migrations: %w", err)
	}
	applied, err := appliedVersions(ctx, conn)
	if err != nil {
		return Result{}, err
	}
	// Check the history before touching anything: it must be a prefix of this program's files.
	for version, name := range applied {
		switch {
		case version < 1 || version > len(names):
			return Result{}, fmt.Errorf("the database has migration %d (%s), newer than this program knows (%d files): not touching it", version, name, len(names))
		case names[version-1] != name:
			return Result{}, fmt.Errorf("migration %d is recorded as %q but the file is %q", version, name, names[version-1])
		}
	}
	for version := 1; version <= len(applied); version++ {
		if _, ok := applied[version]; !ok {
			return Result{}, fmt.Errorf("the migration history has a hole: %d is missing and a later one is recorded", version)
		}
	}
	var res Result
	for i := len(applied); i < len(names); i++ {
		if err := apply(ctx, conn, files, i+1, names[i]); err != nil {
			return res, err
		}
		res.Applied = append(res.Applied, names[i])
	}
	res.Changed, err = converge(ctx, conn, opts)
	return res, err
}

func appliedVersions(ctx context.Context, conn *pgx.Conn) (map[int]string, error) {
	rows, err := conn.Query(ctx, `SELECT version, name FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	defer rows.Close()
	out := map[int]string{}
	for rows.Next() {
		var v int
		var n string
		if err := rows.Scan(&v, &n); err != nil {
			return nil, err
		}
		out[v] = n
	}
	return out, rows.Err()
}

func apply(ctx context.Context, conn *pgx.Conn, files fs.FS, version int, name string) (err error) {
	body, err := fs.ReadFile(files, name+".sql")
	if err != nil {
		return fmt.Errorf("read migration %s: %w", name, err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", name, err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	// No arguments: the simple protocol, which runs a file of several statements.
	if _, err = tx.Exec(ctx, string(body)); err != nil {
		return fmt.Errorf("migration %s: %w", name, err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO schema_migrations (version, name) VALUES ($1, $2)`, version, name); err != nil {
		return fmt.Errorf("record migration %s: %w", name, err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration %s: %w", name, err)
	}
	return nil
}

// intervalPattern is what a policy setting must look like: a whole number and a unit. A bare
// number is an error because PostgreSQL reads it as seconds ("90" would mean 90 seconds, and a
// retention policy of 90 seconds drops everything older than that).
var intervalPattern = regexp.MustCompile(`(?i)^[1-9][0-9]*\s+(minutes?|hours?|days?|weeks?|months?|years?)$`)

func validInterval(name, value string) error {
	if value != "" && !intervalPattern.MatchString(value) {
		return fmt.Errorf("%s %q must be a positive whole number with a unit, such as \"7 days\" (a bare number would be read as seconds)", name, value)
	}
	return nil
}

// converge applies what is decided by configuration, not by a version. It can be run any number
// of times, and returns what it changed.
func converge(ctx context.Context, conn *pgx.Conn, opts Options) (changed []string, err error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err = lockDown(ctx, tx); err != nil {
		return nil, err
	}
	if changed, err = compressionPolicy(ctx, tx, opts.CompressAfter, changed); err != nil {
		return nil, err
	}
	if changed, err = retentionPolicy(ctx, tx, opts.RetainFor, changed); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return changed, nil
}

// lockDown lets the read-only role select from the three published views and from nothing else.
// The role is created with the database (deploy/compose/init/timescale.sh); if it does not exist
// yet, nothing is granted and the next run does it. It also takes TEMPORARY on the database away
// from PUBLIC, so the role cannot create temporary tables (the database owner keeps all rights).
func lockDown(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `DO $$
BEGIN
    EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'marketdata_reader') THEN
        GRANT SELECT ON bars_1m, bars_5m, bars_1d TO marketdata_reader;
    END IF;
END
$$`)
	if err != nil {
		return fmt.Errorf("grant the reader role: %w", err)
	}
	return nil
}

// policy converges one wall-clock policy job on ticks: off when interval is empty, otherwise
// present with exactly that interval (left alone when it already has it, so a rerun changes
// nothing). Intervals are compared as PostgreSQL prints them, so "1 month" is not "30 days".
func policy(ctx context.Context, tx pgx.Tx, proc, configKey, interval, remove, add string, changed []string) ([]string, error) {
	var same bool
	err := tx.QueryRow(ctx, `SELECT ($1::text <> '' AND (config->>$2)::interval::text = $1::text::interval::text)
		FROM timescaledb_information.jobs WHERE hypertable_name = 'ticks' AND proc_name = $3`,
		interval, configKey, proc).Scan(&same)
	exists := !errors.Is(err, pgx.ErrNoRows)
	if err != nil && exists {
		return changed, fmt.Errorf("read the %s job: %w", proc, err)
	}
	switch {
	case interval == "" && !exists, exists && same:
		return changed, nil
	case interval == "":
		if _, err = tx.Exec(ctx, remove); err != nil {
			return changed, fmt.Errorf("remove %s: %w", proc, err)
		}
		return append(changed, proc+" removed"), nil
	}
	if exists {
		if _, err = tx.Exec(ctx, remove); err != nil {
			return changed, fmt.Errorf("replace %s: %w", proc, err)
		}
	}
	if _, err = tx.Exec(ctx, add, interval); err != nil {
		return changed, fmt.Errorf("set %s (%q): %w", proc, interval, err)
	}
	return append(changed, fmt.Sprintf("%s set to %s", proc, interval)), nil
}

func compressionPolicy(ctx context.Context, tx pgx.Tx, interval string, changed []string) ([]string, error) {
	if interval != "" {
		// Segment by symbol, order by (ts, seq): compatible with the unique (symbol, ts, seq).
		if _, err := tx.Exec(ctx, `ALTER TABLE ticks SET (timescaledb.compress,
			timescaledb.compress_segmentby = 'symbol', timescaledb.compress_orderby = 'ts, seq')`); err != nil {
			return changed, fmt.Errorf("enable compression: %w", err)
		}
	}
	return policy(ctx, tx, "policy_compression", "compress_after", interval,
		`SELECT remove_compression_policy('ticks', if_exists => true)`,
		`SELECT add_compression_policy('ticks', $1::text::interval)`, changed)
}

func retentionPolicy(ctx context.Context, tx pgx.Tx, interval string, changed []string) ([]string, error) {
	return policy(ctx, tx, "policy_retention", "drop_after", interval,
		`SELECT remove_retention_policy('ticks', if_exists => true)`,
		`SELECT add_retention_policy('ticks', $1::text::interval)`, changed)
}
