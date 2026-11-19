package migrate_test

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
)

func schemaTouched(t *testing.T, d *testDB) bool {
	t.Helper()
	var touched bool
	if err := d.Owner().QueryRow(context.Background(),
		`SELECT to_regclass('schema_migrations') IS NOT NULL OR to_regclass('ticks') IS NOT NULL`).Scan(&touched); err != nil {
		t.Fatal(err)
	}
	return touched
}

// A retention policy deletes data, so a setting that PostgreSQL would read as something small
// ("90" is 90 seconds) must be refused before anything is connected to or changed.
func TestPolicySettingsNeedAUnitAndAPositiveNumber(t *testing.T) {
	for _, bad := range []string{"90", "0", "0 days", "-1 day", "1.5 days", "7", "soon", "1 day; DROP TABLE ticks", "P1D", "1 fortnight"} {
		for _, opts := range []migrate.Options{{RetainFor: bad}, {CompressAfter: bad}} {
			d := newDB(t)
			if _, err := migrate.Run(context.Background(), d.OwnerURL, opts); err == nil {
				t.Errorf("%+v was accepted", opts)
			}
			if schemaTouched(t, d) {
				t.Errorf("%+v: the refusal came after the database was changed", opts)
			}
		}
	}
	for _, good := range []string{"1 day", "7 days", "90 DAYS", "2 months", "12 hours", "1 year"} {
		d := newDB(t)
		if _, err := migrate.Run(context.Background(), d.OwnerURL, migrate.Options{RetainFor: good, CompressAfter: good}); err != nil {
			t.Errorf("%q was refused: %v", good, err)
		}
	}
}

func TestChangingAPolicyIntervalReplacesIt(t *testing.T) {
	d := newDB(t)
	conn := d.Owner()
	retain := func() string {
		var s string
		if err := conn.QueryRow(context.Background(), `SELECT coalesce(config->>'drop_after', '') FROM timescaledb_information.jobs
			WHERE hypertable_name = 'ticks' AND proc_name = 'policy_retention'`).Scan(&s); err != nil {
			return ""
		}
		return s
	}
	first := mustMigrate(t, d, migrate.Options{RetainFor: "30 days"})
	if len(first.Changed) != 1 || retain() != "30 days" {
		t.Fatalf("changed %v retain %q", first.Changed, retain())
	}
	if again := mustMigrate(t, d, migrate.Options{RetainFor: "30 days"}); len(again.Changed) != 0 {
		t.Fatalf("a rerun changed %v", again.Changed)
	}
	// "1 month" is not "30 days": a calendar month, and the job has to say so.
	if res := mustMigrate(t, d, migrate.Options{RetainFor: "1 month"}); len(res.Changed) != 1 || retain() != "1 mon" {
		t.Fatalf("changed %v retain %q; want the job replaced by 1 mon", res.Changed, retain())
	}
	if res := mustMigrate(t, d, migrate.Options{RetainFor: "24 hours"}); len(res.Changed) != 1 {
		t.Fatalf("1 month to 24 hours changed %v", res.Changed)
	}
	if res := mustMigrate(t, d, migrate.Options{}); len(res.Changed) != 1 || retain() != "" {
		t.Fatalf("switching off changed %v, retain %q", res.Changed, retain())
	}
}

func TestRerunAfterACompressionRunChangesNothing(t *testing.T) {
	d := newDB(t)
	opts := migrate.Options{CompressAfter: "7 days", RetainFor: "90 days"}
	mustMigrate(t, d, opts)
	conn := d.Owner()
	now := time.Now().UTC()
	insert(t, conn, tick{"BTCUSDT", now.AddDate(0, 0, -30), 1, px(100), px(1)}, tick{"BTCUSDT", now, 1, px(100), px(1)})
	var id int32
	if err := conn.QueryRow(context.Background(),
		`SELECT job_id FROM timescaledb_information.jobs WHERE hypertable_name = 'ticks' AND proc_name = 'policy_compression'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(context.Background(), `CALL run_job($1)`, id); err != nil {
		t.Fatal(err)
	}
	if n := count(t, conn, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'ticks' AND is_compressed`); n != 1 {
		t.Fatalf("%d compressed chunks; want 1", n)
	}
	before := snapshot(t, conn)
	res := mustMigrate(t, d, opts)
	if len(res.Applied) != 0 || len(res.Changed) != 0 {
		t.Fatalf("rerun applied %v changed %v", res.Applied, res.Changed)
	}
	if after := snapshot(t, conn); strings.Join(before, "\n") != strings.Join(after, "\n") {
		t.Fatal("the schema changed on a rerun after compression")
	}
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 2 {
		t.Fatalf("%d ticks; want 2", n)
	}
}

func TestMigrationHistoryIsCheckedBeforeAnythingIsApplied(t *testing.T) {
	cases := map[string]struct {
		rows string
		want string
	}{
		"newer than the program": {`(1, '0001_ticks'), (2, '0002_bars'), (3, '0003_refresh_bars'), (4, '0004_from_the_future')`, "newer"},
		"a hole":                 {`(1, '0001_ticks'), (3, '0003_refresh_bars')`, "hole"},
		"a renamed file":         {`(1, '0001_other_name')`, "recorded as"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			d := newDB(t)
			conn := d.Owner()
			if _, err := conn.Exec(context.Background(), `CREATE TABLE schema_migrations (
				version int PRIMARY KEY, name text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now());
				INSERT INTO schema_migrations (version, name) VALUES `+c.rows); err != nil {
				t.Fatal(err)
			}
			_, err := migrate.Run(context.Background(), d.OwnerURL, migrate.Options{})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err %v; want one mentioning %q", err, c.want)
			}
			if n := count(t, conn, `SELECT count(*) FROM pg_class WHERE relname IN ('ticks', 'bars_1m')`); n != 0 {
				t.Fatal("something was applied on top of a history that does not match")
			}
		})
	}
}

func TestAFailingMigrationLeavesNothingHalfDone(t *testing.T) {
	d := newDB(t)
	files := fstest.MapFS{
		"0001_a.sql": {Data: []byte(`CREATE TABLE a (x int);`)},
		"0002_b.sql": {Data: []byte(`CREATE TABLE b (x int); SELECT 1/0;`)},
	}
	res, err := migrate.RunFS(context.Background(), d.OwnerURL, migrate.Options{}, files)
	if err == nil || !strings.Contains(err.Error(), "0002_b") {
		t.Fatalf("err %v; want the failing migration named", err)
	}
	if len(res.Applied) != 1 || res.Applied[0] != "0001_a" {
		t.Fatalf("applied %v; want only 0001_a", res.Applied)
	}
	conn := d.Owner()
	if n := count(t, conn, `SELECT count(*) FROM pg_class WHERE relname = 'a'`); n != 1 {
		t.Fatal("the first migration is missing")
	}
	if n := count(t, conn, `SELECT count(*) FROM pg_class WHERE relname = 'b'`); n != 0 {
		t.Fatal("the failed migration left its table behind")
	}
	if n := count(t, conn, `SELECT count(*) FROM schema_migrations`); n != 1 {
		t.Fatalf("%d versions recorded; want 1", n)
	}
}

func TestReaderCanWriteNowhereAndCreateNothing(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	owner := d.Owner()
	// No relation of any schema (ours, the extension's internal ones) can be written by the reader.
	rows, err := owner.Query(context.Background(), `SELECT n.nspname || '.' || c.relname FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind IN ('r', 'v', 'm', 'p', 'f', 'S')
		  AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
		  AND has_table_privilege('marketdata_reader', c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		t.Errorf("the reader can write %s", name)
	}
	rows.Close()
	for _, schema := range []string{"public", "_timescaledb_internal"} {
		var can bool
		if err := owner.QueryRow(context.Background(), `SELECT has_schema_privilege('marketdata_reader', $1, 'CREATE')`, schema).Scan(&can); err != nil {
			t.Fatal(err)
		}
		if can {
			t.Errorf("the reader can create objects in %s", schema)
		}
	}
	_, err = d.Conn(d.Reader).Exec(context.Background(), `CREATE TEMPORARY TABLE scratch (x int)`)
	if got := sqlState(err); got != "42501" {
		t.Errorf("temporary table: sqlstate %q err %v; want 42501", got, err)
	}
}
