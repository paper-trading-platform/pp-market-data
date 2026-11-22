package migrate_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
)

const scale = 100_000_000 // prices and quantities are bigint at scale 8

func px(units int64) int64 { return units * scale }

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

type tick struct {
	symbol string
	ts     time.Time
	seq    int64
	price  int64
	qty    int64
}

func insert(t *testing.T, conn *pgx.Conn, ticks ...tick) {
	t.Helper()
	for _, k := range ticks {
		_, err := conn.Exec(context.Background(),
			`INSERT INTO ticks (symbol, ts, seq, price, qty, side, dataset_id) VALUES ($1, $2, $3, $4, $5, 'buy', 'test')`,
			k.symbol, k.ts, k.seq, k.price, k.qty)
		if err != nil {
			t.Fatalf("insert %+v: %v", k, err)
		}
	}
}

func mustMigrate(t *testing.T, d *testDB, opts migrate.Options) migrate.Result {
	t.Helper()
	res, err := migrate.Run(context.Background(), d.OwnerURL, opts)
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return res
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func count(t *testing.T, conn *pgx.Conn, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := conn.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// snapshot is everything about the schema that a second migration must not change.
func snapshot(t *testing.T, conn *pgx.Conn) []string {
	t.Helper()
	var out []string
	queries := []string{
		`SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(column_default, '')
		   FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position`,
		`SELECT conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid) FROM pg_constraint
		   WHERE connamespace = 'public'::regnamespace ORDER BY 1`,
		`SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY indexname`,
		`SELECT viewname || ' ' || pg_get_viewdef(format('public.%I', viewname)::regclass) FROM pg_views
		   WHERE schemaname = 'public' ORDER BY viewname`,
		`SELECT coalesce(hypertable_name, '') || ' ' || proc_name || ' ' || coalesce(config::text, '') FROM timescaledb_information.jobs
		   WHERE proc_name <> 'policy_telemetry' ORDER BY 1`,
		`SELECT version::text || ' ' || name FROM schema_migrations ORDER BY version`,
		`SELECT relname || ' ' || coalesce(relacl::text, '') FROM pg_class WHERE relnamespace = 'public'::regnamespace
		   AND relkind IN ('r', 'v') ORDER BY relname`,
	}
	for _, q := range queries {
		rows, err := conn.Query(context.Background(), q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		out = append(out, "--")
	}
	return out
}

func TestMigrationFilesAreNumberedInOrder(t *testing.T) {
	names, err := migrate.Names()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatal("no migrations")
	}
	if !slices.IsSorted(names) {
		t.Fatalf("not in order: %v", names)
	}
	for i, n := range names {
		var want = fmt.Sprintf("%04d_", i+1)
		if len(n) < len(want) || n[:len(want)] != want {
			t.Fatalf("migration %d is %q; want a name starting %s (numbers run 1, 2, 3 without gaps)", i+1, n, want)
		}
	}
}

func TestOptionsFromEnv(t *testing.T) {
	env := map[string]string{"TICKS_COMPRESS_AFTER": " 7 days ", "TICKS_RETAIN_FOR": ""}
	got := migrate.OptionsFromEnv(func(k string) string { return env[k] })
	if got.CompressAfter != "7 days" || got.RetainFor != "" {
		t.Fatalf("got %+v", got)
	}
}

func TestMigrateTwiceIsHarmless(t *testing.T) {
	for name, opts := range map[string]migrate.Options{
		"policies off": {},
		"policies on":  {CompressAfter: "7 days", RetainFor: "90 days"},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDB(t)
			first := mustMigrate(t, d, opts)
			names, _ := migrate.Names()
			if len(first.Applied) != len(names) {
				t.Fatalf("first run applied %v; want all %d migrations", first.Applied, len(names))
			}
			conn := d.Owner()
			before := snapshot(t, conn)
			second := mustMigrate(t, d, opts)
			if len(second.Applied) != 0 {
				t.Fatalf("second run applied %v; want nothing", second.Applied)
			}
			if after := snapshot(t, conn); !slices.Equal(before, after) {
				t.Fatalf("the schema changed on the second run:\nbefore %q\nafter  %q", before, after)
			}
		})
	}
}

func TestMigrateAtTheSameTimeAppliesEachMigrationOnce(t *testing.T) {
	d := newDB(t)
	var wg sync.WaitGroup
	results := make([]migrate.Result, 3)
	errs := make([]error, 3)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = migrate.Run(context.Background(), d.OwnerURL, migrate.Options{})
		}()
	}
	wg.Wait()
	total := 0
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("run %d: %v", i, errs[i])
		}
		total += len(results[i].Applied)
	}
	names, _ := migrate.Names()
	if total != len(names) {
		t.Fatalf("%d migrations applied over 3 runs; want %d", total, len(names))
	}
}

func TestMigrateRefusesAnUnreachableDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := migrate.Run(ctx, "postgres://nobody:x@127.0.0.1:1/ticks", migrate.Options{}); err == nil {
		t.Fatal("want an error")
	}
}

func TestDuplicateTickRejected(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	base := tick{"BTCUSDT", at("2026-03-02T12:00:00Z"), 1, px(100), px(1)}
	insert(t, conn, base)
	_, err := conn.Exec(context.Background(),
		`INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ($1, $2, $3, $4, $5, 'sell')`,
		base.symbol, base.ts, base.seq, px(101), px(2))
	if got := sqlState(err); got != "23505" {
		t.Fatalf("second row with the same (symbol, ts, seq): sqlstate %q err %v; want 23505 unique_violation", got, err)
	}
	tag, err := conn.Exec(context.Background(),
		`INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ($1, $2, $3, $4, $5, 'sell') ON CONFLICT DO NOTHING`,
		base.symbol, base.ts, base.seq, px(101), px(2))
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("ON CONFLICT DO NOTHING: rows %d err %v; want 0 and no error", tag.RowsAffected(), err)
	}
	// Other keys are not in conflict: another seq, another symbol, another time.
	insert(t, conn,
		tick{"BTCUSDT", base.ts, 2, px(100), px(1)},
		tick{"ETHUSDT", base.ts, 1, px(100), px(1)},
		tick{"BTCUSDT", base.ts.Add(time.Microsecond), 1, px(100), px(1)})
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 4 {
		t.Fatalf("%d rows; want 4", n)
	}
}

func TestConstraintsRejectBadRows(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	good := []any{"BTCUSDT", at("2026-03-02T12:00:00Z"), int64(1), px(100), px(1), "buy"}
	for _, side := range []string{"buy", "sell", "unknown"} { // the three values of the tick contract
		args := slices.Clone(good)
		args[2], args[5] = int64(len(side)), side
		if _, err := conn.Exec(context.Background(),
			`INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ($1, $2, $3, $4, $5, $6)`, args...); err != nil {
			t.Fatalf("side %q should be accepted: %v", side, err)
		}
	}
	cases := []struct {
		name  string
		index int
		value any
	}{
		{"price 0", 3, int64(0)},
		{"price negative", 3, int64(-1)},
		{"qty 0", 4, int64(0)},
		{"qty negative", 4, int64(-5)},
		{"seq 0", 2, int64(0)},
		{"side x", 5, "x"},
		{"side empty", 5, ""},
		{"side upper case", 5, "BUY"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			args := slices.Clone(good)
			args[2] = int64(100) // a seq that is free
			args[c.index] = c.value
			_, err := conn.Exec(context.Background(),
				`INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ($1, $2, $3, $4, $5, $6)`, args...)
			if got := sqlState(err); got != "23514" {
				t.Fatalf("sqlstate %q err %v; want 23514 check_violation", got, err)
			}
		})
	}
	for _, col := range []string{"symbol", "ts", "seq", "price", "qty", "side"} {
		var n int64
		err := conn.QueryRow(context.Background(),
			`SELECT count(*) FROM information_schema.columns WHERE table_name = 'ticks' AND column_name = $1 AND is_nullable = 'NO'`,
			col).Scan(&n)
		if err != nil || n != 1 {
			t.Fatalf("column %s should be NOT NULL (n=%d err=%v)", col, n, err)
		}
	}
}

func TestTicksIsAHypertableOnTsWithOneDayChunks(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	var dim string
	var interval time.Duration
	err := conn.QueryRow(context.Background(), `SELECT column_name, time_interval::text::interval
		FROM timescaledb_information.dimensions WHERE hypertable_name = 'ticks'`).Scan(&dim, &interval)
	if err != nil {
		t.Fatal(err)
	}
	if dim != "ts" || interval != 24*time.Hour {
		t.Fatalf("dimension %q interval %v; want ts and 24h", dim, interval)
	}
}

// bar is the published shape: the contract's column order and meaning.
type bar struct {
	symbol                  string
	bucket                  time.Time
	open, high, low, close_ int64
	volume, trades          int64
}

func bars(t *testing.T, conn *pgx.Conn, view string) []bar {
	t.Helper()
	rows, err := conn.Query(context.Background(),
		`SELECT symbol, bucket_start, open, high, low, close, volume, trade_count FROM `+view+` ORDER BY symbol, bucket_start`)
	if err != nil {
		t.Fatalf("%s: %v", view, err)
	}
	defer rows.Close()
	var out []bar
	for rows.Next() {
		var b bar
		if err := rows.Scan(&b.symbol, &b.bucket, &b.open, &b.high, &b.low, &b.close_, &b.volume, &b.trades); err != nil {
			t.Fatal(err)
		}
		b.bucket = b.bucket.UTC()
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// handTicks: BTCUSDT over three minutes plus one tick the day before, ETHUSDT in two of them.
// Ties in ts are inserted in the wrong order on purpose: open and close follow (ts, seq).
func handTicks() []tick {
	return []tick{
		// 2026-03-01 23:59 (the day before): a bar of its own in the 1-minute, 5-minute and daily views.
		{"BTCUSDT", at("2026-03-01T23:59:59.999999Z"), 100, px(80), px(1)},
		// 12:00: five ticks; seq 2 and 1 share a ts, so do seq 5 and 4 (the last of the minute).
		{"BTCUSDT", at("2026-03-02T12:00:00.1Z"), 2, px(105), px(3)},
		{"BTCUSDT", at("2026-03-02T12:00:00.1Z"), 1, px(100), px(2)},
		{"BTCUSDT", at("2026-03-02T12:00:30Z"), 3, px(120), px(1)},
		{"BTCUSDT", at("2026-03-02T12:00:59.999999Z"), 5, px(95), px(5)},
		{"BTCUSDT", at("2026-03-02T12:00:59.999999Z"), 4, px(90), px(4)},
		// 12:01
		{"BTCUSDT", at("2026-03-02T12:01:00Z"), 6, px(95), px(1)},
		{"BTCUSDT", at("2026-03-02T12:01:10Z"), 7, px(97), px(2)},
		// 12:02
		{"BTCUSDT", at("2026-03-02T12:02:00Z"), 8, px(97), px(7)},
		// the other symbol: minutes 12:00 and 12:02, none in 12:01
		{"ETHUSDT", at("2026-03-02T12:00:10Z"), 1, px(50), px(1)},
		{"ETHUSDT", at("2026-03-02T12:02:50Z"), 2, px(40), px(2)},
	}
}

func wantBars1m() []bar {
	return []bar{
		{"BTCUSDT", at("2026-03-01T23:59:00Z"), px(80), px(80), px(80), px(80), px(1), 1},
		{"BTCUSDT", at("2026-03-02T12:00:00Z"), px(100), px(120), px(90), px(95), px(15), 5},
		{"BTCUSDT", at("2026-03-02T12:01:00Z"), px(95), px(97), px(95), px(97), px(3), 2},
		{"BTCUSDT", at("2026-03-02T12:02:00Z"), px(97), px(97), px(97), px(97), px(7), 1},
		{"ETHUSDT", at("2026-03-02T12:00:00Z"), px(50), px(50), px(50), px(50), px(1), 1},
		{"ETHUSDT", at("2026-03-02T12:02:00Z"), px(40), px(40), px(40), px(40), px(2), 1},
	}
}

func wantBars5m() []bar {
	return []bar{
		{"BTCUSDT", at("2026-03-01T23:55:00Z"), px(80), px(80), px(80), px(80), px(1), 1},
		{"BTCUSDT", at("2026-03-02T12:00:00Z"), px(100), px(120), px(90), px(97), px(25), 8},
		{"ETHUSDT", at("2026-03-02T12:00:00Z"), px(50), px(50), px(40), px(40), px(3), 2},
	}
}

func wantBars1d() []bar {
	return []bar{
		{"BTCUSDT", at("2026-03-01T00:00:00Z"), px(80), px(80), px(80), px(80), px(1), 1},
		{"BTCUSDT", at("2026-03-02T00:00:00Z"), px(100), px(120), px(90), px(97), px(25), 8},
		{"ETHUSDT", at("2026-03-02T00:00:00Z"), px(50), px(50), px(40), px(40), px(3), 2},
	}
}

func checkBars(t *testing.T, conn *pgx.Conn, label string) {
	t.Helper()
	for view, want := range map[string][]bar{"bars_1m": wantBars1m(), "bars_5m": wantBars5m(), "bars_1d": wantBars1d()} {
		if got := bars(t, conn, view); !slices.Equal(got, want) {
			t.Errorf("%s, %s:\n got  %+v\n want %+v", label, view, got, want)
		}
	}
}

// rollUp computes a coarser bar series from bars_1m by hand, to compare with the views.
func rollUp(minutes []bar, bucket func(time.Time) time.Time) []bar {
	var out []bar
	for _, m := range minutes {
		key := bucket(m.bucket)
		if n := len(out); n > 0 && out[n-1].symbol == m.symbol && out[n-1].bucket.Equal(key) {
			b := &out[n-1]
			b.high, b.low, b.close_ = max(b.high, m.high), min(b.low, m.low), m.close_
			b.volume += m.volume
			b.trades += m.trades
			continue
		}
		m.bucket = key
		out = append(out, m)
	}
	return out
}

func TestBarsMatchHandComputed(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn, handTicks()...)

	// Nothing was refreshed yet: the views must still be right (real-time aggregation).
	checkBars(t, conn, "before any refresh")

	if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at("2026-03-01T00:00:00Z"), at("2026-03-03T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	checkBars(t, conn, "after refresh_bars")

	// 5-minute and daily bars agree with sums of the 1-minute bars.
	m1 := bars(t, conn, "bars_1m")
	if got, want := bars(t, conn, "bars_5m"), rollUp(m1, func(ts time.Time) time.Time { return ts.Truncate(5 * time.Minute) }); !slices.Equal(got, want) {
		t.Errorf("bars_5m is not the roll-up of bars_1m:\n got  %+v\n want %+v", got, want)
	}
	if got, want := bars(t, conn, "bars_1d"), rollUp(m1, func(ts time.Time) time.Time { return ts.Truncate(24 * time.Hour) }); !slices.Equal(got, want) {
		t.Errorf("bars_1d is not the roll-up of bars_1m:\n got  %+v\n want %+v", got, want)
	}

	// A tick that arrives after the refresh shows up at once, without another refresh.
	insert(t, conn, tick{"BTCUSDT", at("2026-03-02T12:03:00Z"), 9, px(99), px(1)})
	last := bars(t, conn, "bars_1m")
	if got := last[len(last)-3]; got.bucket != at("2026-03-02T12:03:00Z") || got.close_ != px(99) {
		t.Errorf("a new tick is not in bars_1m: %+v", got)
	}
}

func TestViewColumnsMatchTheContract(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	want := []string{
		"symbol text", "bucket_start timestamp with time zone",
		"open bigint", "high bigint", "low bigint", "close bigint", "volume bigint", "trade_count bigint",
	}
	for _, view := range []string{"bars_1m", "bars_5m", "bars_1d"} {
		rows, err := conn.Query(context.Background(),
			`SELECT column_name || ' ' || data_type FROM information_schema.columns
			 WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position`, view)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			got = append(got, s)
		}
		rows.Close()
		if !slices.Equal(got, want) {
			t.Errorf("%s columns %v; want %v", view, got, want)
		}
	}
}

func materializedRows(t *testing.T, conn *pgx.Conn, view string) int64 {
	t.Helper()
	var schema, table string
	err := conn.QueryRow(context.Background(), `SELECT materialization_hypertable_schema, materialization_hypertable_name
		FROM timescaledb_information.continuous_aggregates WHERE view_name = $1`, view).Scan(&schema, &table)
	if err != nil {
		t.Fatal(err)
	}
	return count(t, conn, fmt.Sprintf(`SELECT count(*) FROM %s.%s`, schema, table))
}

func TestRefreshBarsMaterializesTheWrittenRange(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn, handTicks()...)
	for _, v := range []string{"bars_1m", "bars_5m", "bars_1d"} {
		if n := materializedRows(t, conn, v); n != 0 {
			t.Fatalf("%s has %d materialized rows before any refresh", v, n)
		}
	}
	refresh := func(from, to string) {
		t.Helper()
		if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at(from), at(to)); err != nil {
			t.Fatalf("refresh_bars(%s, %s): %v", from, to, err)
		}
	}
	// A range in the past, not relative to now(): the refresh is for what was written (ADR-017).
	// Everything that ends by 12:03 is materialized, the day before included (0004: a refresh starts at the
	// beginning of time, so nothing pending is skipped); the 5-minute bucket 12:00 and the day are not finished at
	// 12:03, so they stay real-time.
	refresh("2026-03-02T00:00:00Z", "2026-03-02T12:03:00Z")
	for v, want := range map[string]int64{"bars_1m": 6, "bars_5m": 1, "bars_1d": 1} {
		if got := materializedRows(t, conn, v); got != want {
			t.Errorf("%s: %d materialized rows after refreshing 2026-03-02 up to 12:03; want %d", v, got, want)
		}
	}
	// The unfinished buckets are still right, and so is the day before.
	for view, want := range map[string][]bar{"bars_1m": wantBars1m(), "bars_5m": wantBars5m(), "bars_1d": wantBars1d()} {
		if got := bars(t, conn, view); !slices.Equal(got, want) {
			t.Errorf("after a refresh up to 12:03, %s:\n got  %+v\n want %+v", view, got, want)
		}
	}
	// A finished range: to_ts after the last tick materializes the last buckets too.
	refresh("2026-03-01T00:00:00Z", "2026-03-04T00:00:00Z")
	for v, want := range map[string]int64{"bars_1m": 6, "bars_5m": 3, "bars_1d": 3} {
		if got := materializedRows(t, conn, v); got != want {
			t.Errorf("%s: %d materialized rows after refreshing both days; want %d", v, got, want)
		}
	}
	checkBars(t, conn, "after both days were refreshed")
}

// The live edge, which is what the writer (E3.3) does all day: refresh up to the last tick's time,
// then write more ticks. The open buckets must keep showing the new ticks without another refresh.
func TestTicksAfterTheRefreshedEdgeAreVisibleAtOnce(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn, tick{"BTCUSDT", at("2026-03-02T12:00:10Z"), 1, px(100), px(1)})
	if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at("2026-03-02T00:00:00Z"), at("2026-03-02T12:00:10Z")); err != nil {
		t.Fatal(err)
	}
	// Later ticks of the same minute, 5-minute bucket and day.
	insert(t, conn,
		tick{"BTCUSDT", at("2026-03-02T12:00:20Z"), 2, px(130), px(2)},
		tick{"BTCUSDT", at("2026-03-02T12:00:30Z"), 3, px(90), px(3)})
	want := bar{"BTCUSDT", at("2026-03-02T12:00:00Z"), px(100), px(130), px(90), px(90), px(6), 3}
	for view, bucket := range map[string]string{"bars_1m": "2026-03-02T12:00:00Z", "bars_5m": "2026-03-02T12:00:00Z", "bars_1d": "2026-03-02T00:00:00Z"} {
		w := want
		w.bucket = at(bucket)
		got := bars(t, conn, view)
		if len(got) != 1 || got[0] != w {
			t.Errorf("%s after later ticks: %+v; want one bar %+v", view, got, w)
		}
	}
}

// What the writer (E3.3) has to know: once a range was refreshed, the views add the ticks that lie
// after it on the fly, but ticks before it that were written later (a replay of an older dataset)
// show only after refresh_bars covers them. Real-time aggregation is not a substitute for it.
func TestPastBeforeTheWatermarkIsInvisibleUntilRefreshed(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn, tick{"BTCUSDT", at("2026-03-02T12:00:00Z"), 1, px(100), px(1)})
	if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at("2026-03-02T00:00:00Z"), at("2026-03-03T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	insert(t, conn, tick{"BTCUSDT", at("2026-02-01T12:00:00Z"), 1, px(70), px(1)}) // an older day, written later
	if n := count(t, conn, `SELECT count(*) FROM bars_1m`); n != 1 {
		t.Fatalf("%d one-minute bars before refreshing the older day; want 1 (it is not visible yet)", n)
	}
	if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at("2026-02-01T00:00:00Z"), at("2026-02-02T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	if n := count(t, conn, `SELECT count(*) FROM bars_1m`); n != 2 {
		t.Fatalf("%d one-minute bars after refreshing it; want 2", n)
	}
}

// Found by the replay test (E3.6): two writers, or a writer after a restart, call refresh_bars for ranges of their own.
// A second caller that only wrote later ticks must not leave a gap between its range and the first caller's.
func TestRefreshBarsLeavesNoGapBetweenTwoCallers(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn,
		tick{"BTCUSDT", at("2026-03-02T12:00:10Z"), 1, px(100), px(1)}, // A's
		tick{"BTCUSDT", at("2026-03-02T12:10:10Z"), 2, px(110), px(1)}, // nobody refreshes the minutes in between ...
		tick{"BTCUSDT", at("2026-03-02T12:20:10Z"), 3, px(120), px(1)}) // ... B's
	call := func(from, to string) {
		t.Helper()
		if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at(from), at(to)); err != nil {
			t.Fatal(err)
		}
	}
	call("2026-03-02T12:00:10Z", "2026-03-02T12:05:00Z") // writer A, up to 12:05
	call("2026-03-02T12:20:10Z", "2026-03-02T12:21:30Z") // writer B, which only wrote 12:20 (its bucket is finished by 12:21:30)
	if n := count(t, conn, `SELECT count(*) FROM bars_1m`); n != 3 {
		t.Fatalf("%d one-minute bars; want 3: the tick at 12:10 fell into the gap between the two calls and vanished from the view", n)
	}
}

// And the stale bucket: a late batch inside a bucket that was materialized already, refreshed with a to_ts inside that bucket.
func TestRefreshBarsReMaterializesABucketThatReceivedLateTicks(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn,
		tick{"BTCUSDT", at("2026-03-02T12:00:10Z"), 1, px(100), px(1)},
		tick{"BTCUSDT", at("2026-03-02T12:05:10Z"), 2, px(105), px(1)})
	call := func(from, to string) {
		t.Helper()
		if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at(from), at(to)); err != nil {
			t.Fatal(err)
		}
	}
	call("2026-03-02T12:00:00Z", "2026-03-02T12:05:20Z")                           // the 12:00 minute is materialized, the watermark is past it
	insert(t, conn, tick{"BTCUSDT", at("2026-03-02T12:00:40Z"), 3, px(95), px(2)}) // a lagging writer's tick, into the 12:00 minute
	call("2026-03-02T12:00:40Z", "2026-03-02T12:00:50Z")                           // its refresh ends inside that same minute
	got := bars(t, conn, "bars_1m")
	if len(got) != 2 || got[0].trades != 2 || got[0].low != px(95) || got[0].volume != px(3) {
		t.Fatalf("the 12:00 bar after the late tick: %+v; want 2 trades, low 95, volume 3", got)
	}
}

// A writer killed after it stored ticks and before its next refresh takes its pending range with it. A later refresh by anybody,
// naming a range that has nothing to do with it, must still repair those buckets (the invalidation log is durable).
func TestRefreshBarsRepairsWhatACrashedWriterNeverRefreshed(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	conn := d.Owner()
	insert(t, conn,
		tick{"BTCUSDT", at("2026-03-02T12:00:10Z"), 1, px(100), px(1)},
		tick{"BTCUSDT", at("2026-03-02T12:30:10Z"), 2, px(130), px(1)})
	call := func(from, to string) {
		t.Helper()
		if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, at(from), at(to)); err != nil {
			t.Fatal(err)
		}
	}
	call("2026-03-02T12:00:00Z", "2026-03-02T12:31:00Z") // the 12:00 minute is materialized
	// the crashed writer stored these and never refreshed
	insert(t, conn,
		tick{"BTCUSDT", at("2026-03-02T12:00:20Z"), 3, px(110), px(1)},
		tick{"BTCUSDT", at("2026-03-02T12:00:50Z"), 4, px(90), px(1)})
	// a restarted writer's first refresh: only the range of its own (later) ticks
	insert(t, conn, tick{"BTCUSDT", at("2026-03-02T12:40:10Z"), 5, px(140), px(1)})
	call("2026-03-02T12:40:10Z", "2026-03-02T12:41:30Z")
	got := bars(t, conn, "bars_1m")
	if len(got) == 0 || got[0].trades != 3 || got[0].high != px(110) || got[0].low != px(90) || got[0].close_ != px(90) {
		t.Fatalf("the 12:00 bar: %+v; want 3 trades, high 110, low 90, close 90 (the ticks of the crashed writer)", got)
	}
}

func TestHistoricalTicksKept(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{}) // defaults: no retention, no compression
	conn := d.Owner()
	old := time.Now().UTC().AddDate(0, 0, -200).Truncate(time.Minute)
	insert(t, conn,
		tick{"BTCUSDT", old.Add(5 * time.Second), 1, px(100), px(1)},
		tick{"BTCUSDT", old.Add(10 * time.Second), 2, px(110), px(2)},
		tick{"BTCUSDT", old.AddDate(0, 0, -100), 1, px(90), px(1)}) // 300 days old

	if n := count(t, conn, `SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'ticks'`); n != 0 {
		t.Fatalf("%d background jobs on ticks by default; want none (wall-clock policies are off)", n)
	}
	if _, err := conn.Exec(context.Background(), `CALL refresh_bars($1, $2)`, old.AddDate(0, 0, -101), old.AddDate(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	// Run every job this role owns, as the scheduler would (system jobs belong to postgres).
	rows, err := conn.Query(context.Background(), `SELECT job_id FROM timescaledb_information.jobs WHERE owner::text = current_user`)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int32
	for rows.Next() {
		var id int32
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		if _, err := conn.Exec(context.Background(), `CALL run_job($1)`, id); err != nil {
			t.Fatalf("run_job(%d): %v", id, err)
		}
	}
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 3 {
		t.Fatalf("%d ticks after the jobs ran; want 3", n)
	}
	if n := count(t, conn, `SELECT count(*) FROM bars_1m`); n != 2 {
		t.Fatalf("%d one-minute bars; want 2 (the old ticks are aggregated)", n)
	}
	if n := count(t, conn, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'ticks' AND is_compressed`); n != 0 {
		t.Fatalf("%d compressed chunks by default; want 0", n)
	}
}

func TestPoliciesCompressAndRetainOnlyWhenAsked(t *testing.T) {
	d := newDB(t)
	opts := migrate.Options{CompressAfter: "7 days", RetainFor: "90 days"}
	mustMigrate(t, d, opts)
	conn := d.Owner()
	now := time.Now().UTC().Truncate(time.Minute)
	insert(t, conn,
		tick{"BTCUSDT", now.AddDate(0, 0, -300), 1, px(90), px(1)},
		tick{"BTCUSDT", now.AddDate(0, 0, -30), 1, px(100), px(1)},
		tick{"BTCUSDT", now.AddDate(0, 0, -30).Add(time.Second), 2, px(101), px(1)},
		tick{"BTCUSDT", now.Add(-time.Minute), 1, px(110), px(1)})

	jobs := func(proc string) int64 {
		return count(t, conn, `SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'ticks' AND proc_name = $1`, proc)
	}
	if jobs("policy_compression") != 1 || jobs("policy_retention") != 1 {
		t.Fatalf("want one compression and one retention job on ticks; got %d and %d", jobs("policy_compression"), jobs("policy_retention"))
	}
	run := func(proc string) {
		t.Helper()
		var id int32
		if err := conn.QueryRow(context.Background(),
			`SELECT job_id FROM timescaledb_information.jobs WHERE hypertable_name = 'ticks' AND proc_name = $1`, proc).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(context.Background(), `CALL run_job($1)`, id); err != nil {
			t.Fatalf("run_job %s: %v", proc, err)
		}
	}
	run("policy_compression")
	if n := count(t, conn, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'ticks' AND is_compressed`); n < 1 {
		t.Fatal("no chunk was compressed")
	}
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 4 {
		t.Fatalf("%d ticks after compression; want 4", n)
	}
	// A redelivered tick in a compressed chunk is still not stored twice.
	tag, err := conn.Exec(context.Background(),
		`INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ('BTCUSDT', $1, 1, $2, $3, 'buy') ON CONFLICT DO NOTHING`,
		now.AddDate(0, 0, -30), px(100), px(1))
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("redelivery into a compressed chunk: rows %d err %v; want 0", tag.RowsAffected(), err)
	}
	run("policy_retention")
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 3 {
		t.Fatalf("%d ticks after retention; want 3 (the 300-day-old tick is dropped)", n)
	}

	// Migrating again without the settings switches the policies off.
	mustMigrate(t, d, migrate.Options{})
	if jobs("policy_compression") != 0 || jobs("policy_retention") != 0 {
		t.Fatal("the policies are still there after migrating with the settings unset")
	}
	if n := count(t, conn, `SELECT count(*) FROM ticks`); n != 3 {
		t.Fatalf("%d ticks after switching the policies off; want 3", n)
	}
}

func TestBadPolicyIntervalIsRefused(t *testing.T) {
	d := newDB(t)
	if _, err := migrate.Run(context.Background(), d.OwnerURL, migrate.Options{CompressAfter: "soon"}); err == nil {
		t.Fatal("want an error for an interval that is not one")
	}
}

func TestReaderRoleSeesOnlyViews(t *testing.T) {
	d := newDB(t)
	mustMigrate(t, d, migrate.Options{})
	insert(t, d.Owner(), handTicks()...)
	r := d.Conn(d.Reader)
	ctx := context.Background()

	for view, want := range map[string]int64{"bars_1m": 6, "bars_5m": 3, "bars_1d": 3} {
		if n := count(t, r, `SELECT count(*) FROM `+view); n != want {
			t.Errorf("reader sees %d rows in %s; want %d", n, view, want)
		}
	}
	denied := map[string]string{
		"select ticks":             `SELECT count(*) FROM ticks`,
		"insert ticks":             `INSERT INTO ticks (symbol, ts, seq, price, qty, side) VALUES ('X', now(), 1, 1, 1, 'buy')`,
		"update ticks":             `UPDATE ticks SET price = 1`,
		"delete from ticks":        `DELETE FROM ticks`,
		"select schema_migrations": `SELECT count(*) FROM schema_migrations`,
		"create a table":           `CREATE TABLE loot (x int)`,
		"refresh":                  `CALL refresh_bars(now() - interval '1 day', now())`,
	}
	for name, stmt := range denied {
		_, err := r.Exec(ctx, stmt)
		if got := sqlState(err); got != "42501" {
			t.Errorf("%s: sqlstate %q err %v; want 42501 insufficient_privilege", name, got, err)
		}
	}
	// A view of this kind cannot be written to at all (55000), a second wall behind the privilege.
	for name, stmt := range map[string]string{
		"insert into a view": `INSERT INTO bars_1m (symbol, bucket_start, open, high, low, close, volume, trade_count) VALUES ('X', now(), 1, 1, 1, 1, 1, 1)`,
		"update a view":      `UPDATE bars_1m SET open = 0`,
		"delete from a view": `DELETE FROM bars_1m`,
	} {
		if _, err := r.Exec(ctx, stmt); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	// The privileges themselves: SELECT on the three views and nothing else, anywhere.
	owner := d.Owner()
	for _, rel := range []string{"ticks", "schema_migrations", "bars_1m", "bars_5m", "bars_1d"} {
		for _, priv := range []string{"INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"} {
			var has bool
			if err := owner.QueryRow(ctx, `SELECT has_table_privilege('marketdata_reader', $1, $2)`, rel, priv).Scan(&has); err != nil {
				t.Fatal(err)
			}
			if has {
				t.Errorf("reader has %s on %s", priv, rel)
			}
		}
		var sel bool
		if err := owner.QueryRow(ctx, `SELECT has_table_privilege('marketdata_reader', $1, 'SELECT')`, rel).Scan(&sel); err != nil {
			t.Fatal(err)
		}
		if want := rel != "ticks" && rel != "schema_migrations"; sel != want {
			t.Errorf("reader SELECT on %s = %v; want %v", rel, sel, want)
		}
	}
}
