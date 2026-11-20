package write_test

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/dbtest"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/write"
)

// These run against a real TimescaleDB (a throwaway container; Docker must be running).
// `go test -short` skips them.
var server *dbtest.Server

func TestMain(m *testing.M) {
	flag.Parse()
	code := func() int {
		if !testing.Short() {
			s, err := dbtest.Start()
			if err != nil {
				fmt.Fprintln(os.Stderr, "FAIL: cannot start the TimescaleDB test container (is Docker running?):", err)
				return 1
			}
			server = s
			defer s.Stop()
		}
		return m.Run()
	}()
	os.Exit(code)
}

type env struct {
	url  string
	pool *pgxpool.Pool
	conn *pgx.Conn
	in   *write.Inserter
	m    *write.Metrics
}

func setup(t *testing.T) *env {
	t.Helper()
	if server == nil {
		t.Skip("short mode: needs Docker")
	}
	db := server.NewDB(t)
	if _, err := migrate.Run(context.Background(), db.OwnerURL, migrate.Options{}); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	conn, err := pgx.Connect(context.Background(), db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	m := write.NewMetrics(nil)
	in := write.New(write.Config{Pool: pool, Metrics: m, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	return &env{url: db.OwnerURL, pool: pool, conn: conn, in: in, m: m}
}

func (e *env) count(t *testing.T) int64 {
	t.Helper()
	var n int64
	if err := e.conn.QueryRow(context.Background(), `SELECT count(*) FROM ticks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

var day = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

func ticks(from, to int) []consume.Tick {
	var out []consume.Tick
	for seq := from; seq <= to; seq++ {
		out = append(out, consume.Tick{
			Symbol: fmt.Sprintf("SYM%d", seq%5), TsUs: day.Add(time.Duration(seq) * time.Second).UnixMicro(), Seq: int64(seq),
			Price: int64(seq%1000+1) * 100_000_000, Qty: 50_000_000, Side: "buy", DatasetID: "test",
		})
	}
	return out
}

func TestInsertsABatchWithExactValues(t *testing.T) {
	e := setup(t)
	batch := []consume.Tick{
		{Symbol: "BTCUSDT", TsUs: day.Add(1500 * time.Millisecond).UnixMicro(), Seq: 7, Price: 6543210000000, Qty: 1000000, Side: "sell", DatasetID: "d1"},
		{Symbol: "ETHUSDT", TsUs: day.UnixMicro() + 1, Seq: 1, Price: 1, Qty: 9223372036854775807, Side: "unknown", DatasetID: "d2"},
	}
	if err := e.in.Handle(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	var sym, side, ds string
	var ts time.Time
	var seq, price, qty int64
	err := e.conn.QueryRow(context.Background(), `SELECT symbol, ts, seq, price, qty, side, dataset_id FROM ticks WHERE symbol = 'BTCUSDT'`).Scan(&sym, &ts, &seq, &price, &qty, &side, &ds)
	if err != nil {
		t.Fatal(err)
	}
	if !ts.Equal(day.Add(1500*time.Millisecond)) || seq != 7 || price != 6543210000000 || qty != 1000000 || side != "sell" || ds != "d1" {
		t.Fatalf("%v %d %d %d %s %s", ts, seq, price, qty, side, ds)
	}
	var big int64
	if err := e.conn.QueryRow(context.Background(), `SELECT qty FROM ticks WHERE symbol = 'ETHUSDT'`).Scan(&big); err != nil || big != 9223372036854775807 {
		t.Fatalf("qty %d %v", big, err)
	}
}

func TestRedeliveredBatchIsNoOp(t *testing.T) {
	e := setup(t)
	batch := ticks(1, 10_000)
	for i := 0; i < 2; i++ {
		if err := e.in.Handle(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
	if n := e.count(t); n != 10_000 {
		t.Fatalf("%d rows after the same 10,000 ticks were handled twice; want 10,000", n)
	}
	if got := testutil.ToFloat64(e.m.Inserted); got != 10_000 {
		t.Fatalf("inserted counter %v", got)
	}
	if got := testutil.ToFloat64(e.m.Duplicates); got != 10_000 {
		t.Fatalf("duplicates counter %v; want the 10,000 of the second delivery", got)
	}
}

func TestOverlappingBatchesInsertOnlyTheNewRows(t *testing.T) {
	e := setup(t)
	for _, b := range [][]consume.Tick{ticks(1, 6000), ticks(4001, 10_000), ticks(1, 10_000), ticks(9990, 10_000)} {
		if err := e.in.Handle(context.Background(), b); err != nil {
			t.Fatal(err)
		}
	}
	if n := e.count(t); n != 10_000 {
		t.Fatalf("%d rows; want 10,000", n)
	}
}

func TestADuplicateInsideOneBatchIsStoredOnce(t *testing.T) {
	e := setup(t)
	b := ticks(1, 3)
	b = append(b, b[1], b[1])
	if err := e.in.Handle(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if n := e.count(t); n != 3 {
		t.Fatalf("%d rows; want 3", n)
	}
}

func TestABadRowFailsTheWholeBatchAndStoresNothing(t *testing.T) {
	e := setup(t)
	b := ticks(1, 100)
	b[50].Price = 0 // the table refuses it
	if err := e.in.Handle(context.Background(), b); err == nil {
		t.Fatal("want an error")
	}
	if n := e.count(t); n != 0 {
		t.Fatalf("%d rows stored from a failed batch; want none (one transaction per flush)", n)
	}
}

func TestAnEmptyBatchDoesNothing(t *testing.T) {
	e := setup(t)
	if err := e.in.Handle(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestRefreshMakesTheWrittenRangeMaterializedAndTheBarsAreRight(t *testing.T) {
	e := setup(t)
	if err := e.in.Handle(context.Background(), ticks(1, 300)); err != nil {
		t.Fatal(err)
	}
	e.in.Refresh(context.Background()) // live refresh: up to the last tick
	var n int64
	if err := e.conn.QueryRow(context.Background(), `SELECT count(*) FROM bars_1m`).Scan(&n); err != nil || n == 0 {
		t.Fatalf("bars_1m has %d rows (%v)", n, err)
	}
	var trades int64
	if err := e.conn.QueryRow(context.Background(), `SELECT sum(trade_count) FROM bars_1m`).Scan(&trades); err != nil || trades != 300 {
		t.Fatalf("bars_1m counts %d trades; want 300 (%v)", trades, err)
	}
	if got := testutil.ToFloat64(e.m.Refreshes); got != 1 {
		t.Fatalf("refreshes %v", got)
	}
}

// A stream that pauses and then resumes on the same day: the ticks after the pause must show in the
// bars at once, whatever refreshes ran during the pause.
func TestTicksAfterAPauseAreVisibleInTheBars(t *testing.T) {
	e := setup(t)
	clock := day.Add(12 * time.Hour)
	in := write.New(write.Config{
		Pool: e.pool, Now: func() time.Time { return clock },
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	tick := func(at time.Duration, seq int64, price int64) consume.Tick {
		return consume.Tick{Symbol: "BTCUSDT", TsUs: day.Add(at).UnixMicro(), Seq: seq, Price: price * 100_000_000, Qty: 100_000_000, Side: "buy", DatasetID: "d"}
	}
	if err := in.Handle(context.Background(), []consume.Tick{tick(12*time.Hour+10*time.Second, 1, 100)}); err != nil {
		t.Fatal(err)
	}
	in.Refresh(context.Background())
	clock = clock.Add(10 * time.Minute) // a long pause: every idle timer has fired
	in.Refresh(context.Background())
	in.Refresh(context.Background())

	// The stream resumes five minutes later, on the same day.
	if err := in.Handle(context.Background(), []consume.Tick{tick(12*time.Hour+5*time.Minute+30*time.Second, 2, 130)}); err != nil {
		t.Fatal(err)
	}
	in.Refresh(context.Background())

	for _, view := range []string{"bars_1m", "bars_5m", "bars_1d"} {
		var trades, closePrice int64
		err := e.conn.QueryRow(context.Background(),
			`SELECT sum(trade_count), (array_agg(close ORDER BY bucket_start DESC))[1] FROM `+view).Scan(&trades, &closePrice)
		if err != nil {
			t.Fatal(err)
		}
		if trades != 2 || closePrice != 130*100_000_000 {
			t.Errorf("%s after the pause: %d trades, last close %d; want 2 trades and a close of 130", view, trades, closePrice)
		}
	}
}

// Values are bound parameters, never part of the SQL text: hostile strings are stored as plain data.
// (The decoder refuses such symbols long before they get here; this is the second wall.)
func TestHostileStringsAreStoredAsDataNotRunAsSQL(t *testing.T) {
	e := setup(t)
	evil := `x'); DROP TABLE ticks; --`
	batch := []consume.Tick{{
		Symbol: evil, TsUs: day.UnixMicro(), Seq: 1, Price: 1, Qty: 1, Side: "buy",
		DatasetID: `' OR 1=1; DELETE FROM ticks; --`,
	}}
	if err := e.in.Handle(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	var sym, ds string
	if err := e.conn.QueryRow(context.Background(), `SELECT symbol, dataset_id FROM ticks`).Scan(&sym, &ds); err != nil {
		t.Fatalf("the table is gone or unreadable: %v", err)
	}
	if sym != evil || ds != batch[0].DatasetID {
		t.Fatalf("stored %q and %q", sym, ds)
	}
	if n := e.count(t); n != 1 {
		t.Fatalf("%d rows", n)
	}
}
