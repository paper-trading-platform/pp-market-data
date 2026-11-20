// Package write stores batches of ticks in the ticks hypertable, and keeps the bar views refreshed
// over the ranges it wrote (E3.3).
//
// How the 5,000-row / 200 ms batching fits the commit-after-write rule: the batching is not here.
// The consumer harness (package consume) polls until it has Config.MaxBatch records or Config.Linger
// has passed since the first one, hands the whole batch to Handle, and commits the offsets only after
// Handle returned. Handle writes the batch in one statement, so a row is durable before its offset is
// committed, and nothing is ever buffered between two Handle calls: a flush timer in this package
// would be the one way to commit an offset for a row that is still in memory.
package write

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

// Metrics of the inserter, on /metrics.
type Metrics struct {
	Inserted      prometheus.Counter
	Duplicates    prometheus.Counter
	FlushSeconds  prometheus.Histogram
	Refreshes     prometheus.Counter
	RefreshErrors prometheus.Counter
}

// NewMetrics creates the metrics and registers them with reg (nil: not registered anywhere).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Inserted:      prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_rows_inserted_total", Help: "Ticks stored."}),
		Duplicates:    prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_rows_duplicate_total", Help: "Ticks skipped because (symbol, ts, seq) was already stored."}),
		FlushSeconds:  prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tickwriter_flush_duration_seconds", Help: "Time to write one batch.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 14)}),
		Refreshes:     prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_bar_refreshes_total", Help: "Calls of refresh_bars that succeeded."}),
		RefreshErrors: prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_bar_refresh_errors_total", Help: "Calls of refresh_bars that failed (they are retried)."}),
	}
	if reg != nil {
		reg.MustRegister(m.Inserted, m.Duplicates, m.FlushSeconds, m.Refreshes, m.RefreshErrors)
	}
	return m
}

// Config of the inserter.
type Config struct {
	Pool    *pgxpool.Pool
	Metrics *Metrics // optional
	Logger  *slog.Logger

	Now           func() time.Time // the clock; default time.Now
	RefreshEvery  time.Duration    // how often RefreshLoop looks at what was written; default 5 s
	FinalizeAfter time.Duration    // idle time after which the last, open buckets are materialized; default 30 s

	// RefreshFunc replaces the call of refresh_bars, for tests.
	RefreshFunc func(ctx context.Context, from, to time.Time) error
}

// Inserter is a consume.Handler. Create it with New.
type Inserter struct {
	cfg Config
	m   *Metrics

	mu          sync.Mutex
	has         bool
	from, to    time.Time // the range written and not yet refreshed (from) up to the last tick (to)
	pendingLive bool      // something was written since the last refresh
	needFinal   bool      // the last buckets are not materialized yet
	lastWrite   time.Time
}

// New creates the inserter.
func New(cfg Config) *Inserter {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.RefreshEvery <= 0 {
		cfg.RefreshEvery = 5 * time.Second
	}
	if cfg.FinalizeAfter <= 0 {
		cfg.FinalizeAfter = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	m := cfg.Metrics
	if m == nil {
		m = NewMetrics(nil)
	}
	in := &Inserter{cfg: cfg, m: m}
	if cfg.RefreshFunc == nil {
		in.cfg.RefreshFunc = in.callRefreshBars
	}
	return in
}

const insertSQL = `INSERT INTO ticks (symbol, ts, seq, price, qty, side, dataset_id)
SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::bigint[], $4::bigint[], $5::bigint[], $6::text[], $7::text[])
ON CONFLICT (symbol, ts, seq) DO NOTHING`

// Handle writes the batch in one statement (so all of it or none of it) and returns when the rows
// are durable. A tick already stored (same symbol, ts and seq) is skipped, so a redelivered or
// overlapping batch changes nothing. It is safe to call again with the same ticks.
func (in *Inserter) Handle(ctx context.Context, batch []consume.Tick) error {
	if len(batch) == 0 {
		return nil
	}
	n := len(batch)
	symbols, sides, datasets := make([]string, n), make([]string, n), make([]string, n)
	ts := make([]time.Time, n)
	seqs, prices, qtys := make([]int64, n), make([]int64, n), make([]int64, n)
	minTs, maxTs := batch[0].TsUs, batch[0].TsUs
	for i, t := range batch {
		symbols[i], sides[i], datasets[i] = t.Symbol, t.Side, t.DatasetID
		ts[i] = time.UnixMicro(t.TsUs).UTC()
		seqs[i], prices[i], qtys[i] = t.Seq, t.Price, t.Qty
		minTs, maxTs = min(minTs, t.TsUs), max(maxTs, t.TsUs)
	}
	start := time.Now()
	tag, err := in.cfg.Pool.Exec(ctx, insertSQL, symbols, ts, seqs, prices, qtys, sides, datasets)
	if err != nil {
		return fmt.Errorf("write: insert %d ticks: %w", n, err)
	}
	in.m.FlushSeconds.Observe(time.Since(start).Seconds())
	inserted := int(tag.RowsAffected())
	in.m.Inserted.Add(float64(inserted))
	in.m.Duplicates.Add(float64(n - inserted))
	// Rows that were skipped as duplicates are in the views already, but a redelivery may be the
	// first time a crashed run's range is seen here, so the range is noted in every case.
	in.noteWritten(time.UnixMicro(minTs).UTC(), time.UnixMicro(maxTs).UTC())
	return nil
}

// noteWritten records that ticks between from and to were written.
func (in *Inserter) noteWritten(from, to time.Time) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.has {
		in.has, in.from, in.to = true, from, to
	} else {
		if from.Before(in.from) {
			in.from = from
		}
		if to.After(in.to) {
			in.to = to
		}
	}
	in.pendingLive, in.needFinal = true, true
	in.lastWrite = in.cfg.Now()
}

func (in *Inserter) callRefreshBars(ctx context.Context, from, to time.Time) error {
	// refresh_bars cannot run inside a transaction block: a pool Exec is its own statement.
	_, err := in.cfg.Pool.Exec(ctx, `CALL refresh_bars($1, $2)`, from, to)
	return err
}

// Refresh looks at what was written since the last pass and refreshes the bar views for it.
// While ticks keep arriving it refreshes up to the last tick, so the open minute, 5-minute bucket
// and day stay real-time and later ticks show at once; once nothing was written for FinalizeAfter it
// refreshes a day further, once, so the last buckets are materialized too. A failure keeps the
// range and is retried on the next pass; it never affects the commit of offsets (the views lag by
// design). RefreshLoop calls this every RefreshEvery.
func (in *Inserter) Refresh(ctx context.Context) {
	in.mu.Lock()
	if !in.has {
		in.mu.Unlock()
		return
	}
	from, to := in.from, in.to
	live := in.pendingLive
	idle := in.cfg.Now().Sub(in.lastWrite) >= in.cfg.FinalizeAfter
	final := !live && in.needFinal && idle
	in.mu.Unlock()
	if !live && !final {
		return
	}
	target := to
	if final {
		target = to.Add(24 * time.Hour)
	}
	if err := in.cfg.RefreshFunc(ctx, from, target); err != nil {
		in.m.RefreshErrors.Inc()
		in.cfg.Logger.Error("refresh of the bar views failed; will try again", "error", err)
		return
	}
	in.m.Refreshes.Inc()
	in.mu.Lock()
	defer in.mu.Unlock()
	if final {
		if in.to.Equal(to) && !in.pendingLive { // nothing was written meanwhile
			in.needFinal, in.has = false, false
		}
		return
	}
	// Live: everything up to `to` is refreshed; the next live window starts there, unless a write
	// arrived meanwhile (it set pendingLive again and may have moved the range).
	if in.to.Equal(to) && in.from.Equal(from) {
		in.pendingLive = false
		in.from = to
	}
}

// RefreshLoop calls Refresh every RefreshEvery until ctx ends, then once more so that what was
// written just before the end is refreshed. Run it in a goroutine and wait for it to return.
func (in *Inserter) RefreshLoop(ctx context.Context) {
	t := time.NewTicker(in.cfg.RefreshEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			in.Refresh(last)
			return
		case <-t.C:
			in.Refresh(ctx)
		}
	}
}
