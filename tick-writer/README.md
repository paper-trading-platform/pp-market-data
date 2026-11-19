# tick-writer

Owns the `ticks` database: the table, the published bar views, and their migrations (E3.1). The
consumer that fills it is E3.2 and E3.3; this folder does not read Kafka yet.

## Run the migrations

```bash
TICKS_DB_URL=postgres://tickwriter:<password>@localhost:5435/ticks go run ./cmd/tick-writer migrate
```

`migrate` exits 0 when the database is up to date, printing `migrate: up to date` or the files it
applied. Run it as the `tickwriter` role of the dev stack (the owner of the `ticks` database; the
`timescaledb` extension is created by `deploy/compose/init/timescale.sh`). The URL comes from the
environment only and is never printed.

| Variable | Meaning |
|---|---|
| `TICKS_DB_URL` | required |
| `TICKS_COMPRESS_AFTER` | optional, a whole number and a unit such as `7 days`: turns the compression policy on |
| `TICKS_RETAIN_FOR` | optional, such as `90 days`: turns the retention policy on |

## What the migrations create

- `ticks (symbol, ts, seq, price, qty, side, dataset_id, ingested_at)`: a hypertable on `ts` with
  one chunk per UTC day, `UNIQUE (symbol, ts, seq)`, checks `price > 0`, `qty > 0`, `seq >= 1` and
  `side IN ('buy','sell','unknown')`. Prices and quantities are `bigint` at scale 8.
- `bars_1m`, `bars_5m`, `bars_1d`: continuous aggregates with real-time aggregation
  (`materialized_only = false`). `bars_5m` and `bars_1d` are hierarchical, built on `bars_1m`.
  Columns and types are the published contract (`contracts/read-models/README.md`).
  `open` and `close` are the first and last price by `(ts, seq)`, so ticks in the same microsecond
  are ordered by `seq`.
- `refresh_bars(from_ts, to_ts)`, a procedure (see below), owner-only.
- `schema_migrations`, the version table. Migrations are the plain SQL files in `migrations/`,
  embedded in the binary and applied in order, each in one transaction, under an advisory lock.
  There is no migration library. A run is re-runnable: a second run changes nothing.
- Every run also grants `SELECT` on the three views to `marketdata_reader` (when that role exists)
  and nothing else; the role cannot read `ticks`, write anything, or call `refresh_bars`.

## Refreshing the bars (for E3.3)

There is **no refresh policy**. ADR-017: a replay writes the past, so a window relative to `now()`
would never cover it. The writer refreshes the range it wrote:

```sql
CALL refresh_bars(first_ts, to_ts);
```

For each view, the buckets that start at or after `first_ts` (rounded down) and **end at or before
`to_ts`** are materialized. A bucket that `to_ts` falls inside is left alone on purpose.

How the views read, which is why this matters: a view shows the materialized buckets **plus the
ticks newer than the refreshed range**. So:

- Nothing refreshed yet: the views are right, from the raw ticks.
- **Live data:** call it with `to_ts` = the last tick's time. Every open bucket (the minute, the
  5 minutes, the day) stays real-time, and later ticks show at once without another refresh
  (`TestTicksAfterTheRefreshedEdgeAreVisibleAtOnce`). Refreshing a day to its end would hide the
  rest of that day from readers until the next refresh.
- **A finished range**, such as a whole dataset: pass a `to_ts` after the last tick (for example the
  last tick plus one day) so its last buckets are materialized too.
- **An older range written later** (a replay of an older dataset after a newer one) is invisible
  until `refresh_bars` covers it (`TestPastBeforeTheWatermarkIsInvisibleUntilRefreshed`). The writer
  must call it for every range it writes, older ones included. Between the write and the refresh the
  views show the old values for that range: the lag is by design.

Call it on its own connection or statement with autocommit, never inside a transaction block
(`refresh_continuous_aggregate` commits as it goes), and debounced: once per batch or interval,
never per row. The three views are refreshed one after the other, each in its own commit: if a
call fails half-way the earlier ones stay and the call can simply be repeated. Concurrent calls
from several writers were not tested.

## Limits to know

- `volume` is `bigint` at scale 8 (the contract), so a bar's volume tops out at about 9.2 billion
  units. A token that trades more than that in a day would make `bars_1d` (and its refresh) fail with
  "bigint out of range". Not handled here; E3.5 (data-quality rules) or a contract change has to decide.
- The unique key `(symbol, ts, seq)` does not contain `dataset_id`. Two datasets that overlap in
  time and both start `seq` at 1 would collide, and `ON CONFLICT DO NOTHING` (E3.3) silently drops
  the second. Replay one dataset per time range, or reset between datasets.
- `marketdata_reader` can select from the three views and, through them, from the extension's
  internal tables behind them (aggregates only, never raw ticks). It cannot write anywhere, create
  objects or temporary tables, or call `refresh_bars`. It can read every symbol (by design,
  ADR-008), and no statement timeout is set for it.
- Grants are added on every run but never taken away; if someone widens the role by hand, `migrate`
  does not undo it. If `marketdata_reader` does not exist yet, nothing is granted and the next run
  does it.

## Compression and retention

Off by default. They are **wall-clock** policies (relative to the database's `now()`), which a
replay of historical data does not follow ([ADR-017](../../docs/agent/decisions/ADR-017-replay-clock.md)):
with `TICKS_RETAIN_FOR=90 days`, a 2025 dataset replayed today is dropped at the next retention run.
Set them only for a long-running deployment where ticks really are recent. A setting must be a whole number with a unit (`7 days`, `2 months`): a bare `90` is refused, because
PostgreSQL reads it as 90 seconds and a retention policy of 90 seconds deletes almost everything.
Every `migrate` run makes the policies match the variables (unset removes them) and says what it
changed. Compression segments by `symbol` and orders by
`(ts, seq)`.

## Tests

`make test` runs the tests, including the database ones against a throwaway TimescaleDB container
(`timescale/timescaledb:2.17.2-pg17`, the image of the dev stack), started with the Docker CLI:
Docker must be running. `go test -short ./...` skips them. Credentials are made up per run.
`make lint` runs gofmt, vet and golangci-lint.
