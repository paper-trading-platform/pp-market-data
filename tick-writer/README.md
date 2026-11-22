# tick-writer

Owns the `ticks` database: the table, the published bar views, and their migrations (E3.1), and the
Kafka consumer harness (E3.2) with the inserter that fills the table (E3.3). The latest-price updater
(E3.4) is not built yet. `tick-writer run` needs `TICKS_DB_URL` and refuses to start without a
handler: a consumer with none would commit offsets for ticks it never stored.

One binary, three commands: `migrate`, `run` and `healthcheck`. The image `pp/tick-writer:dev`
(`docker build -t pp/tick-writer:dev .`) has the same three: `docker run --rm -e TICKS_DB_URL=...
pp/tick-writer:dev migrate`; `run` is its default command. It runs as uid 10001.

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
- **A finished range**, such as a whole dataset: a `to_ts` after the last tick would materialize its
  last buckets, but it moves the watermark ahead of the data, so ticks that arrive later in that
  range are invisible until refreshed. Only do it by hand when nothing more will be written there.
  The inserter never does (it stops at the last tick); the last buckets stay real-time.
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

## The consumer harness (E3.2): `internal/consume`

- **Client:** franz-go (BSD-3), cooperative-sticky rebalancing, auto-commit off.
- **Handlers:** a `Handler` takes a batch of decoded ticks (`Handle(ctx, []Tick) error`). Every
  registered handler is called for each batch, and the batch's offsets are committed (the highest
  offset of each partition, synchronously) **only after all of them returned nil**. On an error the
  same batch is handed over again after a backoff (200 ms doubling to 10 s by default), and nothing
  is committed. So **a handler is called again with the same ticks, even after it succeeded and a
  later handler failed: handlers must be idempotent.**
- **Decoding** (`Decode`) accepts exactly what `tick.v1.schema.json` accepts, with prices and
  quantities parsed to scale-8 `int64` with integer arithmetic, plus one rule of ours: price and qty
  must be positive (the schema allows `0.00000000`, the table does not). A field the schema does not
  know is refused too: a new field means a new version. A message that does not decode goes to the
  `Rejecter` (E3.5's DLQ) or, without one, is logged and counted; either way it is skipped and
  committed with its batch. A rejecter that fails blocks the commit like a handler.
- **Rebalance:** the client holds a rebalance back while a batch is in flight (`BlockRebalanceOnPoll`)
  and the loop commits before it allows one, so partitions are never handed over with a batch
  half-done. There is deliberately no commit in an "on revoked" callback: it would commit what was
  fetched, not what was handled.
- **Shutdown** (SIGTERM or Ctrl-C): stop fetching, let the batch in flight finish and commit (its
  context is not cancelled by the signal; `ShutdownTimeout`, 20 s, bounds it), close, exit 0. A batch
  whose handler was still failing at that point is not committed and arrives again after the restart.
- **Environment of `run`:** `KAFKA_BROKERS` (default `localhost:29092`), `TICKS_CONSUMER_GROUP`
  (`tick-writer`), `TICKS_TOPIC` (`ticks`), `TICKS_BATCH_SIZE` (5000), `TICKS_FLUSH_INTERVAL` (`200ms`),
  `TICKS_DB_URL` (required, the inserter) and `METRICS_LISTEN_ADDR` (`127.0.0.1:9102`; the image sets
  `0.0.0.0:9102`).
- **Data quality and the DLQ (E3.5).** Before any handler sees a batch, a message that does not decode as a Tick v1
  event, and a tick that fails a rule, are written to `ticks.dlq` as a `DlqEnvelope` (`service` `tick-writer`, the
  original topic, key and bytes, `reason.code` and `reason.message`, `failedAtTsUs`; the record key is the original
  key). Original bytes that are not valid UTF-8 are kept as `base64:` plus their base64. The rules and their codes:
  `price-not-positive`, `qty-not-positive`, `timestamp-too-old` (before `TICKS_MIN_TS`, default
  `2009-01-03T00:00:00Z`, so old replay datasets pass) and `timestamp-too-far-ahead` (more than `TICKS_MAX_AHEAD`,
  default `24h`, after the wall clock); a message that does not decode has the code `invalid-tick`. A DLQ publish that
  fails is retried and the batch is not committed until it works. Counters:
  `tickwriter_dlq_messages_total{code}` and `tickwriter_dlq_publish_failures_total`. Replaying the DLQ is out of scope.
- **`/healthz`** is 200 when Kafka answers a ping (cached for 5 s) and 503 otherwise, with no cause in
  the body. **`/metrics`**: `tickwriter_consumed_total`, `tickwriter_rejected_total`,
  `tickwriter_batch_failures_total`, `tickwriter_committed_total`, `tickwriter_committed_batches_total`,
  `tickwriter_last_commit_timestamp_seconds` and `tickwriter_consumer_lag{partition}` (refreshed every
  10 s over its own admin connection).

Integration tests (the dev stack must be up, `make up` in `deploy/`):

```bash
make test-integration    # a crash before the handler returns, a rebalance, a SIGTERM during a batch
```


### Limits and contract notes for E3.3, E3.4 and E3.5

- **The harness is the batcher** (E3.3). It polls until it has `TICKS_BATCH_SIZE` records (5,000) or
  `TICKS_FLUSH_INTERVAL` (200 ms) has passed since the first record of the batch, whichever comes
  first; the clock of that wait is injected, so the tests use a fake one. The first record of an empty
  topic starts no timer. The whole batch is one `Handle` call and one commit. A handler must not buffer
  rows across calls (that would commit an offset for a row still in memory). A rebalance waits at most
  one linger.
- **Handlers run in order and all run again on any failure**, so a Redis outage (E3.4) blocks the
  inserts (E3.3) and re-inserts the same batch on every retry. It is idempotent but wasteful; decide
  in E3.4 whether its failure may block the commit.
- **A permanent handler error blocks every partition.** There is no typed "permanent" error yet:
  E3.3 must turn a row the database refuses into a `Rejecter` call, not return it. `/healthz` goes 503
  when a batch has been failing for 2 minutes, so the orchestrator sees the stall.
- **The rejecter runs before the handlers.** If a shutdown abandons the batch, the same messages are
  rejected again after the restart: E3.5's DLQ must be keyed by (topic, partition, offset).
- **A commit that fails three times ends `run`** (exit 1); the batch comes again after the restart.
  A generation error after a very long stall is therefore a restart, not a drop-and-continue.
- Decoding follows Go's `encoding/json`: field names match case-insensitively and a repeated key is
  last-wins, where the schema would refuse both. `1.0` for an integer field is refused, where the
  schema accepts it. None of this can store a wrong value.

## The inserter (E3.3): `internal/write`

- `Handle` writes a batch with one statement,
  `INSERT … SELECT FROM unnest(arrays) ON CONFLICT (symbol, ts, seq) DO NOTHING`: all of the batch or
  none of it, and a tick that is already stored is skipped. So a redelivered batch, an overlapping
  batch, or a duplicate inside one batch changes nothing (tests: the same 10,000 ticks twice,
  overlapping ranges, a duplicate in one batch). A row the table refuses (the decoder already refuses
  every such row) fails the whole batch and stores nothing.
- **Bar refresh.** After a write the inserter notes the range. `RefreshLoop` (every 5 s) calls
  `CALL refresh_bars(from, to)` once for the whole noted range, never per row, with `to` = the last
  tick: the open minute, 5-minute bucket and day stay real-time. It **never refreshes past the last
  tick, not even after a pause or at the end of a dataset**: a refresh into the future moves the view's
  watermark ahead, and the ticks that arrive when the stream resumes would then be invisible
  (`TestTicksAfterAPauseAreVisibleInTheBars`; an idle "finalize" refresh was built first and removed
  after the review showed this). The last buckets stay computed on the fly, which is correct and a
  little more work per read. An older range written later is covered because the range starts at its
  earliest tick, and a write that lands while a refresh runs gets its own refresh. A failed refresh is
  retried every pass and never affects the commit; the views lag by design. One more refresh runs at
  shutdown.
- **Metrics:** `tickwriter_rows_inserted_total`, `tickwriter_rows_duplicate_total`,
  `tickwriter_flush_duration_seconds`, `tickwriter_bar_refreshes_total`,
  `tickwriter_bar_refresh_errors_total`.
- Tests: `make test` (the database tests start a throwaway TimescaleDB, so Docker must be running) and
  `go test -tags integration -run TestEndToEndFromKafka ./internal/write/` (20,000 ticks through the
  dev stack's Kafka into a throwaway database).

### Known limits of the inserter (E3.3)

- **A crash can lose the note of a range to refresh.** The range is noted in memory after the rows are
  durable and their offsets committed. If the process is killed before the next refresh, nothing is
  redelivered, so a range *older than the views' watermark* stays invisible in the views until
  someone runs `CALL refresh_bars(from_ts, to_ts)` over it by hand (as the table owner). Ranges at the
  live edge need nothing: they are real-time. Closing this needs a persisted dirty range or a scan
  of recent rows on start; not built.
- **A refresh that always fails** (for example the `bars_1d` volume overflow above) is retried every 5
  s forever, with no backoff, and only the log and `tickwriter_bar_refresh_errors_total` show it;
  `/healthz` does not.
- **The linger adds up to 200 ms** (`TICKS_FLUSH_INTERVAL`) before any handler sees a batch smaller
  than 5,000 records, E3.4's latest-price update included.
- A batch is the same `[]Tick` for every handler: a handler must not change or keep it. Order holds
  within a partition only, so E3.4 must take the latest tick per symbol by the largest `(ts, seq)`, not
  the last element, and its write must be conditional (newer only), or a redelivery or an older replay
  moves the price back.
- If the poll fails with an error that is not the shutdown, the records collected for that batch are
  dropped and `run` ends (exit 1); nothing was committed, so they come again after the restart.

