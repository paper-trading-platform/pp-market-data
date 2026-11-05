# market-data/tick-writer/: ticks into TimescaleDB and Redis

A Go consumer of `ticks` that batch-inserts into a TimescaleDB hypertable (with bars as continuous aggregates) and keeps the latest price per symbol in Redis. It owns the ticks schema and its migrations. Epic E3, Layer 1. The root [AGENTS.md](../../AGENTS.md), the [constitution](../../docs/CONSTITUTION.md) and the [Go conventions](../../docs/agent/conventions/go.md) apply.

## Goal
Every tick is stored exactly once, even with redelivery, crashes and rebalances. The latest price is never older than what was already shown.

## Strategy
- **Schema first (E3.1),** verified on a real TimescaleDB: unique `(symbol, ts, seq)`, a 1-minute continuous aggregate, 5-minute and 1-day rollups, compression after 7 days, retention at 90 days.
- **Commit after write (E3.2).** Manual offset commits only after the batch is durable. Cooperative rebalancing. Shutdown flushes pending work.
- **Idempotent writes (E3.3).** `ON CONFLICT DO NOTHING`; a redelivered batch leaves the row count unchanged.
- **Monotonic cache (E3.4).** Redis is updated only when the tick is newer by `(ts, seq)` (an atomic compare-and-set, for example a small Lua script), with pipelined writes.
- **The integration test is the proof (E3.6):** kill the writer midway, restart it, and the count equals N with no duplicates.

## Planned layout
`cmd/tick-writer`, then `internal/{consume, write, latest, quality, platform}`, and `migrations/`.

## Work packages
| WP | Title | Needs |
|---|---|---|
| E3.1 ★ | Timescale schema | E0.4 |
| E3.2 | Consumer harness | E0.3, E0.4 |
| E3.3 ★ | Batched inserter | E3.1, E3.2 |
| E3.4 | Latest-price updater | E3.2 |
| E3.5 | Data-quality rules | E3.2 |
| E3.6 ★ | Replay integration test | E2.3, E3.3, E3.4 |

Details: [build roadmap, E3](../../docs/roadmap/build-roadmap.md#e3-tick-pipeline).

## Folder rules
- This service publishes two read models that other services read: the bar views (market-data-api) and the latest-price Redis keys (market-data-api, ledger). Their shape is defined in `contracts/`, and changing it is a contract WP ([ADR-008](../../docs/agent/decisions/ADR-008-published-read-models.md)). Everything else here is private.
- Migrations are re-runnable, and tested on a real database.
- Flush at 5,000 rows or 200 ms, whichever comes first, using the injected clock.

## Gate
`make test`: `go test -race ./...` (the integration tests need Docker). A stub today.

## Pitfalls
- Committing offsets before the insert commits loses ticks on a crash.
- A unique index on a hypertable must include the time column.
- Continuous aggregates lag by design: the open bar is not final (E4.4 relies on this).
- "Newer" means compared by `(ts, seq)`, not by arrival order.
