# market-data/market-data-api/: instruments, prices, bars, watchlists

A .NET read API: instrument search and detail, latest prices from Redis, 1-minute, 5-minute and 1-day bars from TimescaleDB aggregates, and per-user watchlists. Epic E4, Layers 1 and 2, plus E9.5 (Extended). Since E17.4 it also owns the admin write that disables and enables an instrument, and publishes the change to Kafka. The root [AGENTS.md](../../AGENTS.md), the [constitution](../../docs/CONSTITUTION.md) and the [.NET conventions](../../docs/agent/conventions/dotnet.md) (vertical slices) apply.

## Goal
Fast, correct reads: p95 under 100 ms for search on the seeded data, honest bars (the open bar is marked `final=false`), and partial answers instead of whole-call failures.

## Strategy
- **Vertical slices:** Features/Instruments/Search, Features/Instruments/GetDetail, Features/Instruments/ChangeStatus (E17.4), Features/Prices/GetLatest, Features/Bars/GetBars, Features/Watchlists/{Create,Get,Update,Delete}. Later Features/Insights/GetForecast (E9.5).
- **Reads from what others own, through contracts only.** The bar views and the latest-price keys are read models that tick-writer publishes ([ADR-008](../../docs/agent/decisions/ADR-008-published-read-models.md)). This service reads them read-only, never the raw ticks table, and owns only instruments (seeded from E2a.7) and watchlists.
- **Cursor pagination everywhere,** in the shape from `contracts/`. Bars use the bar start as the cursor, with a limit of up to 1000.
- **Per-symbol results (E4.3):** an unknown symbol is reported in the response, not raised as an error for the whole call.
- **Graceful degradation (E9.5, Extended):** a 300 ms timeout and a circuit breaker on ML, returning `available=false`.

## Work packages
| WP | Title | Needs |
|---|---|---|
| E4.1 | Instrument search | E0.5, E2a.7, E3.1 |
| E4.2 | Instrument detail | E4.1, E3.4 |
| E4.3 | Latest prices | E3.4 |
| E4.4 ★ | Bars endpoint | E3.1 |
| E4.5 | Watchlists | E1.4 |
| E9.5 ★ | ML graceful degradation (Extended) | E9.4, E4.2 |
| E17.4 | Instrument disable and enable: `POST /admin/instruments/{symbol}/disable\|enable`, permission `instruments:manage`, event on `instrument-status` ([spec](../../docs/wp/E17.4.md)) | E4.2, E4.5, E17.1, E17.3 |

Details: [build roadmap, E4](../../docs/roadmap/build-roadmap.md#e4-market-data-api).

## Folder rules
- No writes to TimescaleDB or to the latest-price keys. (The `instruments` table is this service's own, in the `marketdata` database, so the admin status change is not a write to TimescaleDB.)
- The admin endpoints check `perms` for `instruments:manage` themselves, never a role ([ADR-016](../../docs/agent/decisions/ADR-016-roles-mapped-to-permissions.md)). The Kafka event is sent by the relay after the commit, never inside the request.
- Watchlists use the user id from the token, never from the request body.
- Bars SQL lives in the slice, using EF Core raw SQL against the aggregates. No repository.

## Gate
`make test`: `dotnet test` (Testcontainers Timescale and Redis). A stub today.

## Pitfalls
- Day change computed across the wrong day boundary (UTC is the rule).
- Mixing raw ticks into bar queries: always read from the aggregates.
- Fuzzy search without an index blows the p95 target. Measure it on the seeded data.
