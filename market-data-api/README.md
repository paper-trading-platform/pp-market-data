# market-data-api

A .NET read API for the platform's market data. This WP (E4.1) delivers instrument search; prices, bars and watchlists come with E4.2 to E4.5.

## Run
Environment (nothing is read from files, nothing is logged):

| Variable | Used by | Meaning |
|---|---|---|
| `MARKETDATA_DB_CONNECTION` | `migrate`, the API | an Npgsql connection string for the `marketdata` database (dev stack: `Host=localhost;Port=5435;Database=...;Username=...;Password=...`) |
| `INSTRUMENTS_SEED_PATH` | `migrate` | path of an `instruments.json` ([format](../../contracts/instruments/FORMAT.md)) |
| `ASPNETCORE_URLS` | the API | listen address; the image sets `http://+:8080` |

```bash
# once, and after every change of the seed file: applies the migrations, then loads the seed (an upsert)
dotnet run --project src/MarketData.Api -- migrate
# the API
dotnet run --project src/MarketData.Api
curl 'http://localhost:5000/instruments?q=btc&limit=10'
```
`migrate` is a separate command on purpose: API instances never change the schema, so several of them can start at once. Run it as a one-shot job before them. Exit codes: 0 done, 1 failed (an invalid seed file fails fast and changes nothing), 2 missing configuration.

Seed reload policy: an upsert. A changed row is updated, an unchanged one is not touched, and a symbol that is no longer in the file stays in the table (deleting it would orphan the watchlists and orders that refer to it).

## Search (`GET /instruments`)
`q` (1 to 40 characters, optional), `cursor`, `limit` (1 to 100, default 50), as in `contracts/openapi/market-data.yaml`. Order: exact symbol, symbol prefix, name prefix, then similarity (a typo such as `BTCUDST` finds `BTCUSDT`), and inside each group by symbol. A cursor belongs to the search it came from: another `q` gives a 400. Case is ignored. `%`, `_` and `\` typed by a user are plain characters. Errors are `application/problem+json` with `type` `urn:pptrade:problem:validation`. `synthetic` is stored but not exposed (it is not in the contract).

Indexes (migration `Initial`): trigram GIN indexes on `symbol` and on `lower(name)` for prefix and similarity search, and a btree `text_pattern_ops` index on `symbol` for one- and two-letter prefixes (a trigram index cannot help with fewer than 3 characters).

## Test
```bash
make test    # real TimescaleDB 2.17.2 from Testcontainers (Docker must be running); the perf test is excluded
make perf    # 1,000 searches over 500 instruments, prints p50, p95 and max (the target: p95 under 100 ms)
make lint
```
The contract test reads `contracts/openapi/market-data.yaml` from the umbrella checkout (this repo is cloned inside it) and validates real responses against its schemas.

## Image
`docker build -t pp/market-data-api:dev .` (multi-stage, runs as uid 1654, `HEALTHCHECK` asks the app's own `/healthz`).
