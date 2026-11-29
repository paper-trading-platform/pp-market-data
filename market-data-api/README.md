# market-data-api

A .NET read API for the platform's market data. This WP (E4.1) delivers instrument search; prices, bars and watchlists come with E4.2 to E4.5.

## Run
Environment (nothing is read from files, nothing is logged):

| Variable | Used by | Meaning |
|---|---|---|
| `MARKETDATA_DB_CONNECTION` | `migrate`, the API | an Npgsql connection string for the `marketdata` database (dev stack: `Host=localhost;Port=5435;Database=...;Username=...;Password=...`) |
| `INSTRUMENTS_SEED_PATH` | `migrate` | path of an `instruments.json` ([format](../../contracts/instruments/FORMAT.md)) |
| `MARKETDATA_TICKS_CONNECTION` | the API | an Npgsql connection string for the `ticks` database **as the read-only role `marketdata_reader`** (it can select from the three bar views and from nothing else) |
| `VALKEY_ADDR` (`VALKEY_PASSWORD`) | the API | one `host:port` of the Valkey that holds `price:latest:<SYMBOL>` (the replay clock); the password is optional |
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

## Bars (`GET /instruments/{symbol}/bars`)
`interval` (`1m`, `5m`, `1d`, required), `from`, `to` (RFC 3339 with a zone), `limit` (1 to 1000, default 500), `cursor`. Reads only the views `bars_1m`, `bars_5m` and `bars_1d`, as `marketdata_reader`, never the raw ticks. Always oldest first. With `from` the page goes forward from it; without, it is the newest `limit` bars before `to`. `to` defaults to the bucket after the one that holds the symbol's replay clock (the `tsUs` of `price:latest:<SYMBOL>`, ADR-017), so the newest, possibly open, bar is the last one. `final` is true when the bucket ends at or before the clock, and for every bar when the symbol has no clock. `prevCursor` and `nextCursor` are base64url JSON (`b` bar start, `d` direction, `i` interval, `s` symbol), bound to the symbol and the interval; garbage gives a 400. `nextCursor` never points past the open bar. An unknown symbol is a 404; a known one with no ticks is an empty page. If Valkey cannot be read the answer is a 500 problem (the contract has no 503), never "no clock, so everything is final".

The tests build the `ticks` database from `../tick-writer/migrations` (read-only use of that folder, applied in order, as the dev stack's migrate run does) and start a real Valkey 8.0.2 from Testcontainers.

## Latest prices (`GET /prices/latest?symbols=A,B,C`)
1 to 50 comma-separated symbols (`^[A-Z0-9]{2,20}$` each; a parameter given twice, an empty entry or a space is a 400). One pipelined `HMGET` per distinct symbol on `price:latest:<SYMBOL>` in Valkey, read-only (ADR-008). `prices` has the symbols that have a tick, in request order, with `price` as the string tick-writer wrote (never parsed into a number), `tsUs`, `seq` and `asOf` (`tsUs` as RFC 3339 UTC, with six digits of microseconds when there are any). `unknown` lists the rest: a symbol with no key, or a hash that is not a price. A Valkey failure is a 500 problem, never "everything is unknown".

## Instrument detail (`GET /instruments/{symbol}`)
The instrument, plus `latestPrice` and `asOf` from `price:latest:<SYMBOL>` and the day change: the latest price minus the first price of the UTC day that holds the latest tick's time (the replay clock, not the wall clock), which is `open` of that day's bar in `bars_1d`. `dayChange` is a signed 8-decimal string (integer subtraction, never `-0.00000000`); `dayChangeBps` is `change * 10000 / open` in `Int128`, truncated toward zero (-6.94 is -6). `latestPrice`, `asOf`, `dayChange` and `dayChangeBps` are `null` when the symbol has no usable latest price, and the change fields are `null` when it has no bar that day. 404 for an unknown symbol, 400 for one that is not shaped like a symbol, 500 when Valkey cannot be read.

## Test
```bash
make test    # real TimescaleDB 2.17.2 from Testcontainers (Docker must be running); the perf test is excluded
make perf    # 1,000 searches over 500 instruments, prints p50, p95 and max (the target: p95 under 100 ms)
make lint
```
The contract test reads `contracts/openapi/market-data.yaml` from the umbrella checkout (this repo is cloned inside it) and validates real responses against its schemas.

## Image
`docker build -t pp/market-data-api:dev .` (multi-stage, runs as uid 1654, `HEALTHCHECK` asks the app's own `/healthz`).

## Watchlists and the token check (E4.5)
`GET/POST /watchlists` and `GET/PUT/DELETE /watchlists/{id}` (contract: `contracts/openapi/market-data.yaml`). Through the gateway they are under `/api/market`. Everything else of this service stays public; only these five need a token.

- **Who is the caller:** the `Authorization: Bearer <token>` header, checked here again even though the gateway has checked it (it forwards the header unchanged). RS256 only; issuer `pptrade-auth`; audience `pptrade`; `exp` required; 30 s of clock skew; `sub` a non-empty GUID is the user id. The key is chosen only by the token's `kid` from auth's published key set (`AUTH_JWKS_URL`, default `http://auth:8080/.well-known/jwks.json`, cached 300 s, looked at again for an unknown `kid` at most every 30 s, a 5 s fetch timeout, keys under 2048 bits or not RSA ignored). If the key set cannot be had for a while, **every token is refused** (a 401, never a 500). Anything wrong with a token is one plain 401 (`WWW-Authenticate: Bearer`, problem type `unauthorized`) that does not say why. No token, key, user id or address is logged. Watchlists need only a valid token, no permission.
- **Settings:** `AUTH_JWKS_URL`, `AUTH_JWKS_CACHE_SECONDS` (300), `AUTH_JWKS_MIN_REFRESH_SECONDS` (30), `PUBLIC_BASE_PATH` (`/api/market`, used for the `Location` header of a created list).
- **Rules:** at most 10 lists per user (the 11th is a 422 `limit-reached`; the count is taken under a per-user advisory lock, so parallel creates cannot pass 10); a name of 1 to 64 characters (trimmed); at most 50 symbols, no duplicates, each an instrument of this service (the 400 names the unknown ones); the order of the symbols is kept; a body is at most 16 KB and may hold only `name` and `symbols` (a `userId` in the body is a 400). **Another user's list and an unknown id are the same 404.** A replace takes a row lock, so parallel replaces leave one whole version.
- **Tables:** `watchlists` (id, user_id, name, created_at, updated_at; the user id is only a value from the token) and `watchlist_symbols` (watchlist_id, position, symbol referencing `instruments`, cascade on delete). One migration, `Watchlists`.
- **Known limits:** no rate limit of its own (the gateway's route is `authenticated`; abuse limits come with E12); the instrument seed only inserts and updates (it never deletes), and the foreign key would refuse removing an instrument that a list holds.
- **Tests:** `make test` needs Docker (Testcontainers: Timescale and Valkey). On a machine without .NET 10 run `dotnet test` in the `mcr.microsoft.com/dotnet/sdk:10.0` image with `--network host`, the Docker socket mounted and `TESTCONTAINERS_RYUK_DISABLED=true`.
