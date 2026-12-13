# market-data/ingestion

Go service that replays tick files into Kafka.

Scope, strategy, work packages and the gate are in [AGENTS.md](AGENTS.md). Project-wide rules: [constitution](../../docs/CONSTITUTION.md).

## What it does

Reads a tick dataset (the E0.2 format) from a folder or S3, merges its symbols in time order, paces the ticks at 1x to 100x, validates them, and publishes them to Kafka (`ticks`, with bad ones going to `ticks.dlq`). An HTTP API starts, pauses, resumes, stops and speeds the replay.

## The tick file reader (E2.1)

`internal/reader` streams a dataset in the E0.2 format ([FORMAT.md](../../contracts/ticks/FORMAT.md)) from a folder or from S3 (SeaweedFS), and merges its symbols into one stream ordered by `(ts_us, symbol, seq)`. It holds one row per symbol, so memory does not grow with the dataset (a test streams more than 1 GiB with a heap growth of under 1 MiB).

```go
src := reader.NewFSSource("data/datasets")                    // or reader.NewS3Source(reader.S3Config{...})
ds, err := reader.OpenDataset(ctx, src, "binance-2025-11_2026-10")
s, err := ds.Stream(ctx)
defer s.Close()
for {
    tick, err := s.Next(ctx)
    var rowErr *reader.RowError
    switch {
    case errors.Is(err, io.EOF):      // done
    case errors.As(err, &rowErr):     // a bad row: skipped, carry on (E2.4 sends it to the DLQ)
    case err != nil:                  // the stream cannot go on (checksum, unreadable file, ctx)
    default:                          // use tick: prices and quantities are int64 at scale 8
    }
}
```

What it checks, and when:

| Where | What | Error |
|---|---|---|
| `OpenDataset` | manifest fields (version 1, scales 8, symbols, paths, dates), every listed file exists, no unlisted `*.csv.gz` | wraps `ErrInvalidDataset` |
| each row | header, 6 fields, symbol, `ts_us` in the file's UTC day and not going back, `seq` continuing, price and qty positive with exactly 8 decimals, side | `*RowError` (`<file>:<line>: <reason>`); the row is skipped, `seq` is still counted so one bad row is one error |
| end of each file | SHA-256 of the compressed bytes, row count against the manifest | `*ChecksumError`, `*FileError`; they end the stream and every later `Next` returns the same error |

A file is read once, so its checksum is known only at its end: **the rows of a file are returned before a checksum mismatch is reported**, and a consumer that must not act on unverified data has to verify the dataset first (`dataset-prep validate`).

## Run

```bash
make test             # go test -race -short ./...  (the gate)
make lint             # gofmt, go vet, golangci-lint (pinned, run with `go run`)
make test-memory      # streams a dataset of more than 1 GiB, about a minute
make bench            # the load mode's throughput check, no Kafka (E13.1)
make test-integration # the sample read back from the dev stack's SeaweedFS (needs the stack and the S3 keys)
```

## The replay and its control API (E2.2 to E2.5)

`internal/replay` paces ticks against an injected clock (anchor-based, no drift; pause, resume and speed changes take effect at once). `internal/publish` encodes Tick v1 events and publishes them (idempotent, acks=all, key = symbol, a bounded queue that blocks when full), and sorts bad data to the DLQ. `internal/control` is the state machine and the HTTP API of `contracts/openapi/admin-replay.yaml`; `cmd/ingestion` wires it.

States: `idle` → `running` ⇄ `paused` → `stopped`; `stopped` → `running` starts again from the beginning of the dataset. Start is allowed from `idle` and `stopped`, speed only while `running` or `paused`; anything else is 409 (`urn:pptrade:problem:illegal-transition`). An unknown dataset is 404, a speed outside 1 to 100 (or a body that is not valid) is 400. When the dataset ends the state is `stopped`.

```bash
# $TOKEN is an access token of an admin (the `replay:control` permission), for example the accessToken of POST /api/auth/login
curl -s -H "Authorization: Bearer $TOKEN" localhost:8081/status
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8081/start -d '{"datasetId":"binance-2025-11-2026-10","speed":20}'
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8081/pause
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8081/resume
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8081/speed -d '{"speed":100}'
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8081/stop
```

### Who may call it (E2.7)

Every route of the control API, `GET /status` included, needs an access token with the permission `replay:control` (ADR-016), checked **in this service** even though the gateway (E12.2) has checked it too and forwards the `Authorization` header unchanged. `/healthz` and `/metrics` (the ops port) stay open. `REPLAY_AUTOSTART_DATASET` starts a replay at boot, not over HTTP, so it is not affected. The API still listens on `127.0.0.1:8081` by default and its port should not be published.

- **The token:** `Authorization: Bearer <token>`, one header, the scheme in any case, never a query parameter. RS256 only (`none`, HS256 and every other algorithm are refused); the key is chosen only by the token's `kid` from auth's published key set; issuer `pptrade-auth`; audience `pptrade`; `exp` required; `nbf` and `iat` respected; 30 s of clock skew; `sub` a non-empty UUID; a token longer than 8192 bytes is refused unread. The same rules as market-data-api (E4.5).
- **The permission:** `perms` must contain `replay:control` as a whole string: no prefix match, no case folding, no role names.
- **The answers:** no token, or any bad one, is a **401** with `WWW-Authenticate: Bearer` and the problem `urn:pptrade:problem:unauthorized`, with one fixed body that does not say why. A good token without the permission is a **403** (`urn:pptrade:problem:forbidden`). Both are `application/problem+json`.
- **The key set:** fetched on first use from `AUTH_JWKS_URL`, kept `AUTH_JWKS_CACHE_SECONDS`, looked at again for an unknown `kid` at most every `AUTH_JWKS_MIN_REFRESH_SECONDS` (so random `kid`s cannot make this service hammer auth), a 5 s fetch timeout, at most 10 keys, a document of at most 64 KiB; keys that are not RSA signing keys or are under 2048 bits are ignored. If auth cannot be reached the keys already held serve for one more cache lifetime at most; after that **every token is refused with a 401, never a 500**, and the service keeps running and replaying. It picks the keys up again by itself when auth is back.
- **Logs:** a refused call logs one info line with its reason class (`missing`, `invalid` or `forbidden`), the method and the path. No token, key, user id or address is logged; a failed key set fetch logs the error type only.
- **Callers (checked 2026-12-13):** through the gateway, with an admin token: the dashboard's e2e (`web/dashboard/e2e/lib.mjs`, `ensureReplay`), `tools/e2e-smoke` (`StartReplay`) and `deploy/compose/checks/app.sh` (the `/api/admin/replay/*` calls). **Without a token, so refused now:** `deploy/compose/checks/app.sh` line 85 (`wget` of `/status` inside the container, its failure is swallowed so a check is skipped silently), the `wget` recipe in `deploy/compose/README.md`, and the e2e test of `market-data/tick-writer/tests/replay` (`/status`, `/start`; it also sets no `AUTH_JWKS_URL`). Each is outside this folder and needs its own change.

### Environment

| Variable | Default | Meaning |
|---|---|---|
| `CONTROL_LISTEN_ADDR` | `127.0.0.1:8081` | where the control API listens |
| `AUTH_JWKS_URL` | `http://auth:8080/.well-known/jwks.json` | auth's published keys (the compose network name; no variable is needed there) |
| `AUTH_JWKS_CACHE_SECONDS`, `AUTH_JWKS_MIN_REFRESH_SECONDS` | `300`, `30` | how long the keys are used, and the least time between two fetches. A value that is not a whole number of seconds, 1 or more, stops the service at start |
| `DATASETS_DIR` | | a folder whose sub-folders are datasets (the dataset id is the folder name) |
| `DATASETS_S3_BUCKET`, `DATASETS_S3_ENDPOINT`, `DATASETS_S3_PREFIX`, `DATASETS_S3_USE_SSL` | | datasets in an S3 bucket instead (SeaweedFS, path-style); set exactly one of `DATASETS_DIR` and `DATASETS_S3_BUCKET` |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | | required with a bucket; never logged |
| `REPLAY_AUTOSTART_DATASET`, `REPLAY_AUTOSTART_SPEED` | none, `1` | start this dataset at boot, so Layer 1 runs without a gateway. If it cannot start, the service does not come up |
| `KAFKA_BROKERS` | `localhost:29092` | comma-separated brokers |
| `KAFKA_TOPIC_TICKS`, `KAFKA_TOPIC_DLQ` | `ticks`, `ticks.dlq` | the topics (created beforehand: the broker does not auto-create) |
| `LOAD_MULTIPLIER` | `1` (off) | the load mode (E13.1, below): a whole number from 1 to 1000; anything else stops the service at start |
| `PRODUCER_QUEUE_SIZE` | `10000` | records in flight before `Publish` blocks |
| `PRODUCER_DELIVERY_TIMEOUT` | `60s` | how long a record is retried before the replay fails |

The configuration is checked at start and every problem is reported at once.

A replay of a dataset **older than one already replayed** does not move the latest price: `price:latest:<SYMBOL>` only moves forward (ADR-008, ADR-017), so the dashboard shows no live movement for it. Reset with `make -C deploy nuke`, or replay datasets in time order.

Stopping a replay (or shutting the service down) cancels it, flushes what was queued to Kafka (up to 10 seconds) and closes the producers.

## Health, metrics and the image (E2.6)

`METRICS_LISTEN_ADDR` (default `0.0.0.0:9101`) serves two routes, with no authentication and nothing secret in them:

- `GET /healthz`: `200` when the process is up **and Kafka answers** (a cached metadata ping, at most one every 5 s, 3 s timeout), `503` when it does not. The JSON body says which (`{"status":"ok","kafka":{"reachable":true},"replay":{"state":"running","datasetId":"..."}}`); the replay state is shown but does not change the status (an idle service is healthy).
- `GET /metrics` (Prometheus text): `ingestion_ticks_published_total` (acknowledged by Kafka), `ingestion_ticks_dlq_total{reason}`, `ingestion_producer_queue_depth` (in flight), `ingestion_replay_position_ts_us` (absent before the first tick), `ingestion_replay_state{state}` (1 for the current state), `ingestion_replay_speed`, and `ingestion_synthetic_ticks_total` (the load mode's copies; 0 when it is off). The counters add up over every replay since the process started and never go down. **Ticks per second** is a query: `rate(ingestion_ticks_published_total[1m])`.

The image (`Dockerfile`, multi-stage, static binary, Alpine, user `10001`, no secrets) is built from this folder, with the first line from the umbrella root if you prefer `make`:

```bash
docker build -t pp/ingestion:dev market-data/ingestion
docker run --rm --entrypoint id pp/ingestion:dev        # uid=10001(app), not 0
```

The image sets `CONTROL_LISTEN_ADDR=0.0.0.0:8081` and `METRICS_LISTEN_ADDR=0.0.0.0:9101` (inside a container the APIs must listen on every interface; the control API needs an admin token (E2.7), and its port should still be published to the internal network only). Its `HEALTHCHECK` runs `ingestion healthcheck`, which asks `/healthz` and exits 0 or 1 (the image has no `curl`). Run it against the dev stack (E0.4), on the compose network (`docker network ls` shows its name; for the project directory `compose` it is `compose_default`), with the stack's `kafka:9092`:

```bash
docker run --rm --name ingestion --network compose_default   -e KAFKA_BROKERS=kafka:9092 -e DATASETS_DIR=/datasets -v "$PWD/data/datasets:/datasets:ro"   -p 127.0.0.1:9101:9101 pp/ingestion:dev
curl -s localhost:9101/healthz          # 200
docker inspect --format '{{.State.Health.Status}}' ingestion      # healthy, after a few seconds
```

E0.15 wires this image into the compose app profile (the `ticks` topic and `ticks.dlq` already exist there; `DATASETS_DIR` is the mounted datasets folder, and `REPLAY_AUTOSTART_DATASET` starts a replay at boot).

## Load mode: symbol multiplication (E13.1)

For the capacity test (E13.5) one dataset is not enough, so with `LOAD_MULTIPLIER=N` (2 to 1000) every valid tick the scheduler emits is published as itself **plus N − 1 copies**, at the same moment. The copies take no part in pacing: the clock, pause and speed work on the original ticks only, so the achievable rate is about N × the original ticks per second at the chosen speed (up to 100x), limited by the producer and the broker.

| | Original | Copy k (1 to N − 1) |
|---|---|---|
| `symbol` | unchanged | the original + `X` + k as 3 digits: `BTCUSDT` gives `BTCUSDTX001` to `BTCUSDTX999` |
| `seq`, `tsUs`, `price`, `qty`, `side` | as read | the same (ingestion never renumbers; `seq` is per symbol, and a copy symbol has its own sequence) |
| `datasetId` | unchanged | the original + **`.synthetic`** |
| event id | `EventID(datasetId, symbol, seq)` | the same function with the copy's own values: deterministic, distinct from every other |
| Kafka key | the symbol | the copy's symbol |

**Output of the load mode is synthetic.** The copy symbols are not in the instrument seed, and the `.synthetic` dataset id is the marker downstream (the tick schema is closed, so there is no field for it). Do not point a load run at a stack whose data you want to keep: tick-writer, the price caches and the ledger will see up to 1000 symbols that do not exist. What they do with them is E13.5's finding.

- **Symbols that do not fit:** a symbol plus the 4 characters must stay within the contract's 20, so a dataset with a symbol of more than 16 letters does not start under a multiplier above 1. The start (`POST /start` answers 400 with `datasetId` in `errors`; `REPLAY_AUTOSTART_DATASET` stops the service) names the symbol, and nothing is published. The pipeline checks again for every symbol it meets, so an invalid copy is never published.
- **Symbols that would collide:** a real symbol shaped like a copy of another real one (`AB` and `ABX001`) would share its Kafka key and symbol with that copy, two `seq` streams in one. The start is refused the same way when the multiplier would make such a copy (here: any multiplier above 1; for `ABX005`, from 6).
- **Visible:** the service logs `load mode on` (a warning, with the multiplier and "output is synthetic") once at start, and `ingestion_synthetic_ticks_total` counts the copies handed to the producer (the originals are not in it). `ingestion_ticks_published_total` and the producer queue depth count originals and copies together, so `rate(ingestion_ticks_published_total[1m])` is the total rate. `/healthz` is unchanged.
- **Back-pressure:** 1000 copies of one tick fill the producer's bounded queue at once; `Publish` blocks until Kafka acknowledges, as it does without the load mode (E2.3). A full queue is back-pressure working, not an error.
- **Validation:** the copies are not sent through the validator again (they differ from a valid original only in a symbol checked to fit), and the encoder still refuses any tick the schema would refuse.
- **Where it is wired:** inside the publish pipeline (`internal/publish/loadmode.go`, `Pipeline.Emit`), so a replay started over HTTP and the autostart both get it; `Producer.PublishAs` encodes a copy under the synthetic dataset id.

Throughput check, no Kafka (the multiplication, validation by the encoder, JSON, the event id and the producer's queue, into a sink that acknowledges at once; fails below 100,000 ticks per second):

```bash
make bench             # go test -run '^$' -bench LoadMode -benchtime 3s ./internal/publish/   (not with -race)
```
