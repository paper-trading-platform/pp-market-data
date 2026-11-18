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
make test-integration # the sample read back from the dev stack's SeaweedFS (needs the stack and the S3 keys)
```

## The replay and its control API (E2.2 to E2.5)

`internal/replay` paces ticks against an injected clock (anchor-based, no drift; pause, resume and speed changes take effect at once). `internal/publish` encodes Tick v1 events and publishes them (idempotent, acks=all, key = symbol, a bounded queue that blocks when full), and sorts bad data to the DLQ. `internal/control` is the state machine and the HTTP API of `contracts/openapi/admin-replay.yaml`; `cmd/ingestion` wires it.

States: `idle` → `running` ⇄ `paused` → `stopped`; `stopped` → `running` starts again from the beginning of the dataset. Start is allowed from `idle` and `stopped`, speed only while `running` or `paused`; anything else is 409 (`urn:pptrade:problem:illegal-transition`). An unknown dataset is 404, a speed outside 1 to 100 (or a body that is not valid) is 400. When the dataset ends the state is `stopped`.

```bash
curl -s localhost:8081/status
curl -s -X POST localhost:8081/start -d '{"datasetId":"binance-2025-11-2026-10","speed":20}'
curl -s -X POST localhost:8081/pause
curl -s -X POST localhost:8081/resume
curl -s -X POST localhost:8081/speed -d '{"speed":100}'
curl -s -X POST localhost:8081/stop
```

**There is no authentication on these routes in Layer 1.** The API listens on `127.0.0.1:8081` by default and is meant for the internal network only; do not publish its port. WP **E2.7 (Layer 2)** adds the JWT check and the `replay:control` permission in this service (ADR-016, defence in depth), and the gateway (E12.2) adds its own.

### Environment

| Variable | Default | Meaning |
|---|---|---|
| `CONTROL_LISTEN_ADDR` | `127.0.0.1:8081` | where the control API listens |
| `DATASETS_DIR` | | a folder whose sub-folders are datasets (the dataset id is the folder name) |
| `DATASETS_S3_BUCKET`, `DATASETS_S3_ENDPOINT`, `DATASETS_S3_PREFIX`, `DATASETS_S3_USE_SSL` | | datasets in an S3 bucket instead (SeaweedFS, path-style); set exactly one of `DATASETS_DIR` and `DATASETS_S3_BUCKET` |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | | required with a bucket; never logged |
| `REPLAY_AUTOSTART_DATASET`, `REPLAY_AUTOSTART_SPEED` | none, `1` | start this dataset at boot, so Layer 1 runs without a gateway. If it cannot start, the service does not come up |
| `KAFKA_BROKERS` | `localhost:29092` | comma-separated brokers |
| `KAFKA_TOPIC_TICKS`, `KAFKA_TOPIC_DLQ` | `ticks`, `ticks.dlq` | the topics (created beforehand: the broker does not auto-create) |
| `PRODUCER_QUEUE_SIZE` | `10000` | records in flight before `Publish` blocks |
| `PRODUCER_DELIVERY_TIMEOUT` | `60s` | how long a record is retried before the replay fails |

The configuration is checked at start and every problem is reported at once.

A replay of a dataset **older than one already replayed** does not move the latest price: `price:latest:<SYMBOL>` only moves forward (ADR-008, ADR-017), so the dashboard shows no live movement for it. Reset with `make -C deploy nuke`, or replay datasets in time order.

Stopping a replay (or shutting the service down) cancels it, flushes what was queued to Kafka (up to 10 seconds) and closes the producers.

## Health, metrics and the image (E2.6)

`METRICS_LISTEN_ADDR` (default `0.0.0.0:9101`) serves two routes, with no authentication and nothing secret in them:

- `GET /healthz`: `200` when the process is up **and Kafka answers** (a cached metadata ping, at most one every 5 s, 3 s timeout), `503` when it does not. The JSON body says which (`{"status":"ok","kafka":{"reachable":true},"replay":{"state":"running","datasetId":"..."}}`); the replay state is shown but does not change the status (an idle service is healthy).
- `GET /metrics` (Prometheus text): `ingestion_ticks_published_total` (acknowledged by Kafka), `ingestion_ticks_dlq_total{reason}`, `ingestion_producer_queue_depth` (in flight), `ingestion_replay_position_ts_us` (absent before the first tick), `ingestion_replay_state{state}` (1 for the current state), `ingestion_replay_speed`. The counters add up over every replay since the process started and never go down. **Ticks per second** is a query: `rate(ingestion_ticks_published_total[1m])`.

The image (`Dockerfile`, multi-stage, static binary, Alpine, user `10001`, no secrets) is built from this folder, with the first line from the umbrella root if you prefer `make`:

```bash
docker build -t pp/ingestion:dev market-data/ingestion
docker run --rm --entrypoint id pp/ingestion:dev        # uid=10001(app), not 0
```

The image sets `CONTROL_LISTEN_ADDR=0.0.0.0:8081` and `METRICS_LISTEN_ADDR=0.0.0.0:9101` (inside a container the APIs must listen on every interface; **the control API has no authentication in Layer 1, so publish its port to the internal network only**). Its `HEALTHCHECK` runs `ingestion healthcheck`, which asks `/healthz` and exits 0 or 1 (the image has no `curl`). Run it against the dev stack (E0.4), on the compose network (`docker network ls` shows its name; for the project directory `compose` it is `compose_default`), with the stack's `kafka:9092`:

```bash
docker run --rm --name ingestion --network compose_default   -e KAFKA_BROKERS=kafka:9092 -e DATASETS_DIR=/datasets -v "$PWD/data/datasets:/datasets:ro"   -p 127.0.0.1:9101:9101 pp/ingestion:dev
curl -s localhost:9101/healthz          # 200
docker inspect --format '{{.State.Health.Status}}' ingestion      # healthy, after a few seconds
```

E0.15 wires this image into the compose app profile (the `ticks` topic and `ticks.dlq` already exist there; `DATASETS_DIR` is the mounted datasets folder, and `REPLAY_AUTOSTART_DATASET` starts a replay at boot).
