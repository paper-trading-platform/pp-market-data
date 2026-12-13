# market-data/ingestion/: replay ticks into Kafka

A Go service that reads tick files from disk or SeaweedFS (S3 API), merges symbols in time order, plays them into the `ticks` topic at 1x to 100x, and exposes an admin replay-control API. Epics E2 (Layer 1) and E13.1 (Core since ADR-019), plus E10.1 (Extended). The root [AGENTS.md](../../AGENTS.md), the [constitution](../../docs/CONSTITUTION.md) and the [Go conventions](../../docs/agent/conventions/go.md) apply.

## Goal
Replayed history behaves like a live market: correct order, correct pacing, no drift, and controllable while it runs.

## Strategy
- **Streaming, constant memory (E2.1).** A k-way merge over per-symbol readers; files are never loaded whole.
- **The clock is the design (E2.2).** Pacing is computed from tick timestamps against an injected clock, so pause, resume and speed changes are tested with a fake clock and no sleeps.
- **The producer guarantees ordering and identity (E2.3).** Idempotent producer, `acks=all`, key = symbol, and the file's `seq` kept. A bounded queue gives back-pressure instead of unbounded memory.
- **Bad data never stops the stream (E2.4).** Invalid ticks go to `ticks.dlq` with a reason.
- **An explicit state machine (E2.5)** for replay control, which rejects illegal transitions. Only an admin can call it: the gateway checks, and so does this service (E2.7, `internal/auth`).

## Planned layout
`cmd/ingestion`, then `internal/{reader, replay, publish, control, auth, platform}`.

## Work packages
| WP | Title | Needs |
|---|---|---|
| E2.1 ★ | Tick file reader | E0.2 |
| E2.2 ★ | Replay scheduler | E2.1 |
| E2.3 | Kafka producer wrapper | E0.3, E0.4 |
| E2.4 | Validation and DLQ | E2.3 |
| E2.5 | Replay control API | E2.2 |
| E2.6 | Health and metrics | E2.2 |
| E2.7 | The JWT and `replay:control` checked in this service (UF-5) | E2.5, E1.4 |
| E13.1 | Symbol multiplication load mode | E2.3 |
| E10.1 | Simulated market clock on `market-clock` (Extended) | E2.2 |

Details: [build roadmap, E2](../../docs/roadmap/build-roadmap.md#e2-ingestion-and-replay).

## Folder rules
- Never `time.Sleep` for pacing logic. Use the injected clock's timers.
- `seq` passes through unchanged. Ingestion never renumbers.
- Output from the load mode (`LOAD_MULTIPLIER` above 1) is marked synthetic: the copies' dataset id ends in `.synthetic` and their symbols are `<SYMBOL>X<nnn>`.

## Gate
`make test`: `go test -race ./...` and the linters. A stub today.

## Pitfalls
- Drift: sleeping "interval / speed" per tick accumulates error. Schedule against the start time plus scaled offsets.
- A speed change mid-interval must take effect within one tick interval, not after the current long sleep.
- The idempotent producer with a bounded queue: a full queue must block, not drop.
