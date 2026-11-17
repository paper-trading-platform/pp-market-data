# market-data/ingestion

Go service that replays tick files into Kafka.

Scope, strategy, work packages and the gate are in [AGENTS.md](AGENTS.md). Project-wide rules: [constitution](../../docs/CONSTITUTION.md).

## Today: the tick file reader (E2.1)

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
