# Fixture source

Copied unchanged from `contracts/ticks/samples/` of the pp-platform umbrella (contracts release v0.4.0, E0.2; the ticks folder is the same as in v0.1.0). The samples are synthetic and deterministic, made by `contracts/ticks/generate-samples.mjs`, so they carry no third-party data or license.

- `valid/`: two symbols, two UTC days, twenty rows per file.
- `invalid/<case>/`: the valid dataset with one condition broken. The expected reasons are the ones in `contracts/Makefile`.

Never edit these files. To refresh them, run `make generate-samples` in `contracts/` and copy again.

Why the `.gz` files cannot be rewritten byte for byte: they were written by Node's zlib, whose compressed payload differs from Python's zlib for the same text (one byte shorter for the first file). Round-trip tests therefore compare the decompressed CSV and a recomputed manifest, and check that our own writer is deterministic.
