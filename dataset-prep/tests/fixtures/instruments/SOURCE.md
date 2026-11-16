# Fixture source

Copied unchanged from the pp-platform umbrella, contracts release v0.4.0 (E0.14; unchanged in v0.4.1):

- `instruments.schema.json` from `contracts/instruments/instruments.schema.json`
- `common.schema.json` from `contracts/events/schemas/common.schema.json` (the schema's `tickSize` points at its `Price8` definition)
- `samples/valid` and `samples/invalid` from `contracts/instruments/samples/`

The tests validate every file `dataset-prep` writes against these two schemas. The schemas do not check sort order, unique symbols or a tick size above zero: `contracts/instruments/validate.mjs` does, and the tests check those three rules themselves.

Never edit these files. To refresh them, copy again from `contracts/` after a contracts release.
