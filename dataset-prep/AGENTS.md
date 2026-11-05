# market-data/dataset-prep/: tick files from any source

A Python CLI that turns provider files (Binance aggregate trades, 1-minute candles) and synthetic generators into our tick-file format (E0.2), so that nothing downstream depends on a data provider. Epic E2a, Layer 1. The root [AGENTS.md](../../AGENTS.md), the [constitution](../../docs/CONSTITUTION.md) and the [Python conventions](../../docs/agent/conventions/python.md) apply.

## Goal
Reproducible datasets: the same input and seed always give byte-identical tick files with valid manifests and checksums.

## Strategy
- **Library first (E2a.1).** One reader and writer of the E0.2 format that every adapter and generator uses. Round-trip exactness is the core test.
- **Pure transforms.** Adapters and generators are pure functions over rows. I/O lives in the CLI only. Tests use golden files and property tests, never network access.
- **Plans A to D for data.** Real trades (E2a.2), downloads run by a person (E2a.3), bars-to-ticks (E2a.4, plan C), and the synthetic generator (E2a.5, plan D). If real data is blocked, plan D alone feeds the whole pipeline.
- **Quality gate (E2a.6)** runs on every produced dataset before it is used.

## Planned layout
```
market-data/dataset-prep/
  pyproject.toml, uv.lock, .python-version
  src/dataset_prep/   tickfile (E2a.1), adapters/binance (E2a.2), download (E2a.3), bars_bridge (E2a.4), synth (E2a.5), check (E2a.6), instruments (E2a.7), cli
  tests/              golden samples, property tests
```

## Work packages
| WP | Title | Needs |
|---|---|---|
| E2a.1 | Tick file library | E0.2 |
| E2a.2 ★ | Binance trade adapter | E2a.1 |
| E2a.3 | Download script (run by a person) | E2a.1 |
| E2a.4 | Bars-to-ticks bridge (plan C) | E2a.1 |
| E2a.5 ★ | Synthetic generator (plan D) | E2a.1 |
| E2a.6 | Dataset check CLI | E2a.1 |
| E2a.7 | Instrument seed (30 to 50 symbols) | E2a.1 |

Details: [build roadmap, E2a](../../docs/roadmap/build-roadmap.md#e2a-dataset-prep-tool).

## Folder rules
- Prices and quantities are parsed with `Decimal` and stored as `int` in the E0.2 scale. Never `float`.
- Every generator takes an explicit seed. Synthetic output is marked synthetic in the manifest.
- Committed samples are small, with their source and license noted. Large datasets are never committed.
- An agent never runs the download (E2a.3). A person does.

## Gate
`make test`: `uv run pytest` and the linters. A stub today.

## Pitfalls
- Binance aggregate-trade timestamps changed units across years (milliseconds vs microseconds); check the sample's actual unit.
- An 8-decimal price scaled through a float loses the last digit.
- Synthetic prices must stay above 0 under volatility clustering, so the property tests are required.
