# pp-market-data

Market data: tick files, replay into Kafka, the tick pipeline into TimescaleDB and Redis, the market-data read API, and the ML helper (Extended).

Part of the paper-trading platform, a university course project. The rules, architecture and decisions live in the umbrella repo **pp-platform**, which clones this repo as `market-data/`. Components: `dataset-prep/`, `ingestion/`, `tick-writer/`, `market-data-api/`, `ml/`. Each has its own README and AGENTS.md.

Contracts release pinned: see `contracts.version`.
