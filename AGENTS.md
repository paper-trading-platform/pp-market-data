# pp-market-data

Market data: tick files, replay into Kafka, the tick pipeline into TimescaleDB and Redis, the market-data read API, and the ML helper (Extended). One of the five repos of the paper-trading platform ([ADR-015](../docs/agent/decisions/ADR-015-domain-repos-with-umbrella.md)).

**This repo is normally cloned inside the umbrella repo `pp-platform` as `market-data/`** (`make clone` there). Open the umbrella folder, not this one. All the rules live there: read `../AGENTS.md` and `../docs/CONSTITUTION.md` first. If you opened this repo on its own, stop and open the umbrella.

## Components
| Folder | Scope, strategy, WPs, gate |
|---|---|
| `dataset-prep/` | [dataset-prep/AGENTS.md](dataset-prep/AGENTS.md) |
| `ingestion/` | [ingestion/AGENTS.md](ingestion/AGENTS.md) |
| `tick-writer/` | [tick-writer/AGENTS.md](tick-writer/AGENTS.md) |
| `market-data-api/` | [market-data-api/AGENTS.md](market-data-api/AGENTS.md) |
| `ml/` | [ml/AGENTS.md](ml/AGENTS.md) |

## Rules in short (the full set is in ../AGENTS.md)
- One WP, one component folder. Its branch, commits and squash merge happen in **this** repo; its spec and Result live in the umbrella (`../docs/wp/<ID>.md`).
- Components share no code, not even inside this repo ([ADR-003](../docs/agent/decisions/ADR-003-no-shared-code.md)). They read the contracts from `../contracts/` at the release pinned in `contracts.version`, and never edit a copy.
- Money is never a float. Every consumer tolerates redelivery.
- Never commit component code on `main`: the pre-commit hook refuses it (`make hooks` in the umbrella).

## Gate
`make test` and `make lint` run every component's own targets.
