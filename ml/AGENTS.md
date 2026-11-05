# market-data/ml/: volatility and anomaly helper (Extended)

A small Python service: EWMA volatility and a rolling z-score anomaly detector over 1-minute returns, a stream processor that publishes `AnomalyFlagged` to `anomalies`, and forecast and anomaly endpoints. Epic E9. **Extended scope.** No learned model is required; the course's ML project (mushroom classification with decision trees) is separate work. The root [AGENTS.md](../../AGENTS.md), the [constitution](../../docs/CONSTITUTION.md) and the [Python conventions](../../docs/agent/conventions/python.md) apply.

## Goal
Useful, honest signals that never affect trading or streaming when this service is down.

## Strategy
- **Pure functions first (E9.1, E9.2).** Known-answer tests for EWMA, and injected-spike series for the detector, with a bounded false-positive rate.
- **A restart-safe processor (E9.3).** Consumes `ticks`, builds 1-minute returns, publishes to `anomalies`; idempotent on redelivery.
- **Optional by design.** market-data-api wraps calls with a timeout and a circuit breaker (E9.5). Everything shown says "informational only, not financial advice".
- A possible later idea, not planned: reuse the decision-tree code on discretized features to label a volatility regime.

## Work packages
| WP | Title | Needs |
|---|---|---|
| E9.1 ★ | EWMA volatility | E0.3 |
| E9.2 ★ | Rolling z-score detector | E0.3 |
| E9.3 | Stream processor | E9.2, E0.4 |
| E9.4 | Forecast and anomaly endpoints | E9.1, E9.3 |

E9.5 lives in `market-data/market-data-api/` and E9.6 in `identity-edge/stream-gateway/`. Details: [build roadmap, E9](../../docs/roadmap/build-roadmap.md#e9-ml-helper).

## Folder rules
- Prices come in as integers in the contract scale. Statistics (returns, volatility) may use floats, but no output feeds money logic.
- Seeds are explicit in every test.

## Gate
`make test`: `uv run pytest`. A stub today.

## Pitfalls
- Look-ahead: a rolling window that includes the current point inflates detection.
- Redelivered ticks double-counted in a return.
