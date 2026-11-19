-- The published bar views (contracts/read-models/README.md): bars_1m, bars_5m, bars_1d.
-- Names, column order and types are a contract; do not change them here.

-- first() and last() take one ordering value with a < operator. Ties in ts are common (many
-- trades in one microsecond), so the order is the pair (ts, seq) as one exact number:
-- microseconds since the epoch times 10^19 (more than any bigint seq) plus seq. The subtraction
-- keeps the expression immutable, which a continuous aggregate requires (extract on a timestamptz is not).

-- Real-time aggregation (materialized_only = false): a read sees the materialized buckets plus the
-- ticks not yet materialized, so a view is right even if no refresh ever ran. WITH NO DATA: nothing
-- is refreshed here (a refresh cannot run inside the migration's transaction); see refresh_bars.
CREATE MATERIALIZED VIEW bars_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    symbol,
    time_bucket(INTERVAL '1 minute', ts) AS bucket_start,
    first(price, (extract(epoch FROM (ts - TIMESTAMPTZ '1970-01-01 00:00:00+00')) * 1000000 * 10000000000000000000 + seq)) AS open,
    max(price) AS high,
    min(price) AS low,
    last(price, (extract(epoch FROM (ts - TIMESTAMPTZ '1970-01-01 00:00:00+00')) * 1000000 * 10000000000000000000 + seq)) AS close,
    sum(qty)::bigint AS volume,
    count(*) AS trade_count
FROM ticks
GROUP BY symbol, time_bucket(INTERVAL '1 minute', ts)
WITH NO DATA;

-- Hierarchical aggregates on bars_1m. Buckets of bars_1m never share a start, so open and close
-- follow bucket_start; volume and trade_count are sums (cast back to bigint: sum(bigint) is numeric).
CREATE MATERIALIZED VIEW bars_5m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    symbol,
    time_bucket(INTERVAL '5 minutes', bucket_start) AS bucket_start,
    first(open, bucket_start) AS open,
    max(high) AS high,
    min(low) AS low,
    last(close, bucket_start) AS close,
    sum(volume)::bigint AS volume,
    sum(trade_count)::bigint AS trade_count
FROM bars_1m
GROUP BY symbol, time_bucket(INTERVAL '5 minutes', bucket_start)
WITH NO DATA;

CREATE MATERIALIZED VIEW bars_1d
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    symbol,
    time_bucket(INTERVAL '1 day', bucket_start) AS bucket_start,
    first(open, bucket_start) AS open,
    max(high) AS high,
    min(low) AS low,
    last(close, bucket_start) AS close,
    sum(volume)::bigint AS volume,
    sum(trade_count)::bigint AS trade_count
FROM bars_1m
GROUP BY symbol, time_bucket(INTERVAL '1 day', bucket_start)
WITH NO DATA;
