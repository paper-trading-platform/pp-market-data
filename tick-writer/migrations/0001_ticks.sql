-- The ticks table: one row per trade, exactly once. Prices and quantities are bigint at scale 8.
-- Timestamps keep their dataset values (ADR-017): nothing here depends on now().
CREATE TABLE ticks (
    symbol      text        NOT NULL,
    ts          timestamptz NOT NULL,
    seq         bigint      NOT NULL,
    price       bigint      NOT NULL,
    qty         bigint      NOT NULL,
    side        text        NOT NULL,
    dataset_id  text,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    -- A unique index on a hypertable has to contain the time column.
    CONSTRAINT ticks_symbol_ts_seq_key UNIQUE (symbol, ts, seq),
    CONSTRAINT ticks_price_positive CHECK (price > 0),
    CONSTRAINT ticks_qty_positive CHECK (qty > 0),
    CONSTRAINT ticks_seq_positive CHECK (seq >= 1),
    CONSTRAINT ticks_side_known CHECK (side IN ('buy', 'sell', 'unknown'))
);

-- One chunk per UTC day: a replayed day is a few million rows at most, and a day is also the unit
-- of the aggregate refresh below.
SELECT create_hypertable('ticks', 'ts', chunk_time_interval => INTERVAL '1 day');
