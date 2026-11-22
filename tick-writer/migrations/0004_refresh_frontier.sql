-- refresh_bars that cannot lose a refresh (found by the replay test, E3.6).
--
-- 0003 refreshed exactly the range its caller named. That is right only while one long-lived caller remembers every range it
-- wrote. Three things broke it:
--
--   * a gap. Writer A refreshes up to 12:30 and the views' watermark moves to 12:30. Writer B, which only wrote ticks after 12:40,
--     refreshes 12:40 to 12:50. The watermark moves to 12:50 and the buckets between 12:30 and 12:40, which no refresh ever covered,
--     are neither materialized nor on-the-fly any more: their ticks vanish from the views.
--   * a stale bucket. A bucket was materialized when the watermark passed it. A writer that is behind then writes late ticks into
--     that bucket and refreshes only up to its own, lower, last tick: the bucket ends after that tick, so it is left alone and
--     keeps the old numbers (missing ticks).
--   * a crash. The range a writer still has to refresh lives in its memory. A writer killed after it stored ticks and before its
--     next refresh takes that range with it, and nothing refreshes those buckets again.
--
-- TimescaleDB keeps a durable invalidation log of every insert below a view's watermark, and a refresh recomputes exactly the
-- invalidated and not-yet-materialized regions inside its window. So the window now starts at the beginning of time (NULL): a call
-- repairs everything pending, whoever wrote it, and costs little when nothing is. from_ts is kept for compatibility and only checked.
-- The window ends at the bucket that holds the later of to_ts and the frontier (bars_refresh_frontier.through, the latest to_ts any
-- caller refreshed up to, only moving forward), so a lagging writer cannot end its window before buckets that are materialized
-- already. The bucket that holds the frontier is left alone, as in 0003, so the open buckets stay real-time.
CREATE TABLE bars_refresh_frontier (
    id      boolean     PRIMARY KEY DEFAULT true CONSTRAINT bars_refresh_frontier_single_row CHECK (id),
    through timestamptz NOT NULL
);

-- Procedures can be run by everyone unless that is taken away; the table is the owner's.
REVOKE ALL ON bars_refresh_frontier FROM PUBLIC;

CREATE OR REPLACE PROCEDURE refresh_bars(from_ts timestamptz, to_ts timestamptz)
LANGUAGE plpgsql AS $$
DECLARE
    frontier     timestamptz;
    eff_to       timestamptz;
    window_end   timestamptz;
BEGIN
    IF from_ts IS NULL OR to_ts IS NULL OR to_ts < from_ts THEN
        RAISE EXCEPTION 'refresh_bars needs from_ts <= to_ts, got % and %', from_ts, to_ts;
    END IF;

    SELECT through INTO frontier FROM bars_refresh_frontier;
    eff_to := GREATEST(to_ts, COALESCE(frontier, to_ts));

    window_end := time_bucket(INTERVAL '1 minute', eff_to);
    CALL refresh_continuous_aggregate('bars_1m', NULL, window_end);

    window_end := time_bucket(INTERVAL '5 minutes', eff_to);
    CALL refresh_continuous_aggregate('bars_5m', NULL, window_end);

    window_end := time_bucket(INTERVAL '1 day', eff_to);
    CALL refresh_continuous_aggregate('bars_1d', NULL, window_end);

    INSERT INTO bars_refresh_frontier (id, through) VALUES (true, eff_to)
    ON CONFLICT (id) DO UPDATE SET through = GREATEST(bars_refresh_frontier.through, EXCLUDED.through);
END
$$;
