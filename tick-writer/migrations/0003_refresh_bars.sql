-- Refresh of the bar views over the range that was written, not over a window relative to now()
-- (ADR-017 section 3: a replay writes the past). There is no refresh policy: the writer (E3.3)
-- calls this after it has written a range, debounced, never per row:
--
--     CALL refresh_bars(first_ts, to_ts);
--
-- Semantics, per view (bars_1m, then the rollups bars_5m and bars_1d): the buckets that START at or
-- after from_ts (rounded down to the bucket) and END at or before to_ts are refreshed. A bucket that
-- to_ts falls inside is left alone on purpose: after a refresh a view reads the materialized
-- buckets plus the ticks newer than the refreshed range, so refreshing a half-finished bucket
-- would hide the ticks still to come until the next refresh. Pass the last tick's ts for live data
-- (the open bucket stays real-time), and a ts after the range for a finished range (for example the
-- last tick plus one day) so that its last buckets are materialized too.
--
-- Call it outside a transaction block (refresh_continuous_aggregate commits as it goes). The three
-- refreshes are separate commits: if one fails, the earlier ones stay and the call can be repeated.
CREATE PROCEDURE refresh_bars(from_ts timestamptz, to_ts timestamptz)
LANGUAGE plpgsql AS $$
DECLARE
    window_start timestamptz;
    window_end   timestamptz;
BEGIN
    IF from_ts IS NULL OR to_ts IS NULL OR to_ts < from_ts THEN
        RAISE EXCEPTION 'refresh_bars needs from_ts <= to_ts, got % and %', from_ts, to_ts;
    END IF;

    window_start := time_bucket(INTERVAL '1 minute', from_ts);
    window_end := time_bucket(INTERVAL '1 minute', to_ts);
    IF window_end > window_start THEN
        CALL refresh_continuous_aggregate('bars_1m', window_start, window_end);
    END IF;

    window_start := time_bucket(INTERVAL '5 minutes', from_ts);
    window_end := time_bucket(INTERVAL '5 minutes', to_ts);
    IF window_end > window_start THEN
        CALL refresh_continuous_aggregate('bars_5m', window_start, window_end);
    END IF;

    window_start := time_bucket(INTERVAL '1 day', from_ts);
    window_end := time_bucket(INTERVAL '1 day', to_ts);
    IF window_end > window_start THEN
        CALL refresh_continuous_aggregate('bars_1d', window_start, window_end);
    END IF;
END
$$;

-- Procedures can be run by everyone unless that is taken away: only the owner refreshes.
REVOKE ALL ON PROCEDURE refresh_bars(timestamptz, timestamptz) FROM PUBLIC;
