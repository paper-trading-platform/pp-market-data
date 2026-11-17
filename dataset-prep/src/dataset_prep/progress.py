"""Progress lines for long conversions, such as
`[BTCUSDT] 2026-03 (5/12) 41,200,000 rows, 98,000 rows/s, 7m02s`.

A conversion of a real month set takes hours, so it says what it is doing: a line when a symbol
starts, one every so many seconds with the month it is in, and one when it is done. The wrapper
changes nothing about the ticks.
"""

import sys
import time
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, datetime

from dataset_prep.tickfile import Tick

CHECK_EVERY_ROWS = 1 << 16  # the clock is read this often, not on every row


def _stderr(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


def _span(seconds: float) -> str:
    s = int(seconds)
    h, rest = divmod(s, 3600)
    m, sec = divmod(rest, 60)
    return f"{h}h{m:02d}m{sec:02d}s" if h else f"{m}m{sec:02d}s"


def progress(
    symbol: str,
    ticks: Iterable[Tick],
    periods: list[str],
    every: float,
    *,
    emit: Callable[[str], None] = _stderr,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[Tick]:
    """Yield `ticks` unchanged, saying how far they got. `periods` are the file periods
    (`2026-01`, or days) of the symbol, to show "file k of n"; `every` is the number of seconds
    between lines (0 = only the first and the last)."""
    start = clock()
    first, last = (periods[0], periods[-1]) if periods else ("?", "?")
    emit(f"[{symbol}] start: {len(periods)} files, {first} to {last}")
    key_len = len(periods[0]) if periods else 7
    rows = 0
    next_line = start + every
    for tick in ticks:
        rows += 1
        if every > 0 and rows % CHECK_EVERY_ROWS == 0:
            now = clock()
            if now >= next_line:
                next_line = now + every
                period = datetime.fromtimestamp(tick.ts_us // 1_000_000, UTC).isoformat()[:key_len]
                where = (
                    f"{period} ({periods.index(period) + 1}/{len(periods)})"
                    if period in periods
                    else period
                )
                elapsed = max(now - start, 1e-9)
                rate = int(rows / elapsed)
                emit(f"[{symbol}] {where} {rows:,} rows, {rate:,} rows/s, {_span(elapsed)}")
        yield tick
    elapsed = max(clock() - start, 1e-9)
    emit(f"[{symbol}] done: {rows:,} rows in {_span(elapsed)} ({int(rows / elapsed):,} rows/s)")
