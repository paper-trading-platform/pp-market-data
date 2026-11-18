"""Binance spot aggregate trades (data.binance.vision `aggTrades` archives) to ticks.

A row has 8 columns: aggregate trade id, price, quantity, first trade id, last trade id,
timestamp, is-buyer-maker, is-best-match. A real file (BTCUSDT, 2026-11-10) has no header
row, microsecond timestamps and exactly 8 decimals, but nothing here depends on that:

- a header row on the first line is skipped when it looks like one (8 columns, the id and
  the timestamp are not numbers); any other odd first row is an error, never skipped;
- the timestamp unit is detected from the first row's size and then enforced for the whole
  file, so a file that changes unit halfway is refused;
- prices and quantities are text, scaled to integers with integer arithmetic only. A digit
  beyond the 8th that is not zero is an error, never rounded away;
- the aggressor side comes from is-buyer-maker: True means the buyer was the resting
  order, so a seller hit it (`sell`); False means `buy`;
- `seq` counts 1, 2, 3... per symbol across its files in date order. The aggregate trade
  id is not `seq`, but it is checked: it must rise, and a jump is counted as a gap (a lost
  trade) in the `Tracker`, so a run that dropped data cannot pass in silence;
- a file must hold trade rows, and its first and last trade must fall on the day (or
  month) its name says.

Rows are streamed, so a monthly archive of hundreds of millions of rows needs no memory.
"""

import csv
import io
import re
import zipfile
import zlib
from collections import deque
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from dataset_prep.tickfile import DAY_US, EPOCH, UNIT, Tick

COLUMNS = 8
_FILE = r"{symbol}-aggTrades-([0-9]{{4}}-[0-9]{{2}}(?:-[0-9]{{2}})?)\.(zip|csv)"
# timestamp ranges per unit: (lowest, highest + 1, factor to microseconds)
_UNITS = ((10**11, 10**14, 1000), (10**14, 10**17, 1))
_READ_ERRORS = (
    OSError,
    csv.Error,
    UnicodeDecodeError,
    zlib.error,
    EOFError,
    NotImplementedError,
    RuntimeError,
)
MAX_EXAMPLES = 5
DUP_WINDOW = 200_000  # how many recent trades are remembered, to recognise an exact repeat


class AdapterError(ValueError):
    """A file or row the adapter will not convert. The text starts with `<file>:<line>:`
    when it is about a row."""


@dataclass
class Tracker:
    """State that runs across the files of one symbol: the previous aggregate trade id and
    timestamp, and the gaps in the ids (lost trades), counted and sampled."""

    prev_id: int | None = None
    prev_ts: int | None = None
    gaps: int = 0
    missing: int = 0
    examples: list[str] = field(default_factory=list)
    # Exact repeats of earlier rows (the real BTCUSDT 2026-02 file repeats blocks of 1000 rows
    # two or three times): dropped and counted. To tell a repeat from corruption, the last
    # DUP_WINDOW rows are remembered (id to a hash of the whole row).
    duplicates: int = 0
    dup_examples: list[str] = field(default_factory=list)
    recent: dict[int, int] = field(default_factory=dict, repr=False, compare=False)
    recent_order: deque[int] = field(default_factory=deque, repr=False, compare=False)


def _number(text: str) -> bool:
    return text.isascii() and text.isdigit()


def parse_scaled(text: str) -> int:
    """`"43000.12"` -> 4300012000000 (scale 8). A digit past the 8th that is not zero is an
    error: nothing is ever rounded."""
    whole, dot, frac = text.partition(".")
    if not _number(whole) or (dot and not _number(frac)):
        raise ValueError(f"not a plain decimal number: {text!r}")
    if len(frac) > 8:
        if frac[8:].strip("0"):
            raise ValueError(f"more than 8 decimals: {text!r}")
        frac = frac[:8]
    return int(whole) * UNIT + int(frac.ljust(8, "0"))


def _unit_of(ts: int) -> tuple[int, int, int] | None:
    for unit in _UNITS:
        if unit[0] <= ts < unit[1]:
            return unit
    return None


def _is_header(r: Sequence[str]) -> bool:
    return len(r) == COLUMNS and not _number(r[0]) and not _number(r[5])


def row_ticks(
    symbol: str,
    rows: Iterable[Sequence[str]],
    label: str,
    first_seq: int,
    tracker: Tracker | None = None,
) -> Iterator[Tick]:
    """Ticks for the rows of one file. `label` names the file in error messages. Pass the same
    `tracker` for every file of a symbol so ids and time are checked across files."""
    tr = tracker if tracker is not None else Tracker()
    seq = first_seq
    unit: tuple[int, int, int] | None = None
    produced = False
    file_repeats = 0
    for n, r in enumerate(rows, 1):
        if n == 1 and _is_header(r):
            continue
        where = f"{label}:{n}"
        if len(r) != COLUMNS:
            raise AdapterError(f"{where}: expected {COLUMNS} columns, got {len(r)}")
        if not _number(r[0]) or not _number(r[5]):
            raise AdapterError(f"{where}: aggregate trade id and timestamp must be whole numbers")
        agg_id = int(r[0])
        raw_ts = int(r[5])
        if unit is None:
            unit = _unit_of(raw_ts)
            if unit is None:
                raise AdapterError(
                    f"{where}: timestamp {raw_ts} is neither milliseconds nor microseconds"
                )
        elif not unit[0] <= raw_ts < unit[1]:
            raise AdapterError(
                f"{where}: timestamp {raw_ts} is not in the unit of this file's first row"
            )
        row_key = hash(tuple(r))
        if tr.prev_id is not None:
            if agg_id <= tr.prev_id:
                if tr.recent.get(agg_id) == row_key:  # the same row again: nothing new in it
                    tr.duplicates += 1
                    file_repeats += 1
                    if len(tr.dup_examples) < MAX_EXAMPLES:
                        tr.dup_examples.append(f"{where}: id {agg_id} again, identical")
                    continue
                raise AdapterError(
                    f"{where}: aggregate trade id {agg_id} after {tr.prev_id}: not an exact repeat "
                    "of a recent trade (a repeat with different content, an overlap from further "
                    f"back than the last {DUP_WINDOW} rows, or disorder)"
                )
            if agg_id != tr.prev_id + 1:
                tr.gaps += 1
                tr.missing += agg_id - tr.prev_id - 1
                if len(tr.examples) < MAX_EXAMPLES:
                    tr.examples.append(f"{where}: ids {tr.prev_id + 1} to {agg_id - 1} are missing")
        tr.prev_id = agg_id
        tr.recent[agg_id] = row_key
        tr.recent_order.append(agg_id)
        if len(tr.recent_order) > DUP_WINDOW:
            tr.recent.pop(tr.recent_order.popleft(), None)
        ts_us = raw_ts * unit[2]
        if tr.prev_ts is not None and ts_us < tr.prev_ts:
            raise AdapterError(f"{where}: ts_us goes back ({ts_us} after {tr.prev_ts})")
        tr.prev_ts = ts_us
        maker = r[6].lower()
        if maker not in ("true", "false"):
            raise AdapterError(f"{where}: is-buyer-maker must be true or false, got {r[6]!r}")
        if r[7].lower() not in ("true", "false"):
            raise AdapterError(f"{where}: is-best-match must be true or false, got {r[7]!r}")
        try:
            price = parse_scaled(r[1])
        except ValueError as e:
            raise AdapterError(f"{where}: price: {e}") from e
        try:
            qty = parse_scaled(r[2])
        except ValueError as e:
            raise AdapterError(f"{where}: qty: {e}") from e
        try:
            tick = Tick(symbol, ts_us, seq, price, qty, "sell" if maker == "true" else "buy")
        except ValueError as e:
            raise AdapterError(f"{where}: {e}") from e
        produced = True
        yield tick
        seq += 1
    if not produced:
        if file_repeats:
            raise AdapterError(
                f"{label}: every row ({file_repeats}) is an exact repeat of an earlier row: "
                "a file that was downloaded or named twice?"
            )
        raise AdapterError(f"{label}: no trade rows in this file")


def _guarded(reader: Iterator[list[str]], name: str) -> Iterator[list[str]]:
    """Rows from a csv reader; a read error (bad bytes, corrupt or cut deflate data) becomes
    an AdapterError that names the file and the first line not yet delivered (decoding works
    in blocks, so the exact line of a bad byte is not known)."""
    n = 0
    try:
        for r in reader:
            n += 1
            yield r
    except _READ_ERRORS as e:
        raise AdapterError(
            f"{name}: cannot be read at or after line {n + 1} ({type(e).__name__})"
        ) from e


@contextmanager
def _rows(path: Path) -> Iterator[Iterator[list[str]]]:
    """The csv rows of a .csv or of the one csv inside a .zip, streamed. A UTF-8 byte order
    mark at the start is ignored."""
    try:
        if path.suffix == ".zip":
            with zipfile.ZipFile(path) as z:
                members = [i for i in z.infolist() if not i.is_dir()]
                if len(members) != 1:
                    raise AdapterError(
                        f"{path.name}: a zip must hold exactly one file, found {len(members)}"
                    )
                with z.open(members[0]) as raw:
                    text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
                    yield _guarded(csv.reader(text), path.name)
        else:
            with path.open(encoding="utf-8-sig", newline="") as fh:
                yield _guarded(csv.reader(fh), path.name)
    except zipfile.BadZipFile as e:
        raise AdapterError(f"{path.name}: not a readable zip file") from e
    except _READ_ERRORS as e:
        raise AdapterError(f"{path.name}: cannot be read ({type(e).__name__})") from e


def period_of(path: Path) -> str:
    """`2026-11-10` or `2026-11` from a file name, or an empty string."""
    m = re.search(r"-aggTrades-([0-9]{4}-[0-9]{2}(?:-[0-9]{2})?)\.", path.name)
    return m.group(1) if m else ""


def _utc_day(ts_us: int) -> str:
    return (EPOCH + timedelta(days=ts_us // DAY_US)).isoformat()


def _check_period(tick: Tick, period: str, name: str, which: str) -> None:
    day = _utc_day(tick.ts_us)
    if period and not day.startswith(period):
        raise AdapterError(
            f"{name}: the {which} trade is on {day}, but the file name says {period}"
        )


def symbol_ticks(
    symbol: str, files: Sequence[Path], tracker: Tracker | None = None
) -> Iterator[Tick]:
    """All ticks of a symbol over its files (already in date order); seq continues. Pass a
    `tracker` to read the id gaps afterwards."""
    tr = tracker if tracker is not None else Tracker()
    seq = 1
    for path in files:
        period = period_of(path)
        last: Tick | None = None
        with _rows(path) as rows:
            for tick in row_ticks(symbol, rows, path.name, seq, tr):
                if last is None:
                    _check_period(tick, period, path.name, "first")
                last = tick
                seq = tick.seq + 1
                yield tick
        if last is not None:
            _check_period(last, period, path.name, "last")


def _valid_period(period: str) -> bool:
    try:
        if len(period) == 10:
            date.fromisoformat(period)
        else:
            return 1 <= int(period[5:]) <= 12
    except ValueError:
        return False
    return True


def find_files(input_dir: str | Path, symbol: str) -> list[Path]:
    """The `<symbol>-aggTrades-<YYYY-MM or YYYY-MM-DD>.zip|csv` files under a folder, in
    date order. Partial downloads, checksums and other symbols are ignored. Two files for one
    period, a monthly file next to a daily file of the same month, and a name with an
    impossible date are refused."""
    pattern = re.compile(_FILE.format(symbol=re.escape(symbol)))
    found: dict[str, Path] = {}
    for p in sorted(Path(input_dir).rglob(f"{symbol}-aggTrades-*")):
        m = pattern.fullmatch(p.name)
        if not m or not p.is_file():
            continue
        period = m.group(1)
        if not _valid_period(period):
            raise AdapterError(f"{p.name}: {period} is not a real date")
        if period in found:
            raise AdapterError(
                f"{symbol}: two files for {period}: {found[period].name} and {p.name}"
            )
        found[period] = p
    if not found:
        raise AdapterError(f"no {symbol}-aggTrades files found under {input_dir}")
    months = {k for k in found if len(k) == 7}
    for k in found:
        if len(k) == 10 and k[:7] in months:
            raise AdapterError(
                f"{symbol}: a monthly file and a daily file both cover {k[:7]} "
                f"({found[k[:7]].name}, {found[k].name})"
            )
    return [found[k] for k in sorted(found)]


def missing_periods(files: Sequence[Path]) -> list[str] | None:
    """Days (or months) between the first and last file that have no file. None when daily
    and monthly files are mixed, because that cannot be checked."""
    periods = [period_of(f) for f in files]
    if not periods:
        return []
    if all(len(p) == 10 for p in periods):
        days = [date.fromisoformat(p) for p in periods]
        have = set(days)
        d, last = days[0], days[-1]
        out = []
        while d < last:
            d += timedelta(days=1)
            if d not in have:
                out.append(d.isoformat())
        return out
    if all(len(p) == 7 for p in periods):
        months = [(int(p[:4]), int(p[5:])) for p in periods]
        have_m = set(months)
        y, m = months[0]
        out = []
        while (y, m) < months[-1]:
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
            if (y, m) not in have_m:
                out.append(f"{y:04d}-{m:02d}")
        return out
    return None
