"""Dataset check: the quality report on a tick dataset, before it is replayed.

Per symbol, streaming (never the whole dataset in memory): the row count, first and last
timestamp, days with ticks, and these findings.

Errors (the command exits 1): the E0.2 format problems (`validate_dataset`), seq gaps counted
across the symbol's files, time or seq going back, duplicate rows, prices or quantities at or
below zero, rows that cannot be parsed.

Warnings (exit 0): a silence longer than `--max-gap-minutes` between two ticks, and days with
no tick at all between the first and the last day.

The files are read with a tolerant parser of their own, not through `Tick`: a `Tick` refuses a
zero or negative price, so a check built on it could never see one.
"""

import gzip
from collections.abc import Iterable, Iterator
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple, Protocol

from dataset_prep.tickfile import (
    DAY_US,
    EPOCH,
    UNIT,
    _safe_relative,
    read_manifest,
    validate_dataset,
)

MAX_EXAMPLES = 5
MAX_FORMAT_PROBLEMS_SHOWN = 50
DEFAULT_MAX_GAP_US = 60 * 60 * 1_000_000  # an hour


class Row(NamedTuple):
    """A tick as the check sees it: integers, and a price or quantity that may be wrong."""

    ts_us: int
    seq: int
    price: int
    qty: int


class RowLike(Protocol):
    """What the check reads from a row: `Row` and `Tick` both fit (read-only attributes)."""

    @property
    def ts_us(self) -> int: ...
    @property
    def seq(self) -> int: ...
    @property
    def price(self) -> int: ...
    @property
    def qty(self) -> int: ...


def _iso(ts_us: int) -> str:
    try:
        return (datetime(1970, 1, 1) + timedelta(microseconds=ts_us)).isoformat(sep=" ")
    except OverflowError:  # a corrupt timestamp: show the number instead of crashing
        return f"{ts_us} us"


def _day_name(day: int) -> str:
    try:
        return (EPOCH + timedelta(days=day)).isoformat()
    except OverflowError:
        return f"day {day}"


@dataclass
class SymbolReport:
    symbol: str
    rows: int = 0
    first_ts: int | None = None
    last_ts: int | None = None
    days: int = 0
    seq_gaps: int = 0
    seq_missing: int = 0
    seq_gap_examples: list[str] = field(default_factory=list)
    out_of_order: int = 0
    out_of_order_examples: list[str] = field(default_factory=list)
    duplicates: int = 0
    non_positive_price: int = 0
    non_positive_qty: int = 0
    unparsed: int = 0
    time_gaps: int = 0
    longest_gap_us: int = 0
    time_gap_examples: list[str] = field(default_factory=list)
    missing_day_count: int = 0
    missing_days: list[str] = field(default_factory=list)
    max_gap_us: int = DEFAULT_MAX_GAP_US
    read_problems: list[str] = field(default_factory=list)

    def errors(self) -> list[str]:
        out = []
        if self.rows == 0:
            out.append("no rows: the symbol has no ticks")
        if self.seq_gaps:
            out.append(
                f"seq: {self.seq_gaps} gaps, {self.seq_missing} numbers missing "
                f"(first: {'; '.join(self.seq_gap_examples)})"
            )
        if self.out_of_order:
            out.append(
                f"out of order: {self.out_of_order} rows where time or seq goes back "
                f"(first: {'; '.join(self.out_of_order_examples)})"
            )
        if self.duplicates:
            out.append(f"duplicates: {self.duplicates} repeated rows")
        if self.non_positive_price:
            out.append(f"non-positive price: {self.non_positive_price} rows")
        if self.non_positive_qty:
            out.append(f"non-positive qty: {self.non_positive_qty} rows")
        if self.unparsed:
            out.append(f"unparsed: {self.unparsed} rows could not be parsed")
        out.extend(f"unreadable: {p}" for p in self.read_problems)
        return out

    def warnings(self) -> list[str]:
        out = []
        if self.time_gaps:
            out.append(
                f"silence: {self.time_gaps} pauses over {self.max_gap_us / 60e6:g} minutes, "
                f"the longest {self.longest_gap_us / 3600e6:.2f} hours "
                f"(first: {'; '.join(self.time_gap_examples)})"
            )
        if self.missing_day_count:
            out.append(
                f"no ticks on {self.missing_day_count} days between the first and the last "
                f"(first: {', '.join(self.missing_days)})"
            )
        return out

    def to_dict(self) -> dict[str, Any]:
        d = {k: getattr(self, k) for k in self.__dataclass_fields__ if k != "read_problems"}
        d["first_ts_iso"] = _iso(self.first_ts) if self.first_ts is not None else None
        d["last_ts_iso"] = _iso(self.last_ts) if self.last_ts is not None else None
        d["errors"] = self.errors()
        d["warnings"] = self.warnings()
        return d


def check_rows(
    symbol: str,
    rows: Iterable[RowLike | None],
    max_gap_us: int = DEFAULT_MAX_GAP_US,
) -> SymbolReport:
    """The checks over one symbol's rows in file order (across all its files). A `None`
    stands for a row that could not be parsed.

    The baseline for "goes back" is the highest time and seq seen so far. A single bad row
    (a dip in time, a repeated or swapped seq) is therefore counted once and the rows after it
    are judged against good rows. The other way round, one corrupt row far in the future makes
    every later row count as out of order: the first of them is named in the examples.
    Duplicates are rows identical to the previous one; any other repeat is out of order."""
    rep = SymbolReport(symbol, max_gap_us=max_gap_us)
    prev_ts: int | None = None  # the latest time seen so far (a running maximum)
    prev_seq = 0
    days: set[int] = set()
    last_day: int | None = None
    n = 0
    for row in rows:
        n += 1
        if row is None:
            rep.unparsed += 1
            continue
        ts, seq = row.ts_us, row.seq
        rep.rows += 1
        if rep.first_ts is None:
            rep.first_ts = ts
        rep.last_ts = ts
        if row.price <= 0:
            rep.non_positive_price += 1
        if row.qty <= 0:
            rep.non_positive_qty += 1
        d = ts // DAY_US
        if d != last_day:  # a set of days, so a corrupt timestamp adds one day and no more
            days.add(d)
            last_day = d
        if prev_ts is None:
            if seq != 1:
                rep.seq_gaps += 1
                rep.seq_missing += max(seq - 1, 0)
                _example(rep.seq_gap_examples, f"starts at {seq} (row {n})")
            prev_ts, prev_seq = ts, seq
        elif ts == prev_ts and seq == prev_seq:
            rep.duplicates += 1
        elif ts < prev_ts or seq <= prev_seq:
            rep.out_of_order += 1
            _example(
                rep.out_of_order_examples,
                f"row {n}: ts {_iso(ts)} seq {seq} after ts {_iso(prev_ts)} seq {prev_seq}",
            )
            # the baseline stays where the good rows left it, so the rows after a bad one are
            # judged against good ones and one defect counts once; a seq that still moves on
            # (time disorder only) is kept so the next row is not blamed for a gap
            prev_ts = max(prev_ts, ts)
            prev_seq = max(prev_seq, seq)
        else:
            if seq > prev_seq + 1:
                rep.seq_gaps += 1
                rep.seq_missing += seq - prev_seq - 1
                _example(rep.seq_gap_examples, f"{prev_seq} -> {seq} (row {n})")
            if ts - prev_ts > max_gap_us:
                rep.time_gaps += 1
                rep.longest_gap_us = max(rep.longest_gap_us, ts - prev_ts)
                _example(rep.time_gap_examples, f"{_iso(prev_ts)} to {_iso(ts)} (row {n})")
            prev_ts, prev_seq = ts, seq
    _finish_days(rep, days)
    return rep


def _finish_days(rep: SymbolReport, days: set[int]) -> None:
    """days with ticks, and the days with none between the first and the last (counted
    arithmetically; only the first few are named)."""
    rep.days = len(days)
    if len(days) < 2:
        return
    ordered = sorted(days)
    rep.missing_day_count = ordered[-1] - ordered[0] + 1 - len(ordered)
    for a, b in zip(ordered, ordered[1:], strict=False):
        for missing in range(a + 1, min(b, a + 1 + MAX_EXAMPLES)):
            if len(rep.missing_days) < MAX_EXAMPLES:
                rep.missing_days.append(_day_name(missing))
        if len(rep.missing_days) >= MAX_EXAMPLES:
            break


def _example(examples: list[str], text: str) -> None:
    if len(examples) < MAX_EXAMPLES:
        examples.append(text)


# ---------------------------------------------------------------- reading the files


def _scaled(text: str) -> int:
    """A price or quantity as an integer at scale 8, tolerant: a sign is allowed, and so are
    fewer or more than 8 decimals (extra digits are dropped). Raises ValueError otherwise."""
    i = text.find(".")
    if i > 0 and len(text) - i == 9:  # the usual case: digits, a point, exactly 8 digits
        head, tail = text[:i], text[i + 1 :]
        if head.isascii() and head.isdigit() and tail.isascii() and tail.isdigit():
            return int(head + tail)
    neg = text.startswith("-")
    whole, _, frac = (text[1:] if neg else text).partition(".")
    if not (
        whole.isascii() and whole.isdigit() and (not frac or (frac.isascii() and frac.isdigit()))
    ):
        raise ValueError(text)
    value = int(whole) * UNIT + int(frac[:8].ljust(8, "0"))
    return -value if neg else value


def raw_rows(root: Path, entry: dict[str, Any], problems: list[str]) -> Iterator[Row | None]:
    """The rows of one manifest symbol entry, file by file in date order, streamed.
    A row that cannot be parsed is yielded as None; a file that cannot be read adds a line
    to `problems` and the next file is read."""
    files = sorted(entry["files"], key=lambda f: str(f["date"]))
    for f in files:
        rel = f["path"]
        if not _safe_relative(rel):
            problems.append(f"{rel}: not a safe relative path")
            continue
        try:
            with gzip.open(root.joinpath(*rel.split("/")), "rb") as fh:
                for n, raw in enumerate(fh, 1):
                    if n == 1:
                        continue  # the header
                    parts = raw.decode("utf-8", "replace").rstrip("\r\n").split(",")
                    try:
                        yield Row(
                            int(parts[1]), int(parts[2]), _scaled(parts[3]), _scaled(parts[4])
                        )
                    except (ValueError, IndexError):
                        yield None
        except (OSError, EOFError) as e:
            problems.append(f"{rel}: cannot be read ({type(e).__name__})")
        except Exception as e:  # zlib.error and friends: a bad file must not stop the check  # noqa: BLE001
            problems.append(f"{rel}: cannot be read ({type(e).__name__})")


def _check_symbol(args: tuple[Path, dict[str, Any], int]) -> SymbolReport:
    root, entry, max_gap_us = args
    symbol = str(entry.get("symbol", "?"))
    problems: list[str] = []
    files = entry.get("files")
    if not (
        isinstance(files, list)
        and all(
            isinstance(f, dict) and isinstance(f.get("path"), str) and "date" in f for f in files
        )
    ):
        rep = SymbolReport(symbol, max_gap_us=max_gap_us)
        rep.read_problems = ["the manifest's file list for this symbol is malformed"]
        return rep
    rep = check_rows(symbol, raw_rows(root, entry, problems), max_gap_us)
    rep.read_problems = problems
    return rep


# ---------------------------------------------------------------- the whole dataset


@dataclass
class DatasetReport:
    path: str
    dataset_id: str | None
    source: str | None
    symbols: list[SymbolReport]
    format_problems: list[str]
    format_problem_count: int
    max_gap_us: int
    structure_problems: list[str] = field(default_factory=list)

    @property
    def errors(self) -> int:
        return (
            self.format_problem_count
            + len(self.structure_problems)
            + sum(len(s.errors()) for s in self.symbols)
        )

    @property
    def warnings(self) -> int:
        return sum(len(s.warnings()) for s in self.symbols)

    @property
    def ok(self) -> bool:
        return self.errors == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.path,
            "dataset_id": self.dataset_id,
            "source": self.source,
            "ok": self.ok,
            "errors": self.errors,
            "warnings": self.warnings,
            "max_gap_minutes": self.max_gap_us / 60e6,
            "format_problem_count": self.format_problem_count,
            "format_problems": self.format_problems,
            "structure_problems": self.structure_problems,
            "symbols": [s.to_dict() for s in self.symbols],
        }


def check_dataset(
    path: str | Path,
    *,
    max_gap_us: int = DEFAULT_MAX_GAP_US,
    jobs: int = 1,
    format_check: bool = True,
) -> DatasetReport:
    """Check a dataset folder. Raises ValueError when there is no readable manifest."""
    root = Path(path)
    manifest = read_manifest(root)  # ValueError: the folder is not a dataset
    problems = [str(p) for p in validate_dataset(root)] if format_check else []
    structure: list[str] = []  # reported even with --no-format: "nothing to check" is no pass
    listed = manifest.get("symbols")
    if not isinstance(listed, list) or not listed:
        structure.append("the manifest lists no symbols")
        listed = []
    entries = [e for e in listed if isinstance(e, dict)]
    if len(entries) != len(listed):
        structure.append(f"{len(listed) - len(entries)} symbol entries are not objects")
    tasks = [(root, e, max_gap_us) for e in entries]
    try:
        if jobs > 1 and len(tasks) > 1:
            with ProcessPoolExecutor(max_workers=jobs) as pool:
                reports = list(pool.map(_check_symbol, tasks))
        else:
            reports = [_check_symbol(t) for t in tasks]
    except BrokenProcessPool as e:
        raise ValueError("a worker process died; run again with --jobs 1 to see why") from e
    return DatasetReport(
        str(root),
        manifest.get("datasetId") if isinstance(manifest.get("datasetId"), str) else None,
        manifest.get("source") if isinstance(manifest.get("source"), str) else None,
        reports,
        problems[:MAX_FORMAT_PROBLEMS_SHOWN],
        len(problems),
        max_gap_us,
        structure,
    )


# ---------------------------------------------------------------- the human table


def _row(c: tuple[Any, ...]) -> str:
    return f"{c[0]!s:<12}{c[1]!s:>14}{c[2]!s:>6}  {c[3]!s:<27}{c[4]!s:<27}{c[5]!s:>7}{c[6]!s:>6}"


def render(rep: DatasetReport) -> str:
    lines = [f"dataset {rep.path}  id={rep.dataset_id}  source={rep.source}"]
    cols = ("SYMBOL", "ROWS", "DAYS", "FIRST (UTC)", "LAST (UTC)", "ERRORS", "WARN")
    head = _row(cols)
    lines += [head, "-" * len(head)]
    for s in rep.symbols:
        first = _iso(s.first_ts) if s.first_ts is not None else "-"
        last = _iso(s.last_ts) if s.last_ts is not None else "-"
        cells = (s.symbol, f"{s.rows:,}", s.days, first, last, len(s.errors()), len(s.warnings()))
        lines.append(_row(cells))
    if rep.format_problem_count:
        shown = len(rep.format_problems)
        lines.append(f"\nformat problems ({rep.format_problem_count}, first {shown} shown):")
        lines += [f"  {p}" for p in rep.format_problems]
    lines += [f"ERROR   dataset: {p}" for p in rep.structure_problems]
    for s in rep.symbols:
        for e in s.errors():
            lines.append(f"ERROR   {s.symbol}: {e}")
        for w in s.warnings():
            lines.append(f"warning {s.symbol}: {w}")
    verdict = "OK" if rep.ok else f"FAILED: {rep.errors} errors"
    lines.append(f"\n{verdict}, {rep.warnings} warnings, {sum(s.rows for s in rep.symbols):,} rows")
    return "\n".join(lines)
