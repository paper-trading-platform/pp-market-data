"""Reader, writer and validator of the E0.2 tick file format (`contracts/ticks/FORMAT.md`).

Prices and quantities are `int` at scale 8 and are never converted through binary
fractions: they are parsed and printed with integer arithmetic only. Every adapter and
generator of dataset-prep goes through this module.
"""

import gzip
import hashlib
import json
import re
import shutil
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Literal, get_args

SCALE = 8
UNIT: int = 10**SCALE
HEADER = "symbol,ts_us,seq,price,qty,side"
DAY_US = 86_400_000_000
GZIP_LEVEL = 6
MAX_DIGITS = 30  # longer integers are reported, never converted
EPOCH = date(1970, 1, 1)

Side = Literal["buy", "sell", "unknown"]
SIDES: tuple[str, ...] = get_args(Side)
SOURCES = ("binance-aggtrades", "bars-bridge", "synthetic")

_SYMBOL = re.compile(r"[A-Z0-9]{2,20}")
_DECIMAL8 = re.compile(r"(0|[1-9][0-9]*)\.[0-9]{8}")  # no leading zeros, as validate.mjs
_UINT = re.compile(r"[0-9]+")
_PUINT = re.compile(r"[1-9][0-9]*")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})"
)
_GZIP_ERRORS = (OSError, EOFError, zlib.error)
_Report = Callable[[str, int, str], None]


# ---------------------------------------------------------------- decimals


def parse_decimal8(s: str) -> int:
    """`"95000.01000000"` -> 9500001000000000. Exactly 8 fractional digits, greater than zero."""
    if type(s) is not str:
        raise TypeError("a decimal must be a str")
    if not _DECIMAL8.fullmatch(s):
        raise ValueError(f"not a decimal with exactly 8 fractional digits: {s!r}")
    whole, frac = s.split(".")
    n = int(whole) * UNIT + int(frac)
    if n <= 0:
        raise ValueError(f"must be greater than zero: {s!r}")
    return n


def format_decimal8(n: int) -> str:
    """The inverse of `parse_decimal8`."""
    if type(n) is not int:
        raise TypeError("a scaled decimal must be an int")
    if n <= 0:
        raise ValueError(f"must be greater than zero: {n}")
    return f"{n // UNIT}.{n % UNIT:08d}"


# ---------------------------------------------------------------- values


def _int(name: str, value: object, minimum: int) -> None:
    if type(value) is not int:
        raise TypeError(f"{name} must be an int")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}, got {value}")


@dataclass(frozen=True, slots=True)
class Tick:
    """One trade. `price` and `qty` are scaled by 10**8."""

    symbol: str
    ts_us: int
    seq: int
    price: int
    qty: int
    side: Side

    def __post_init__(self) -> None:
        if type(self.symbol) is not str or not _SYMBOL.fullmatch(self.symbol):
            raise ValueError(f"symbol must be upper-case [A-Z0-9]{{2,20}}, got {self.symbol!r}")
        _int("ts_us", self.ts_us, 0)
        _int("seq", self.seq, 1)
        _int("price", self.price, 1)
        _int("qty", self.qty, 1)
        if self.side not in SIDES:
            raise ValueError(f"side must be one of {SIDES}, got {self.side!r}")


@dataclass(frozen=True, slots=True)
class Problem:
    """A validation finding, printed as `<file>:<line>: <reason>`."""

    file: str
    line: int
    reason: str

    def __str__(self) -> str:
        return f"{self.file}:{self.line}: {self.reason}"


def _is_rfc3339(text: object) -> bool:
    if not isinstance(text, str) or not _RFC3339.fullmatch(text):
        return False
    try:
        datetime.fromisoformat(text.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return False
    return True


def _day_start_us(text: object) -> int | None:
    """Microseconds at 00:00 UTC of a `YYYY-MM-DD` day, or None if it is not a real day."""
    if not isinstance(text, str) or not _DATE.fullmatch(text):
        return None
    try:
        return (date.fromisoformat(text) - EPOCH).days * DAY_US
    except ValueError:
        return None


# ---------------------------------------------------------------- writing


def write_dataset(
    path: str | Path,
    dataset_id: str,
    source: str,
    synthetic: bool,
    seed: int | None,
    ticks_by_symbol: Mapping[str, Iterable[Tick]],
    created_at: str,
) -> dict[str, Any]:
    """Write a dataset folder and return its manifest.

    Ticks of each symbol must already be in file order: seq 1, 2, 3... and ts_us never
    going back. They are split into one file per UTC day, so `seq` continues across days.
    Output is deterministic: no gzip timestamp or file name, and a sorted manifest.
    Nothing is overwritten, and a failed write leaves no files behind.
    """

    def one_by_one(root: Path, symbols: list[str]) -> list[list[dict[str, Any]]]:
        return [_write_symbol(root, s, ticks_by_symbol[s]) for s in symbols]

    return write_dataset_with(
        path, dataset_id, source, synthetic, seed, list(ticks_by_symbol), one_by_one, created_at
    )


def write_dataset_with(
    path: str | Path,
    dataset_id: str,
    source: str,
    synthetic: bool,
    seed: int | None,
    symbols: list[str],
    write_symbols: Callable[[Path, list[str]], list[list[dict[str, Any]]]],
    created_at: str,
) -> dict[str, Any]:
    """Like `write_dataset`, but the caller writes the symbol folders: `write_symbols(root,
    sorted_symbols)` must call `write_symbol_files` for each and return their entries in the
    same order. This lets a caller write the symbols in parallel processes; the manifest is
    still written here, once, so the output does not depend on how the work was split."""
    root = Path(path)
    if not isinstance(dataset_id, str) or not dataset_id:
        raise ValueError("dataset_id must be a non-empty string")
    if source not in SOURCES:
        raise ValueError(f"source must be one of {SOURCES}")
    if type(synthetic) is not bool:
        raise ValueError("synthetic must be a bool")
    if seed is not None and type(seed) is not int:
        raise ValueError("seed must be an int or None")
    if not _is_rfc3339(created_at):
        raise ValueError(f"created_at must be RFC 3339, got {created_at!r}")
    if not symbols:
        raise ValueError("a dataset needs at least one symbol")
    for symbol in symbols:
        if not _SYMBOL.fullmatch(symbol):
            raise ValueError(f"symbol must be upper-case [A-Z0-9]{{2,20}}, got {symbol!r}")
    if root.exists() and (not root.is_dir() or any(root.iterdir())):
        raise FileExistsError(f"{root} already exists and is not an empty folder")

    made_root = not root.exists()
    root.mkdir(parents=True, exist_ok=True)
    ordered = sorted(symbols)
    try:
        entries = write_symbols(root, ordered)
        manifest = build_manifest(dataset_id, source, synthetic, seed, ordered, entries, created_at)
        write_manifest(root, manifest)
    except BaseException:
        if made_root:
            shutil.rmtree(root, ignore_errors=True)
        else:
            for s in ordered:
                shutil.rmtree(root / s, ignore_errors=True)
            (root / "manifest.json").unlink(missing_ok=True)
        raise
    return manifest


def check_created_at(text: str) -> None:
    """Raise ValueError unless `text` is an RFC 3339 time, as the manifest needs."""
    if not _is_rfc3339(text):
        raise ValueError(f"created_at must be RFC 3339, got {text!r}")


def build_manifest(
    dataset_id: str,
    source: str,
    synthetic: bool,
    seed: int | None,
    ordered_symbols: list[str],
    entries: list[list[dict[str, Any]]],
    created_at: str,
) -> dict[str, Any]:
    """The manifest of a dataset whose symbols (in sorted order) have these file entries."""
    return {
        "formatVersion": "1",
        "datasetId": dataset_id,
        "createdAt": created_at,
        "source": source,
        "synthetic": synthetic,
        "seed": seed,
        "priceScale": SCALE,
        "qtyScale": SCALE,
        "symbols": [
            {"symbol": s, "files": e} for s, e in zip(ordered_symbols, entries, strict=True)
        ],
    }


def write_manifest(root: Path, manifest: dict[str, Any]) -> None:
    text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    (root / "manifest.json").write_text(text, encoding="utf-8", newline="\n")


def write_symbol_files(root: Path, symbol: str, ticks: Iterable[Tick]) -> list[dict[str, Any]]:
    """Write one symbol's day files under `root` and return their manifest entries."""
    return _write_symbol(root, symbol, ticks)


def _write_symbol(root: Path, symbol: str, ticks: Iterable[Tick]) -> list[dict[str, Any]]:
    (root / symbol).mkdir()
    entries: list[dict[str, Any]] = []
    expected_seq = 1
    previous_ts: int | None = None
    current_day: int | None = None
    out: gzip.GzipFile | None = None
    raw: Any = None
    stats: dict[str, Any] = {}

    def finish() -> None:
        nonlocal out, raw
        if out is None:
            return
        try:
            out.close()
        finally:
            raw.close()
            out = raw = None
        digest = hashlib.sha256()
        with (root / stats["path"]).open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
        entries.append({**stats, "sha256": digest.hexdigest()})

    try:
        for t in ticks:
            if type(t) is not Tick:
                raise TypeError(f"{symbol}: expected Tick objects, got {type(t).__name__}")
            if t.symbol != symbol:
                raise ValueError(f"tick for {t.symbol} found in the {symbol} list")
            if t.seq != expected_seq:
                raise ValueError(f"{symbol}: seq must be {expected_seq}, got {t.seq}")
            if previous_ts is not None and t.ts_us < previous_ts:
                raise ValueError(f"{symbol}: ts_us goes back at seq {t.seq}")
            day = t.ts_us // DAY_US
            if out is None or day != current_day:
                finish()
                try:
                    day_text = (EPOCH + timedelta(days=day)).isoformat()
                except OverflowError as e:
                    raise ValueError(f"ts_us out of range at seq {t.seq}") from e
                rel = f"{symbol}/{symbol}-{day_text}.csv.gz"
                raw = (root / rel).open("xb")
                out = gzip.GzipFile(
                    filename="", mode="wb", fileobj=raw, compresslevel=GZIP_LEVEL, mtime=0
                )
                out.write((HEADER + "\n").encode("utf-8"))
                stats = {
                    "path": rel,
                    "date": day_text,
                    "rows": 0,
                    "firstSeq": t.seq,
                    "lastSeq": t.seq,
                    "firstTsUs": t.ts_us,
                    "lastTsUs": t.ts_us,
                }
                current_day = day
            row = f"{symbol},{t.ts_us},{t.seq},{format_decimal8(t.price)},"
            out.write((row + f"{format_decimal8(t.qty)},{t.side}\n").encode("utf-8"))
            stats["rows"] += 1
            stats["lastSeq"] = t.seq
            stats["lastTsUs"] = t.ts_us
            expected_seq += 1
            previous_ts = t.ts_us
        if expected_seq == 1:
            raise ValueError(f"{symbol}: no ticks")
        finish()
    finally:
        if raw is not None:  # an error before finish(): release the handles
            try:
                if out is not None:
                    out.close()
            finally:
                raw.close()
    return entries


# ---------------------------------------------------------------- reading


def _safe_relative(rel: object) -> bool:
    if not isinstance(rel, str) or not rel or "\\" in rel:
        return False
    if PurePosixPath(rel).is_absolute() or PureWindowsPath(rel).drive:
        return False
    return ".." not in rel.split("/")


def read_manifest(path: str | Path) -> dict[str, Any]:
    """The parsed `manifest.json`. Use `validate_dataset` to check it."""
    try:
        data = json.loads((Path(path) / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError) as e:
        raise ValueError("manifest is missing or invalid JSON") from e
    if not isinstance(data, dict):
        raise ValueError("manifest must be an object")
    return data


def read_dataset(path: str | Path) -> dict[str, Iterator[Tick]]:
    """One lazy iterator of ticks per symbol, in file order. A bad row raises ValueError
    with `<file>:<line>: <reason>`. The manifest decides which files are read.

    This does not validate the dataset (seq continuity, day bounds, hashes, counts): run
    `validate_dataset` first when the data is not your own."""
    root = Path(path)
    manifest = read_manifest(root)
    result: dict[str, Iterator[Tick]] = {}
    try:
        for entry in manifest.get("symbols", []):
            symbol = entry["symbol"]
            files = sorted(entry["files"], key=lambda f: str(f["date"]))
            result[symbol] = _read_symbol(root, symbol, [f["path"] for f in files])
    except (KeyError, TypeError, AttributeError) as e:
        raise ValueError(
            "manifest.json:1: symbols and files are not shaped as the format says"
        ) from e
    return result


def _read_symbol(root: Path, symbol: str, rels: list[str]) -> Iterator[Tick]:
    for rel in rels:
        if not _safe_relative(rel):
            raise ValueError("manifest.json:1: file path must be a relative forward-slash path")
        line_no = 0
        try:
            with gzip.open(root.joinpath(*rel.split("/")), "rb") as fh:
                for raw in fh:
                    line_no += 1
                    text = raw.removesuffix(b"\n").removesuffix(b"\r").decode("utf-8", "replace")
                    if line_no == 1:
                        if text != HEADER:
                            raise ValueError(f"{rel}:1: header must be {HEADER}")
                        continue
                    yield _parse_row(symbol, rel, line_no, text)
        except _GZIP_ERRORS as e:
            raise ValueError(f"{rel}:{line_no or 1}: invalid gzip content") from e


def _parse_row(symbol: str, rel: str, line_no: int, text: str) -> Tick:
    fields = text.split(",")
    try:
        if len(fields) != 6:
            raise ValueError("row must contain exactly 6 comma-separated fields")
        sym, ts, seq, price, qty, side = fields
        if sym != symbol:
            raise ValueError(f"symbol must be {symbol}")
        if not _UINT.fullmatch(ts) or not _PUINT.fullmatch(seq):
            raise ValueError("ts_us must be a decimal integer and seq a positive integer")
        return Tick(
            sym,
            int(ts),
            int(seq),
            parse_decimal8(price),
            parse_decimal8(qty),
            side,  # type: ignore[arg-type]
        )
    except ValueError as e:
        raise ValueError(f"{rel}:{line_no}: {e}") from e


# ---------------------------------------------------------------- validating

_REQUIRED = (
    "formatVersion",
    "datasetId",
    "createdAt",
    "source",
    "synthetic",
    "seed",
    "priceScale",
    "qtyScale",
    "symbols",
)
_FILE_FIELDS = ("rows", "firstSeq", "lastSeq", "firstTsUs", "lastTsUs")


def _int_is(value: object, expected: int | None) -> bool:
    return type(value) is int and expected is not None and value == expected


def validate_dataset(path: str | Path) -> list[Problem]:
    """Check a dataset against the E0.2 format, streaming each file; an empty list means
    valid. Same rules as `contracts/ticks/validate.mjs`, except that this one accepts
    fractions such as 0.50000000, which that script wrongly rejects. Never raises on bad
    input."""
    root = Path(path)
    problems: list[Problem] = []

    def problem(file: str, line: int, reason: str) -> None:
        problems.append(Problem(file, line, reason))

    try:
        manifest = read_manifest(root)
    except ValueError as e:
        problem("manifest.json", 1, str(e))
        return problems
    if not _validate_manifest_fields(manifest, problem):
        return problems

    listed: set[str] = set()
    seen_symbols: set[str] = set()
    for sym_entry in manifest["symbols"]:
        symbol = sym_entry.get("symbol") if isinstance(sym_entry, dict) else None
        if not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol):
            problem("manifest.json", 1, "symbol entry must have an upper-case symbol")
            continue
        if symbol in seen_symbols:
            problem("manifest.json", 1, f"duplicate symbol {symbol}")
        seen_symbols.add(symbol)
        files = sym_entry.get("files")
        if not isinstance(files, list) or not files:
            problem("manifest.json", 1, f"symbol {symbol} must have files")
            continue
        ordered = sorted(files, key=lambda e: str(e.get("date")) if isinstance(e, dict) else "")
        expected_seq = 1
        for entry in ordered:
            if isinstance(entry, dict) and isinstance(entry.get("path"), str):
                listed.add(entry["path"])
            expected_seq = _validate_file(root, entry, symbol, expected_seq, problem)

    try:
        found = sorted(p for p in root.rglob("*.csv.gz") if p.is_file())
    except OSError:
        problem("manifest.json", 1, "folder cannot be scanned for unlisted tick files")
        found = []
    for full in found:
        rel = full.relative_to(root).as_posix()
        if rel not in listed:
            problem(rel, 1, "tick file is not listed in manifest.json")
    return problems


def _validate_manifest_fields(m: dict[str, Any], problem: _Report) -> bool:
    for key in _REQUIRED:
        if key not in m:
            problem("manifest.json", 1, f'missing required property "{key}"')
    if m.get("formatVersion") != "1":
        problem("manifest.json", 1, 'formatVersion must be "1"')
    if not isinstance(m.get("datasetId"), str) or not m["datasetId"]:
        problem("manifest.json", 1, "datasetId must be a non-empty string")
    if not _is_rfc3339(m.get("createdAt")):
        problem("manifest.json", 1, "createdAt must be RFC 3339")
    if m.get("source") not in SOURCES:
        problem("manifest.json", 1, "source is invalid")
    if type(m.get("synthetic")) is not bool:
        problem("manifest.json", 1, "synthetic must be boolean")
    if m.get("seed") is not None and type(m.get("seed")) is not int:
        problem("manifest.json", 1, "seed must be an integer or null")
    if m.get("priceScale") != SCALE or m.get("qtyScale") != SCALE:
        problem("manifest.json", 1, "price and quantity scales must be 8")
    if not isinstance(m.get("symbols"), list):
        problem("manifest.json", 1, "symbols must be an array")
        return False
    return True


def _check_row(
    problem: _Report, rel: str, line_no: int, symbol: str, fields: list[str]
) -> tuple[int, int] | None:
    """Per-row checks that need no file context. Returns (ts_us, seq) when both parse."""
    row_symbol, ts_text, seq_text, price, qty, side = fields
    if row_symbol != symbol:
        problem(rel, line_no, f"symbol must be {symbol}")
    if not _UINT.fullmatch(ts_text):
        problem(rel, line_no, "ts_us must be a decimal integer")
    if not _PUINT.fullmatch(seq_text):
        problem(rel, line_no, "seq must be a positive integer")
    for name, value in (("price", price), ("qty", qty)):
        if not _positive_decimal8(value):
            problem(rel, line_no, f"{name} must be greater than 0 with exactly 8 decimals")
    if side not in SIDES:
        problem(rel, line_no, "side must be buy, sell or unknown")
    if not _UINT.fullmatch(ts_text) or not _PUINT.fullmatch(seq_text):
        return None
    if len(ts_text) > MAX_DIGITS or len(seq_text) > MAX_DIGITS:
        problem(rel, line_no, "ts_us or seq has too many digits")
        return None
    return int(ts_text), int(seq_text)


def _validate_file(
    root: Path, entry: object, symbol: str, expected_seq: int, problem: _Report
) -> int:
    """Validate one listed file. Returns the seq the symbol's next file must start with."""
    if not isinstance(entry, dict):
        problem(f"{symbol}/unknown.csv.gz", 1, "file entry must be an object")
        return expected_seq
    rel = entry.get("path")
    if not isinstance(rel, str) or not _safe_relative(rel):
        problem("manifest.json", 1, "file path must be a relative forward-slash path")
        return expected_seq
    expected_path = f"{symbol}/{symbol}-{entry.get('date')}.csv.gz"
    if rel != expected_path:
        problem(rel, 1, f"path must be {expected_path}")
    day_start = _day_start_us(entry.get("date"))
    if day_start is None:
        problem(rel, 1, "date must be a valid UTC YYYY-MM-DD day")

    full = root.joinpath(*rel.split("/"))
    if not full.is_file():
        problem(rel, 1, "file is missing")
        return expected_seq
    digest = hashlib.sha256()
    try:
        with full.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
    except OSError:
        problem(rel, 1, "file cannot be read")
        return expected_seq
    if entry.get("sha256") != digest.hexdigest():
        problem(rel, 1, "sha256 does not match compressed bytes")

    rows = 0
    first_seq: int | None = None
    last_seq: int | None = None
    first_ts: int | None = None
    last_ts: int | None = None
    previous_ts: int | None = None
    sequence = expected_seq
    line_no = 0
    crlf = False
    try:
        with gzip.open(full, "rb") as fh:
            for raw_line in fh:
                line_no += 1
                crlf = crlf or b"\r" in raw_line
                body = raw_line.removesuffix(b"\n").removesuffix(b"\r")
                try:
                    text = body.decode("utf-8")
                except UnicodeDecodeError:
                    problem(rel, line_no, "row is not valid UTF-8")
                    continue
                if line_no == 1:
                    if text != HEADER:
                        problem(rel, 1, f"header must be {HEADER}")
                    continue
                fields = text.split(",")
                if len(fields) != 6:
                    problem(rel, line_no, "row must contain exactly 6 comma-separated fields")
                    continue
                parsed = _check_row(problem, rel, line_no, symbol, fields)
                if parsed is None:
                    continue
                ts, seq = parsed
                if day_start is not None and not day_start <= ts < day_start + DAY_US:
                    problem(rel, line_no, "ts_us is outside the file's UTC day")
                if seq != sequence:
                    problem(rel, line_no, f"seq gap: expected {sequence}, got {seq}")
                if previous_ts is not None and ts < previous_ts:
                    problem(rel, line_no, "rows are not sorted by ts_us")
                previous_ts = ts
                sequence = seq + 1
                rows += 1
                if first_seq is None:
                    first_seq, first_ts = seq, ts
                last_seq, last_ts = seq, ts
    except _GZIP_ERRORS:
        problem(rel, line_no or 1, "invalid gzip content")
        return expected_seq

    if crlf:
        problem(rel, 1, "CRLF line endings are not allowed")
    if line_no == 0:
        problem(rel, 1, "file is empty")
    if rows == 0:
        problem(rel, 1, "file must contain at least one row")
    actual = (rows, first_seq, last_seq, first_ts, last_ts)
    for name, value in zip(_FILE_FIELDS, actual, strict=True):
        if not _int_is(entry.get(name), value):
            problem(rel, 1, f"{name} does not match file contents")
    return sequence


def _positive_decimal8(text: str) -> bool:
    try:
        parse_decimal8(text)
    except ValueError:
        return False
    return True


def total_rows(path: str | Path) -> int:
    """The row count the manifest lists (0 if it cannot be read). Call after validating."""
    try:
        manifest = read_manifest(path)
        return sum(
            f["rows"] for s in manifest["symbols"] for f in s["files"] if type(f.get("rows")) is int
        )
    except (ValueError, KeyError, TypeError, AttributeError):
        return 0
