"""Command line: `dataset-prep validate <dir>` and `dataset-prep synth ...`.

validate exits 0 when the dataset is valid and 1 when it is not. synth exits 0 when it wrote
a dataset and 1 when its arguments or the output folder are wrong. A bad command line exits 2
(argparse).
"""

import argparse
import sys
from datetime import UTC, date, datetime
from pathlib import Path

from dataset_prep.adapters.binance import (
    Tracker,
    find_files,
    missing_periods,
    period_of,
    symbol_ticks,
)
from dataset_prep.synth import SynthParams, generate
from dataset_prep.tickfile import (
    DAY_US,
    EPOCH,
    total_rows,
    validate_dataset,
    write_dataset,
)

DEFAULT_CREATED_AT = "2025-01-01T00:00:00Z"  # fixed, so synthetic output is byte-identical
DEFAULT_SYMBOLS = "SYN001,SYN002,SYN003"


def _validate(args: argparse.Namespace) -> int:
    problems = validate_dataset(args.dir)
    if problems:
        for p in problems:
            print(p, file=sys.stderr)
        return 1
    print(f"OK {total_rows(args.dir)} rows")
    return 0


def _synth(args: argparse.Namespace) -> int:
    try:
        if args.days < 1:
            raise ValueError("--days must be at least 1")
        start_us = (date.fromisoformat(args.start) - EPOCH).days * DAY_US
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        params = SynthParams(rate=args.rate, tick_size=args.tick_size)
        ticks = generate(args.seed, symbols, start_us, start_us + args.days * DAY_US, params)
        manifest = write_dataset(
            args.out, f"synthetic-{args.seed}", "synthetic", True, args.seed, ticks, args.created_at
        )
    except (ValueError, OSError) as e:  # FileExistsError and unwritable folders are OSError
        print(f"error: {e}", file=sys.stderr)
        return 1
    rows = sum(f["rows"] for s in manifest["symbols"] for f in s["files"])
    print(f"wrote {args.out}: {len(symbols)} symbols, {rows} ticks, seed {args.seed}")
    return 0


def _spans(files: dict[str, list[Path]]) -> str:
    return ", ".join(f"{s} {period_of(fs[0])}..{period_of(fs[-1])}" for s, fs in files.items())


def _binance(args: argparse.Namespace) -> int:
    try:
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        if not symbols or len(set(symbols)) != len(symbols):
            raise ValueError("--symbols needs one or more different symbols")
        files = {s: find_files(args.input_dir, s) for s in symbols}  # all found before any write
        spans = {(period_of(fs[0]), period_of(fs[-1])) for fs in files.values()}
        if len(spans) > 1:
            print("warning: the symbols cover different periods: " + _spans(files), file=sys.stderr)
        for s, fs in files.items():
            gaps = missing_periods(fs)
            if gaps is None:
                print(
                    f"warning: {s}: daily and monthly files are mixed, gaps not checked",
                    file=sys.stderr,
                )
            elif gaps:
                print(f"warning: {s}: no file for {', '.join(gaps)}", file=sys.stderr)
        periods = sorted(period_of(f) for fs in files.values() for f in fs)
        dataset_id = args.dataset_id or f"binance-aggtrades-{periods[0]}_{periods[-1]}"
        created_at = args.created_at or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        trackers = {s: Tracker() for s in symbols}
        ticks = {s: symbol_ticks(s, fs, trackers[s]) for s, fs in files.items()}
        manifest = write_dataset(
            args.out, dataset_id, "binance-aggtrades", False, None, ticks, created_at
        )
    except (ValueError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    for s, tr in trackers.items():
        if tr.gaps:
            print(
                f"warning: {s}: {tr.gaps} gaps in the aggregate trade ids, {tr.missing} trades "
                f"missing from the files; first: {'; '.join(tr.examples)}",
                file=sys.stderr,
            )
    rows = sum(f["rows"] for s in manifest["symbols"] for f in s["files"])
    print(f"wrote {args.out}: {len(symbols)} symbols, {rows} ticks, {periods[0]} to {periods[-1]}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dataset-prep", description="Tick file tools.")
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("validate", help="check a tick dataset against the E0.2 format")
    check.add_argument("dir", help="the dataset folder (holds manifest.json)")
    check.set_defaults(run=_validate)

    synth = sub.add_parser("synth", help="write a seeded synthetic dataset (plan D)")
    synth.add_argument("--seed", type=int, default=42, help="random seed (default 42)")
    synth.add_argument("--symbols", default=DEFAULT_SYMBOLS, help="comma-separated symbols")
    synth.add_argument("--start", default="2025-01-02", help="first UTC day, YYYY-MM-DD")
    synth.add_argument("--days", type=int, default=1, help="number of UTC days (default 1)")
    synth.add_argument("--rate", default="1", help="mean trades per second per symbol")
    synth.add_argument("--tick-size", type=int, default=1_000_000, help="price grid, scale 8")
    synth.add_argument("--created-at", default=DEFAULT_CREATED_AT, help="manifest createdAt")
    synth.add_argument("--out", default="synth-demo", help="output folder (new, or empty)")
    synth.set_defaults(run=_synth)

    conv = sub.add_parser("binance", help="convert downloaded Binance aggTrades files (plan A)")
    conv.add_argument(
        "input_dir", type=Path, help="folder with the .zip or .csv files (searched deeply)"
    )
    conv.add_argument("--symbols", required=True, help="comma-separated, e.g. BTCUSDT,ETHUSDT")
    conv.add_argument("--out", required=True, help="output folder (new, or empty)")
    conv.add_argument("--dataset-id", help="default: binance-aggtrades-<first>_<last period>")
    conv.add_argument("--created-at", help="manifest createdAt (default: now, UTC)")
    conv.set_defaults(run=_binance)

    args = parser.parse_args(argv)
    return int(args.run(args))
