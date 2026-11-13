"""Command line: `dataset-prep validate <dir>` and `dataset-prep synth ...`.

validate exits 0 when the dataset is valid and 1 when it is not. synth exits 0 when it wrote
a dataset and 1 when its arguments or the output folder are wrong. A bad command line exits 2
(argparse).
"""

import argparse
import sys
from datetime import date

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

    args = parser.parse_args(argv)
    return int(args.run(args))
