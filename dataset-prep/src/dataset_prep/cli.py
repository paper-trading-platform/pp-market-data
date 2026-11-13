"""Command line: `dataset-prep validate <dir>`. Exit 0 when valid, 1 when not."""

import argparse
import sys

from dataset_prep.tickfile import total_rows, validate_dataset


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dataset-prep", description="Tick file tools.")
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("validate", help="check a tick dataset against the E0.2 format")
    check.add_argument("dir", help="the dataset folder (holds manifest.json)")
    args = parser.parse_args(argv)

    problems = validate_dataset(args.dir)
    if problems:
        for p in problems:
            print(p, file=sys.stderr)
        return 1
    print(f"OK {total_rows(args.dir)} rows")
    return 0
