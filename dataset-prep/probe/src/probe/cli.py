"""Command line: `uv run python -m probe --out out/`."""

import argparse
import os
import sys
from datetime import date, timedelta
from pathlib import Path

from probe.ctx import Context
from probe.http import FixtureClient, HttpClient, RealClient
from probe.report import build_report, write_reports
from probe.run import run_sources
from probe.sources import BY_ID, SOURCES


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="probe", description="Probe the market-data sources.")
    p.add_argument(
        "--list", action="store_true", help="list source ids and whether their keys are set"
    )
    p.add_argument("--out", default="out", help="folder for report.json and report.md")
    p.add_argument(
        "--sources", help="comma-separated source ids (default: all but live and extras)"
    )
    p.add_argument("--live", action="store_true", help="add the websocket probes")
    p.add_argument("--extras", action="store_true", help="add Tiingo, Polygon and Alpha Vantage")
    p.add_argument("--symbols", type=int, default=30, help="symbols for the download estimate")
    p.add_argument("--months", type=int, default=12, help="months for the download estimate")
    p.add_argument("--max-mb", type=float, default=50.0, help="total download budget in MB")
    p.add_argument("--date", help="trading day to probe, YYYY-MM-DD (default: a recent weekday)")
    p.add_argument(
        "--offline-fixtures", help="folder with routes.json: use canned answers, no network"
    )
    return p


def _key_state(keys: tuple[str, ...], optional: tuple[str, ...]) -> str:
    names = keys or optional
    if not names:
        return "n/a"
    state = "yes" if all(os.environ.get(k) for k in names) else "no"
    return state + (" (optional)" if not keys else "")


def _recent_weekday(today: date) -> date:
    d = today - timedelta(days=5)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.list:
        for s in SOURCES:
            print(
                f"{s.id:<20} plan {s.plan}  {s.group:<8} key: {_key_state(s.keys, s.optional_keys)}"
            )
        return 0

    if args.sources:
        ids = [i.strip() for i in args.sources.split(",") if i.strip()]
        unknown = [i for i in ids if i not in BY_ID]
        if unknown:
            print("unknown source id: " + ", ".join(unknown), file=sys.stderr)
            return 2
    else:
        groups = (
            {"default"}
            | ({"live"} if args.live else set())
            | ({"extras"} if args.extras else set())
        )
        ids = [s.id for s in SOURCES if s.group in groups]

    client: HttpClient
    fixture_day: str | None = None
    if args.offline_fixtures:
        fc = FixtureClient.from_dir(Path(args.offline_fixtures))
        client, fixture_day = fc, fc.day
    else:
        client = RealClient()
    day = date.fromisoformat(args.date or fixture_day or _recent_weekday(date.today()).isoformat())

    ctx = Context(
        client=client,
        env=dict(os.environ),
        day=day,
        max_bytes=int(args.max_mb * 1_000_000),
        symbols=args.symbols,
        months=args.months,
    )
    outcome = run_sources(ctx, ids)
    rep = build_report(
        outcome.results,
        day=day.isoformat(),
        symbols=args.symbols,
        months=args.months,
        max_mb=args.max_mb,
        budget_hit=outcome.budget_hit,
    )
    write_reports(Path(args.out), rep)
    for r in outcome.results:
        print(f"{r.id:<20} {r.status:<10} {r.reason}")
    print(rep["recommendation"]["line"])
    print(f"wrote {Path(args.out) / 'report.json'} and {Path(args.out) / 'report.md'}")
    return 0
