"""Command line: `dataset-prep validate | check | synth | binance | download | first-real ...`.

instruments writes the curated list or a dataset's instruments.json (1 on a problem).
check exits 0 when the dataset has no errors (warnings are fine) and 1 otherwise.
validate exits 0 when the dataset is valid and 1 when it is not. synth and binance exit 0 when
they wrote a dataset and 1 when their arguments, files or output folder are wrong. download
exits 0 only when every requested file is here and verified, 1 when some are missing, failed
or left out by --max-gb (or the arguments are wrong), and 2 when the host cannot be reached.
A bad command line exits 2 (argparse).
"""

import argparse
import json
import math
import re
import shutil
import sys
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from dataset_prep import resume
from dataset_prep.adapters.binance import (
    Tracker,
    find_files,
    missing_periods,
    period_of,
    symbol_ticks,
)
from dataset_prep.check import check_dataset, render
from dataset_prep.download import (
    DEFAULT_BASE_URL,
    DISK_MARGIN,
    Downloader,
    FileSpec,
    Unreachable,
    free_bytes,
    periods,
)
from dataset_prep.firstreal import ALL, STEPS, load_scope, run_step
from dataset_prep.instruments import build_for_dataset, dumps, load_curated
from dataset_prep.progress import progress
from dataset_prep.synth import SynthParams, generate
from dataset_prep.tickfile import (
    DAY_US,
    EPOCH,
    build_manifest,
    check_created_at,
    read_manifest,
    total_rows,
    validate_dataset,
    write_dataset,
    write_manifest,
    write_symbol_files,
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


def _convert_symbol(
    symbol: str, root: str, files: list[str], every: float = 10.0
) -> tuple[list[dict[str, Any]], Tracker]:
    """One symbol, start to end. Top level and with plain arguments, so a worker process can
    run it; it returns the manifest entries and the id-gap counts. It says how far it got every
    `every` seconds, and a failure carries the symbol's name."""
    tracker = Tracker()
    paths = [Path(f) for f in files]
    ticks = progress(
        symbol, symbol_ticks(symbol, paths, tracker), [period_of(p) for p in paths], every
    )
    try:
        entries = write_symbol_files(Path(root), symbol, ticks)
        # the marker is what makes the symbol count as finished: written last, and atomically
        resume.write_marker(Path(root), symbol, resume.fingerprint(paths), entries, tracker)
        return entries, tracker
    except (ValueError, OSError) as e:
        shutil.rmtree(Path(root) / symbol, ignore_errors=True)  # no half-written folder stays
        raise ValueError(f"{symbol}: {e}") from e


def _stop_workers(pool: ProcessPoolExecutor) -> None:
    """Kill the worker processes now. Leaving the pool normally would wait for each of them to
    finish what it is doing, which for a conversion can be an hour."""
    for proc in list(getattr(pool, "_processes", {}).values()):
        proc.terminate()
    pool.shutdown(wait=True, cancel_futures=True)


def _run_workers(
    jobs: int,
    tasks: list[tuple[str, tuple[Any, ...]]],
    worker: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Run `worker(symbol, *args)` for every task, in `jobs` processes (in this process for 1),
    and return the results by symbol. The first failure is raised at once: the other workers are
    stopped, not waited for. Says "k/n symbols finished" as each one ends."""
    fn = worker if worker is not None else _convert_symbol
    results: dict[str, Any] = {}
    n = len(tasks)

    def finished(symbol: str) -> None:
        print(f"{len(results)}/{n} symbols finished: {symbol}", file=sys.stderr, flush=True)

    if jobs == 1 or n == 1:
        for symbol, args in tasks:
            results[symbol] = fn(symbol, *args)
            finished(symbol)
        return results
    pool = ProcessPoolExecutor(max_workers=min(jobs, n))
    try:
        futures = {pool.submit(fn, symbol, *args): symbol for symbol, args in tasks}
        for fut in as_completed(futures):
            results[futures[fut]] = fut.result()
            finished(futures[fut])
    except BrokenProcessPool as e:
        _stop_workers(pool)
        raise ValueError(
            "a worker process died (killed from outside, or out of memory); run again with "
            "--jobs 1 to see the error"
        ) from e
    except BaseException:
        _stop_workers(pool)
        raise
    pool.shutdown()
    return results


def _binance(args: argparse.Namespace) -> int:
    try:
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        if not symbols or len(set(symbols)) != len(symbols):
            raise ValueError("--symbols needs one or more different symbols")
        for s in symbols:
            if not re.fullmatch(r"[A-Z0-9]{2,20}", s):
                raise ValueError(f"{s!r} is not an upper-case symbol such as BTCUSDT")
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
        if args.jobs < 1 or args.progress_seconds < 0:
            raise ValueError("--jobs must be at least 1 and --progress-seconds not negative")
        out = Path(args.out)
        if out.exists() and (not out.is_dir() or any(out.iterdir())):
            raise FileExistsError(f"{out} already exists and is not an empty folder")
        if args.created_at:
            check_created_at(args.created_at)  # before anything is written
        partial = resume.partial_path(out)
        now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        created_at = resume.begin(
            partial,
            dataset_id,
            args.created_at or resume.stored_created_at(partial) or now,
            args.fresh,
            lambda m: print(m, file=sys.stderr),
        )
        ordered = sorted(symbols)
        results: dict[str, tuple[list[dict[str, Any]], Tracker]] = {}
        todo: list[str] = []
        for s in ordered:
            kept, why = resume.load(partial, s, resume.fingerprint(files[s]))
            if kept is not None:
                results[s] = kept
                continue
            if why:
                print(f"warning: {s}: {why}, converting it again", file=sys.stderr)
            resume.discard(partial, s)
            todo.append(s)
        resume.sweep(partial, ordered)
        if results:
            print(
                f"resuming: {len(results)} of {len(ordered)} symbols already converted in "
                f"{partial}: {', '.join(sorted(results))}",
                file=sys.stderr,
            )
        try:
            tasks = [
                (s, (str(partial), [str(f) for f in files[s]], args.progress_seconds)) for s in todo
            ]
            results.update(_run_workers(args.jobs, tasks))
            manifest = build_manifest(
                dataset_id,
                "binance-aggtrades",
                False,
                None,
                ordered,
                [results[s][0] for s in ordered],
                created_at,
            )
            resume.finish(partial, out, lambda root: write_manifest(root, manifest))
        except BaseException:
            resume.sweep(partial, ordered)  # a killed worker's half-written folder
            raise
        trackers = {s: results[s][1] for s in ordered}
    except KeyboardInterrupt:
        print(f"interrupted: {_kept_message(args)}", file=sys.stderr)
        return 130
    except (ValueError, OSError) as e:
        print(f"error: {e}\n{_kept_message(args)}", file=sys.stderr)
        return 1
    for s, tr in trackers.items():
        if tr.gaps:
            print(
                f"warning: {s}: {tr.gaps} gaps in the aggregate trade ids, {tr.missing} trades "
                f"missing from the files; first: {'; '.join(tr.examples)}",
                file=sys.stderr,
            )
    for s, tr in trackers.items():
        if tr.duplicates:
            print(
                f"warning: {s}: {tr.duplicates} duplicate rows dropped (identical repeats of "
                f"trades already seen, as the downloaded file has them); first: "
                f"{'; '.join(tr.dup_examples)}",
                file=sys.stderr,
            )
    rows = sum(f["rows"] for s in manifest["symbols"] for f in s["files"])
    print(f"wrote {args.out}: {len(symbols)} symbols, {rows} ticks, {periods[0]} to {periods[-1]}")
    return 0


def _kept_message(args: argparse.Namespace) -> str:
    """What a failed or interrupted conversion left, in words the owner can act on."""
    partial = resume.partial_path(Path(args.out))
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    kept = resume.finished(partial, symbols) if partial.exists() else []
    if not kept:
        return "nothing was kept"
    return (
        f"{len(kept)} of {len(symbols)} symbols are finished and kept in {partial}: run the same "
        "command again to continue (--fresh starts over)"
    )


def _check(args: argparse.Namespace) -> int:
    try:
        if not math.isfinite(args.max_gap_minutes) or args.max_gap_minutes <= 0 or args.jobs < 1:
            raise ValueError("--max-gap-minutes must be a number above 0 and --jobs at least 1")
        rep = check_dataset(
            args.dir,
            max_gap_us=int(args.max_gap_minutes * 60_000_000),
            jobs=args.jobs,
            format_check=not args.no_format,
        )
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(json.dumps(rep.to_dict(), indent=2) if args.json else render(rep))
    return 0 if rep.ok else 1


def _instruments(args: argparse.Namespace) -> int:
    try:
        if args.what == "curated":
            out = Path(args.out)
            text = dumps(load_curated())
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote {out}: {len(load_curated()['instruments'])} instruments")
            return 0
        root = Path(args.dir)
        doc = build_for_dataset(read_manifest(root), load_curated(args.curated))
        text = dumps(doc)  # everything is checked before a file is written
        (root / "instruments.json").write_text(text, encoding="utf-8", newline="\n")
        print(f"wrote {root / 'instruments.json'}: {len(doc['instruments'])} instruments")
    except (ValueError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


def _gb(n: float) -> str:
    return f"{n / 1e9:.2f} GB"


def _download(args: argparse.Namespace) -> int:
    try:
        if args.plan != "A":
            raise ValueError(
                "only plan A (Binance public data) has a download; other plans have none"
            )
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        if not symbols or any(not re.fullmatch(r"[A-Z0-9]{2,20}", s) for s in symbols):
            raise ValueError("--symbols needs upper-case symbols such as BTCUSDT,ETHUSDT")
        if args.max_gb is not None and args.max_gb <= 0:
            raise ValueError("--max-gb must be above 0")
        files = [
            FileSpec(s, p, args.daily)
            for s in symbols
            for p in periods(args.from_, args.to, args.daily)
        ]
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1

    dest = Path(args.dest)
    d = Downloader(args.base_url, dest, min_gap=args.min_gap, say=print)
    try:
        entries = d.plan(files)
        fetch = [e for e in entries if e.state in ("fetch", "unknown")]
        present = [e for e in entries if e.state == "present"]
        missing = [e for e in entries if e.state == "missing"]
        need = sum(e.remaining for e in entries)
        free = free_bytes(dest)
        print(
            f"plan: {len(files)} files, {len(fetch)} to fetch, {len(present)} already here, "
            f"{len(missing)} missing, {need} bytes ({_gb(need)}) to download, "
            f"{len(entries) - len(present)} HEAD requests, free disk {_gb(free)}"
        )
        for s in symbols:
            mine = [e for e in entries if e.spec.symbol == s and e.state != "present"]
            print(f"  {s}: {len(mine)} to fetch, {_gb(sum(e.remaining for e in mine))}")
        for entry in missing + [x for x in entries if x.state == "unknown"]:
            what = "missing" if entry.state == "missing" else "size unknown"
            print(f"{what}: {entry.spec.name} ({entry.note})", file=sys.stderr)
        if args.dry_run:
            return 1 if missing or any(e.state == "unknown" for e in entries) else 0
        if need + DISK_MARGIN > free:
            print(
                f"error: not enough free disk space: need {_gb(need)} plus "
                f"{_gb(DISK_MARGIN)} to spare, "
                f"free {_gb(free)}",
                file=sys.stderr,
            )
            return 1
        limit = int(args.max_gb * 1e9) if args.max_gb is not None else None
        s = d.run(entries, limit)
    except Unreachable as e:
        print(
            f"error: cannot reach {e.netloc} ({e.reason}). Run this on your own machine: "
            "this network does not reach the host.",
            file=sys.stderr,
        )
        return 2
    for line in s.problems:
        print(line, file=sys.stderr)
    print(
        f"fetched {s.fetched}, skipped {s.skipped}, missing {s.missing}, failed {s.failed}, "
        f"{s.bytes} bytes in {s.seconds:.1f} s"
    )
    return 0 if not (s.missing or s.failed or s.not_fetched or s.aborted or s.interrupted) else 1


def _first_real(args: argparse.Namespace) -> int:
    try:
        if args.jobs < 1:
            raise ValueError("--jobs must be at least 1")
        scope = load_scope(args.list)
        code = run_step(
            args.step,
            scope,
            Path(args.raw),
            Path(args.datasets),
            args.jobs,
            args.base_url,
            main,
            args.min_gap,
        )
    except (ValueError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    if code:
        print(f"first-real: step {args.step} failed (exit code {code})", file=sys.stderr)
    else:
        print(f"first-real: step {args.step} finished", file=sys.stderr)
    return code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dataset-prep", description="Tick file tools.")
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("validate", help="check a tick dataset against the E0.2 format")
    check.add_argument("dir", help="the dataset folder (holds manifest.json)")
    check.set_defaults(run=_validate)

    chk = sub.add_parser(
        "check", help="quality report on a tick dataset: gaps, order, duplicates, counts"
    )
    chk.add_argument("dir", help="the dataset folder (holds manifest.json)")
    chk.add_argument("--json", action="store_true", help="machine-readable output")
    chk.add_argument(
        "--max-gap-minutes",
        type=float,
        default=60.0,
        help="a silence longer than this is a warning",
    )
    chk.add_argument(
        "--no-format",
        action="store_true",
        help="skip the E0.2 format validation (run `validate` apart)",
    )
    chk.add_argument("--jobs", type=int, default=1, help="symbols checked in parallel (processes)")
    chk.set_defaults(run=_check)

    ins = sub.add_parser("instruments", help="instrument lists (instruments.json, E0.14)")
    ins_sub = ins.add_subparsers(dest="what", required=True)
    cur = ins_sub.add_parser("curated", help="write the curated list of real instruments")
    cur.add_argument("--out", required=True, help="the file to write")
    cur.set_defaults(run=_instruments)
    fd = ins_sub.add_parser("from-dataset", help="write <dir>/instruments.json for a dataset")
    fd.add_argument("dir", help="the dataset folder (holds manifest.json)")
    fd.add_argument("--curated", help="another curated list (default: the bundled one)")
    fd.set_defaults(run=_instruments)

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
    conv.add_argument(
        "--fresh",
        action="store_true",
        help="throw away a partial conversion (<out>.partial) and start over",
    )
    conv.add_argument(
        "--progress-seconds",
        type=float,
        default=10.0,
        help="seconds between progress lines on stderr (0: only start and done); default 10",
    )
    conv.add_argument(
        "--jobs", type=int, default=1, help="symbols converted in parallel (processes); default 1"
    )
    conv.set_defaults(run=_binance)

    dl = sub.add_parser("download", help="download Binance aggTrades archives (plan A), resumable")
    dl.add_argument("--plan", default="A", help="the data plan; only A has a download")
    dl.add_argument("--symbols", required=True, help="comma-separated, e.g. BTCUSDT,ETHUSDT")
    dl.add_argument(
        "--from", dest="from_", required=True, help="first month YYYY-MM (days with --daily)"
    )
    dl.add_argument("--to", required=True, help="last month YYYY-MM (days with --daily)")
    dl.add_argument("--dest", required=True, help="folder for the archives (gitignored, large)")
    dl.add_argument("--daily", action="store_true", help="daily files instead of monthly")
    dl.add_argument(
        "--dry-run", action="store_true", help="only ask the sizes (HEAD) and print the plan"
    )
    dl.add_argument("--max-gb", type=float, help="stop before a file that would pass this many GB")
    dl.add_argument("--base-url", default=DEFAULT_BASE_URL, help=argparse.SUPPRESS)
    dl.add_argument("--min-gap", type=float, default=1.0, help=argparse.SUPPRESS)
    dl.set_defaults(run=_download)

    fr = sub.add_parser(
        "first-real",
        help="the first real dataset (E2a.10): one step of download, convert, check, instruments",
    )
    fr.add_argument("step", choices=[*STEPS, "all"], help=f"`all` runs {', '.join(ALL)}")
    fr.add_argument("--list", default="datasets/first-real.txt", help="the scope file")
    fr.add_argument("--raw", default="../../data/raw/binance", help="folder of the archives")
    fr.add_argument("--datasets", default="../../data/datasets", help="folder of the datasets")
    fr.add_argument("--jobs", type=int, default=4, help="parallel processes (convert, check)")
    fr.add_argument("--base-url", default=None, help=argparse.SUPPRESS)
    fr.add_argument("--min-gap", type=float, default=None, help=argparse.SUPPRESS)
    fr.set_defaults(run=_first_real)

    args = parser.parse_args(argv)
    return int(args.run(args))
