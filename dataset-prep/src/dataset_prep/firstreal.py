"""The runbook of the first real dataset (E2a.10) as one command: `dataset-prep first-real STEP`.

The scope (symbols, months, dataset name) lives in one list file, `datasets/first-real.txt`.
Each step builds the arguments of an ordinary dataset-prep command and runs it, so the real run
and the offline test take the same code path. Nothing here fetches or converts by itself.
"""

import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

STEPS = ("dry-run", "download", "convert", "check", "instruments")
ALL = ("download", "convert", "check", "instruments")  # `all`: what is left after the dry run
_KEYS = ("symbols", "from", "to", "dataset")
_SYMBOL = re.compile(r"[A-Z0-9]{2,20}")
_MONTH = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


@dataclass(frozen=True)
class Scope:
    symbols: list[str]
    from_: str
    to: str
    dataset: str


def load_scope(path: str | Path) -> Scope:
    """Read `key = value` lines (`#` starts a comment). All four keys are required."""
    values: dict[str, str] = {}
    for n, raw in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        text = raw.split("#", 1)[0].strip()
        if not text:
            continue
        key, eq, value = text.partition("=")
        key, value = key.strip(), value.strip()
        if not eq or key not in _KEYS:
            raise ValueError(f"{path}:{n}: expected `{'|'.join(_KEYS)} = value`, got {raw!r}")
        if key in values:
            raise ValueError(f"{path}:{n}: {key} is given twice")
        values[key] = value
    missing = [k for k in _KEYS if k not in values]
    if missing:
        raise ValueError(f"{path}: missing {', '.join(missing)}")
    symbols = [s.strip() for s in values["symbols"].split(",") if s.strip()]
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError(f"{path}: symbols needs one or more different symbols")
    for s in symbols:
        if not _SYMBOL.fullmatch(s):
            raise ValueError(f"{path}: {s!r} is not an upper-case symbol such as BTCUSDT")
    for key in ("from", "to"):
        if not _MONTH.fullmatch(values[key]):
            raise ValueError(f"{path}: {key} must be a month YYYY-MM, got {values[key]!r}")
    if values["from"] > values["to"]:
        raise ValueError(f"{path}: from is after to")
    if not _NAME.fullmatch(values["dataset"]):
        raise ValueError(f"{path}: dataset must be a plain folder name, got {values['dataset']!r}")
    return Scope(symbols, values["from"], values["to"], values["dataset"])


def run_step(
    step: str,
    scope: Scope,
    raw: Path,
    datasets: Path,
    jobs: int,
    base_url: str | None,
    call: Callable[[list[str]], int],
    min_gap: float | None = None,
) -> int:
    """Run one step (or `all`) and return the exit code of the first command that fails."""
    out = datasets / scope.dataset
    syms = ",".join(scope.symbols)
    host = ["--base-url", base_url] if base_url else []
    if min_gap is not None:
        host += ["--min-gap", str(min_gap)]
    if step == "all":
        for name in ALL:
            code = run_step(name, scope, raw, datasets, jobs, base_url, call, min_gap)
            if code:
                print(f"first-real: stopped at step {name}", file=sys.stderr)
                return code
        return 0
    if step in ("dry-run", "download"):
        listed = ", ".join(scope.symbols)
        print(f"scope: {listed}; {scope.from_} to {scope.to}; into {raw}")
        args = [
            "download", "--symbols", syms, "--from", scope.from_, "--to", scope.to,
            "--dest", str(raw), *host,
        ]  # fmt: skip
        return call([*args, "--dry-run"] if step == "dry-run" else args)
    if step == "convert":
        if out.exists() and any(out.iterdir()):
            print(
                f"error: {out} already exists. To convert again, remove that folder first "
                f"(PowerShell: Remove-Item -Recurse -Force {out}; Git Bash: rm -rf {out}).",
                file=sys.stderr,
            )
            return 1
        print(
            f"convert: {len(scope.symbols)} symbols in {jobs} processes, {raw} into {out}. "
            "Progress lines follow (about every 10 s); it takes an hour or more. "
            "If it stops (Ctrl-C, an error), the symbols that finished are kept: "
            "run the same command again.",
            file=sys.stderr,
            flush=True,
        )
        return call(
            ["binance", str(raw), "--symbols", syms, "--out", str(out),
             "--dataset-id", scope.dataset, "--jobs", str(jobs)]
        )  # fmt: skip
    if step == "check":
        return call(["check", str(out), "--jobs", str(jobs)])
    if step == "instruments":
        return call(["instruments", "from-dataset", str(out)])
    raise ValueError(f"unknown step {step!r}")
