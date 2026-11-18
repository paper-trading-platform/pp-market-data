"""Keeping the finished symbols of a long conversion, so that a failure or an interrupt does not
throw away hours of work.

A conversion writes into `<out>.partial`, not into `<out>`. When a symbol is finished, its worker
flushes its files to disk and then writes a small marker (`.state/<SYMBOL>.json`: what the input
looked like, the manifest entries of its files, their sizes, its id-gap counts). A rerun of the
same command keeps every symbol whose marker is good and whose input and files are as recorded,
converts the others, and only when all are there writes the manifest and renames the folder to
`<out>`. The result is byte for byte what one uninterrupted conversion writes (the manifest's
creation time is the first run's).

Rules this module keeps:
- the marker is written last, atomically, after the symbol's files were flushed to disk;
- the order at the end is: manifest, rename, then the state is removed from the finished
  dataset, so that a failure at any point leaves either the whole partial or the whole dataset;
- a partial is never cleared while it holds work: only one with no readable run record (killed
  before it did anything) is.

Not checked on a resume: the checksums of the kept files (the sizes are; `dataset-prep check`
verifies the checksums of the finished dataset). Do not run two conversions into the same folder
at once. Everything in `<out>.partial` belongs to this tool: folders that are not finished symbols
asked for are removed.
"""

import hashlib
import json
import os
import re
import shutil
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

from dataset_prep.adapters.binance import Tracker

STATE_DIR = ".state"
MAX_STATE_BYTES = 8 << 20  # a marker or run record larger than this is not ours
_SHA256 = re.compile(r"[0-9a-f]{64}")
_INT_FIELDS = ("rows", "firstSeq", "lastSeq", "firstTsUs", "lastTsUs")


def partial_path(out: Path) -> Path:
    return out.parent / (out.name + ".partial")


def _converter_id() -> str:
    """A hash of the code that decides what a conversion writes, so that a change to it makes
    every kept symbol stale instead of being mixed with new output."""
    here = Path(__file__).parent
    h = hashlib.sha256()
    for rel in ("adapters/binance.py", "tickfile.py"):
        h.update((here / rel).read_bytes())
    return h.hexdigest()


def fingerprint(files: Sequence[Path]) -> str:
    """What the input of a symbol looks like: the converter, and for each file its name, size and
    either the contents of its `.CHECKSUM` file (the downloads have one) or its modification
    time."""
    h = hashlib.sha256(_converter_id().encode())
    for f in files:
        st = f.stat()
        h.update(f"\n{f.name}\0{st.st_size}".encode())
        checksum = f.with_name(f.name + ".CHECKSUM")
        if checksum.is_file():
            h.update(checksum.read_bytes()[:4096])
        else:
            h.update(f"\0{st.st_mtime_ns}".encode())
    return h.hexdigest()


def _state(partial: Path) -> Path:
    return partial / STATE_DIR


def _fsync_file(path: Path) -> None:
    with path.open("r+b") as fh:
        os.fsync(fh.fileno())


def _write_json(path: Path, doc: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(doc, indent=2, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)  # a reader sees the old file or the whole new one, never half


def _read_json(path: Path) -> Any:
    if path.stat().st_size > MAX_STATE_BYTES:
        raise ValueError("too large")
    return json.loads(path.read_text(encoding="utf-8"))


def begin(
    partial: Path, dataset_id: str, created_at: str | None, fresh: bool, say: Callable[[str], None]
) -> str:
    """Prepare the partial folder and return the creation time for the manifest. A partial of
    another dataset is refused (use `fresh`). One with no readable run record was killed before it
    did anything (the record is the first thing written) and is cleared, saying so."""
    if fresh and partial.exists():
        shutil.rmtree(partial)
        say(f"--fresh: removed {partial}")
    run_file = _state(partial) / "run.json"
    stored: dict[str, Any] | None = None
    if partial.exists():
        try:
            doc = _read_json(run_file)
            stored = (
                doc if isinstance(doc, dict) and isinstance(doc.get("datasetId"), str) else None
            )
        except (OSError, ValueError):
            stored = None
        if stored is None:
            say(f"{partial} has no readable run record (a run killed at its start): clearing it")
            shutil.rmtree(partial)
    if stored is not None and stored["datasetId"] != dataset_id:
        raise ValueError(
            f"{partial} belongs to dataset {stored['datasetId']}, not {dataset_id}: "
            "run with --fresh to throw it away and start over, or delete the folder"
        )
    used = created_at or (stored or {}).get("createdAt")
    if not isinstance(used, str):
        raise ValueError("created_at is missing")
    _state(partial).mkdir(parents=True, exist_ok=True)
    _write_json(run_file, {"datasetId": dataset_id, "createdAt": used})
    return used


def stored_created_at(partial: Path) -> str | None:
    try:
        doc = _read_json(_state(partial) / "run.json")
    except (OSError, ValueError):
        return None
    value = doc.get("createdAt") if isinstance(doc, dict) else None
    return value if isinstance(value, str) else None


def write_marker(
    partial: Path, symbol: str, fp: str, entries: list[dict[str, Any]], tracker: Tracker
) -> None:
    """Flush the symbol's files to disk, then write its marker (called when its files are done)."""
    sizes: dict[str, int] = {}
    for e in entries:
        file = partial / e["path"]
        _fsync_file(file)
        sizes[e["path"]] = file.stat().st_size
    _write_json(
        _state(partial) / f"{symbol}.json",
        {
            "symbol": symbol,
            "fingerprint": fp,
            "entries": entries,
            "sizes": sizes,
            "gaps": tracker.gaps,
            "missing": tracker.missing,
            "examples": tracker.examples,
            "duplicates": tracker.duplicates,
            "dupExamples": tracker.dup_examples,
        },
    )


def _valid_entry(symbol: str, e: Any) -> bool:
    if not isinstance(e, dict):
        return False
    path, date, sha = e.get("path"), e.get("date"), e.get("sha256")
    if not (isinstance(path, str) and isinstance(date, str) and isinstance(sha, str)):
        return False
    parts = path.split("/")
    if len(parts) != 2 or parts[0] != symbol or parts[1] in ("", ".", "..") or "\\" in path:
        return False
    if not _SHA256.fullmatch(sha):
        return False
    return all(type(e.get(k)) is int and e[k] >= 0 for k in _INT_FIELDS)


def load(
    partial: Path, symbol: str, fp: str
) -> tuple[tuple[list[dict[str, Any]], Tracker] | None, str]:
    """The kept result of a symbol and "", or None and why it is not kept ("" when there was no
    marker at all). Kept means: a well-formed marker for this input, and a symbol folder that holds
    exactly the recorded files with the recorded sizes."""
    path = _state(partial) / f"{symbol}.json"
    if not path.exists():
        return None, ""
    try:
        doc = _read_json(path)
        entries, sizes, stored_fp = doc["entries"], doc["sizes"], doc["fingerprint"]
        examples, dup_examples = doc["examples"], doc["dupExamples"]
        if (
            not isinstance(entries, list)
            or not entries
            or not isinstance(sizes, dict)
            or not isinstance(stored_fp, str)
            or not isinstance(examples, list)
            or not all(isinstance(x, str) for x in examples)
            or not isinstance(dup_examples, list)
            or not all(isinstance(x, str) for x in dup_examples)
            or type(doc["duplicates"]) is not int
            or type(doc["gaps"]) is not int
            or type(doc["missing"]) is not int
            or not all(_valid_entry(symbol, e) for e in entries)
        ):
            raise ValueError("malformed")
        tracker = Tracker(
            gaps=doc["gaps"],
            missing=doc["missing"],
            examples=list(examples),
            duplicates=doc["duplicates"],
            dup_examples=list(dup_examples),
        )
    except (OSError, ValueError, KeyError, TypeError):
        return None, "its marker is damaged"
    if stored_fp != fp:
        return None, "the input changed since it was converted"
    folder = partial / symbol
    recorded = {e["path"].split("/")[1] for e in entries}
    try:
        present = {p.name for p in folder.iterdir()}
    except OSError:
        return None, "its files are missing"
    if present != recorded:
        return None, "its folder does not match what was recorded"
    for e in entries:
        file = partial / e["path"]
        if not file.is_file() or file.stat().st_size != sizes.get(e["path"]):
            return None, "its files are missing or not the size that was recorded"
    return (entries, tracker), ""


def discard(partial: Path, symbol: str) -> None:
    """Remove everything of a symbol: its folder and its marker."""
    shutil.rmtree(partial / symbol, ignore_errors=True)
    (_state(partial) / f"{symbol}.json").unlink(missing_ok=True)


def finished(partial: Path, symbols: Iterable[str]) -> list[str]:
    """The symbols (of those asked for) that have a marker."""
    return [s for s in symbols if (_state(partial) / f"{s}.json").is_file()]


def sweep(partial: Path, wanted: Iterable[str]) -> None:
    """Remove what is not a finished wanted symbol: half-written folders (no marker, from a killed
    worker) and folders of symbols that are no longer asked for."""
    wanted_set = set(wanted)
    if not partial.exists():
        return
    for child in partial.iterdir():
        if child.name == STATE_DIR or not child.is_dir():
            continue
        if child.name not in wanted_set or not (_state(partial) / f"{child.name}.json").is_file():
            shutil.rmtree(child, ignore_errors=True)
            (_state(partial) / f"{child.name}.json").unlink(missing_ok=True)
    for marker in _state(partial).glob("*.json"):
        if marker.name != "run.json" and marker.stem not in wanted_set:
            marker.unlink(missing_ok=True)


def finish(partial: Path, out: Path, write_manifest: Callable[[Path], None]) -> None:
    """The last step: write the manifest, make the partial folder the dataset, and only then drop
    the state. If anything fails before the rename, the whole partial is still there and a rerun
    finishes it; after the rename the dataset is complete, and a state folder that could not be
    removed is only a leftover."""
    write_manifest(partial)
    try:
        if out.exists():
            out.rmdir()  # an empty folder the caller allowed
        os.replace(partial, out)
    except OSError as e:
        raise ValueError(
            f"could not move {partial} to {out} ({e}); the converted symbols are intact in "
            f"{partial}: run the same command again"
        ) from e
    shutil.rmtree(out / STATE_DIR, ignore_errors=True)
