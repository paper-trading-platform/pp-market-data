"""Instrument seed: the curated list and `instruments.json` for a dataset (E0.14 format).

`tickSize` is always a decimal string, never a JSON number. A dataset's `instruments.json` has
one entry per symbol of its `manifest.json`, sorted by symbol:

- a symbol in the curated list gets that entry (marked `synthetic` when the dataset is);
- an unknown symbol in a synthetic dataset gets a synthetic entry (name "Synthetic <SYMBOL>",
  exchange SYNTHETIC, tick size 0.01);
- an unknown symbol in a real dataset is an error: real instrument data is never invented.
"""

import json
import re
from importlib.resources import files
from pathlib import Path
from typing import Any

FORMAT_VERSION = "1"
FIELDS = ("symbol", "name", "exchange", "currency", "tickSize", "status", "synthetic")
DEFAULT_SYNTHETIC_TICK = "0.01000000"
_SYMBOL = re.compile(r"[A-Z0-9]{2,20}")
_PRICE8 = re.compile(r"[0-9]+\.[0-9]{8}")


def _check_entry(e: Any, where: str) -> dict[str, Any]:
    if not isinstance(e, dict) or set(e) != set(FIELDS):
        raise ValueError(f"{where}: an instrument has exactly the fields {', '.join(FIELDS)}")
    if not isinstance(e["symbol"], str) or not _SYMBOL.fullmatch(e["symbol"]):
        raise ValueError(f"{where}: symbol must be upper-case [A-Z0-9]{{2,20}}")
    for key in ("name", "exchange"):
        if not isinstance(e[key], str) or not e[key].strip():
            raise ValueError(f"{where}: {key} must not be blank")
    if e["currency"] != "USD":
        raise ValueError(f"{where}: currency must be USD")
    tick = e["tickSize"]
    if not isinstance(tick, str) or not _PRICE8.fullmatch(tick) or int(tick.replace(".", "")) <= 0:
        raise ValueError(f"{where}: tickSize must be a string with 8 decimals, above zero")
    if e["status"] not in ("active", "disabled"):
        raise ValueError(f"{where}: status must be active or disabled")
    if not isinstance(e["synthetic"], bool):
        raise ValueError(f"{where}: synthetic must be true or false")
    return {k: e[k] for k in FIELDS}  # the fixed field order of the file


def check_doc(doc: Any) -> dict[str, Any]:
    """The instrument file as a dict with a fixed field order. Raises ValueError when it breaks
    the E0.14 rules (fields, formats, sorted, unique)."""
    if not isinstance(doc, dict) or doc.get("formatVersion") != FORMAT_VERSION:
        raise ValueError(f'formatVersion must be "{FORMAT_VERSION}"')
    raw = doc.get("instruments")
    if not isinstance(raw, list) or set(doc) != {"formatVersion", "instruments"}:
        raise ValueError("an instrument file has formatVersion and a list of instruments")
    entries = [_check_entry(e, f"instrument {n}") for n, e in enumerate(raw)]
    symbols = [e["symbol"] for e in entries]
    if symbols != sorted(symbols):
        raise ValueError("instruments must be sorted by symbol")
    if len(set(symbols)) != len(symbols):
        raise ValueError("instrument symbols must be unique")
    return {"formatVersion": FORMAT_VERSION, "instruments": entries}


def load_curated(path: str | Path | None = None) -> dict[str, Any]:
    """The curated list: the one shipped with the package, or the file at `path`."""
    try:
        text = (
            Path(path).read_text(encoding="utf-8")
            if path is not None
            else files(__package__).joinpath("curated.json").read_text(encoding="utf-8")
        )
        return check_doc(json.loads(text))
    except (OSError, ValueError) as e:
        raise ValueError(f"cannot use the curated list {path or '(bundled)'}: {e}") from e


def dumps(doc: dict[str, Any]) -> str:
    """The text of an instrument file: 2-space indent, fixed field order, one final newline."""
    return json.dumps(check_doc(doc), indent=2, ensure_ascii=False) + "\n"


def _synthetic(symbol: str) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "name": f"Synthetic {symbol}",
        "exchange": "SYNTHETIC",
        "currency": "USD",
        "tickSize": DEFAULT_SYNTHETIC_TICK,
        "status": "active",
        "synthetic": True,
    }


def build_for_dataset(manifest: dict[str, Any], curated: dict[str, Any]) -> dict[str, Any]:
    """The instrument file for a dataset: one entry per symbol of its manifest."""
    listed = manifest.get("symbols")
    if not isinstance(listed, list) or not listed:
        raise ValueError("the manifest lists no symbols")
    symbols = sorted({s["symbol"] for s in listed if isinstance(s, dict) and "symbol" in s})
    known = {e["symbol"]: e for e in curated["instruments"]}
    dataset_is_synthetic = manifest.get("synthetic") is True
    out: list[dict[str, Any]] = []
    unknown: list[str] = []
    for symbol in symbols:
        if symbol in known:
            entry = dict(known[symbol])
            if dataset_is_synthetic:
                entry["synthetic"] = True  # the data is generated, whatever the name
            out.append(entry)
        elif dataset_is_synthetic:
            out.append(_synthetic(symbol))
        else:
            unknown.append(symbol)
    if unknown:
        raise ValueError(
            f"{', '.join(unknown)} is not in the curated list and the dataset is real: add the "
            "instrument (with its tick size from the exchange) to curated.json, or pass --curated"
        )
    return check_doc({"formatVersion": FORMAT_VERSION, "instruments": out})
