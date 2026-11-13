"""Small pure helpers."""

import json
import re
from typing import Any


def detect_timestamp_unit(value: int) -> str:
    """Name the unit of an epoch timestamp by its magnitude (never hard-coded per source)."""
    v = abs(value)
    if v < 100_000_000_000:  # up to year 5138 in seconds
        return "seconds"
    if v < 100_000_000_000_000:
        return "milliseconds"
    if v < 100_000_000_000_000_000:
        return "microseconds"
    return "nanoseconds"


def looks_like_header(row: list[str]) -> bool:
    """A header row has a first cell that is not a number."""
    if not row:
        return False
    try:
        float(row[0])
    except ValueError:
        return True
    return False


def is_html(body: bytes, content_type: str) -> bool:
    """HTML is decided by content type and first bytes, never by the status code."""
    if "html" in content_type.lower():
        return True
    head = body[:200].lstrip().lower()
    return head.startswith((b"<!doctype", b"<html", b"<head", b"<body"))


def loads(data: bytes | str) -> Any:
    """Parse JSON keeping decimals as the strings the source sent (money is never a float)."""
    return json.loads(data, parse_float=str)


_KEY_PARAM = re.compile(r"[?&]([A-Za-z_]*key[A-Za-z_]*)=", re.IGNORECASE)


def find_key_param(html: str) -> str | None:
    """The name of an API-key query parameter mentioned in an HTML page, if any."""
    m = _KEY_PARAM.search(html)
    return m.group(1) if m else None


def mb_per_s(nbytes: int, elapsed_ms: float) -> float | None:
    if nbytes <= 0 or elapsed_ms <= 0:
        return None
    return round(nbytes / 1_000_000 / (elapsed_ms / 1000), 3)
