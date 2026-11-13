"""The result of probing one source."""

from dataclasses import dataclass, field
from typing import Any, Literal

Status = Literal["ok", "partial", "geoblocked", "needs_key", "skipped", "failed"]


@dataclass
class SourceResult:
    id: str
    plan: str
    status: Status
    url: str = ""  # the exact URL used, with no key in it
    reason: str = ""
    latency_ms: float | None = None
    bytes: int = 0
    mb_per_s: float | None = None
    rate_limit_notes: list[str] = field(default_factory=list)
    sample_rows: list[list[str]] = field(default_factory=list)
    observed_columns: list[str] = field(default_factory=list)
    timestamp_unit: str | None = None
    warnings: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)
