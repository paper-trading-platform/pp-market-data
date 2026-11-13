"""The recommendation, the download estimate and the two report files."""

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from probe.model import SourceResult

BAR_SOURCES = (
    "binance_klines",
    "kraken_ohlc",
    "kraken_trades",
    "kraken_bulk",
    "stooq",
    "tiingo",
    "polygon",
    "alphavantage",
)
TRADING_DAYS_PER_MONTH = 21


def _by_id(results: list[SourceResult]) -> dict[str, SourceResult]:
    return {r.id: r for r in results}


def recommend(results: list[SourceResult]) -> tuple[str, str]:
    by = _by_id(results)

    def status(i: str) -> str:
        return by[i].status if i in by else "skipped"

    if status("binance_daily") == "ok":
        return (
            "A",
            "Recommendation: Plan A (Binance public data): the daily archive downloaded "
            "and its checksum matched.",
        )
    alp = by.get("alpaca_rest")
    if alp and alp.status in ("ok", "partial") and alp.details.get("day_trades", 0) > 0:
        return (
            "B",
            "Recommendation: Plan B (Alpaca free plan): Binance did not work, "
            "Alpaca returned trades "
            "(IEX only). No Alpaca adapter WP exists yet: add E2a.9.",
        )
    if any(status(i) == "ok" for i in BAR_SOURCES):
        return (
            "C",
            "Recommendation: Plan C (bar sources, ticks synthesised from bars): "
            "no trade source worked.",
        )
    return "D", "Recommendation: Plan D (fully synthetic): no real source worked from this machine."


def estimate(plan: str, results: list[SourceResult], symbols: int, months: int) -> dict[str, Any]:
    by = _by_id(results)
    notes: list[str] = []
    total = 0.0
    requests_n = 0
    speed: float | None = None
    if plan == "A" and "binance_daily" in by:
        r = by["binance_daily"]
        days = months * 30
        total = r.details.get("bytes_per_symbol_day", 0) * days * symbols
        requests_n = days * symbols
        speed = r.mb_per_s
        notes.append("zip size; the unzipped CSV is several times larger (not measured)")
    elif plan == "B" and "alpaca_rest" in by:
        r = by["alpaca_rest"]
        days = months * TRADING_DAYS_PER_MONTH
        total = (
            r.details.get("bytes_per_trade", 0) * r.details.get("day_trades", 0) * days * symbols
        )
        requests_n = days * symbols * max(r.details.get("pages", 1), 1)
        speed = r.mb_per_s
        notes.append("IEX only, one probe day scaled to all days: rough")
    elif plan == "C":
        k = by.get("kraken_ohlc")
        if k and k.status == "ok" and k.details.get("candles"):
            total = k.bytes / k.details["candles"] * 1440 * 30 * months * symbols
            requests_n = max(int(1440 * 30 * months / k.details["candles"]), 1) * symbols
            speed = k.mb_per_s
            notes.append("1-minute candles from the REST endpoint: rough")
        elif "binance_klines" in by and by["binance_klines"].status == "ok":
            kl = by["binance_klines"]
            total = kl.details.get("bytes_per_symbol_day", 0) * months * 30 * symbols
            requests_n = months * 30 * symbols
            speed = kl.mb_per_s
    else:
        notes.append("generated locally, nothing to download")
    mb = round(total / 1_000_000, 3)
    seconds: float | None = None
    if total and speed:
        seconds = round(max(total / (speed * 1_000_000), requests_n * 1.0), 1)
    return {
        "plan": plan,
        "symbols": symbols,
        "months": months,
        "download_mb": mb,
        "requests": requests_n,
        "seconds": seconds,
        "notes": notes,
    }


def build_report(
    results: list[SourceResult],
    *,
    day: str,
    symbols: int,
    months: int,
    max_mb: float,
    budget_hit: bool,
) -> dict[str, Any]:
    plan, line = recommend(results)
    return {
        "day_probed": day,
        "max_mb": max_mb,
        "budget_hit": budget_hit,
        "recommendation": {"plan": plan, "line": line},
        "estimate": estimate(plan, results, symbols, months),
        "sources": [asdict(r) for r in results],
    }


def render_md(rep: dict[str, Any]) -> str:
    out = [
        "# Source probe report",
        "",
        f"Day probed: {rep['day_probed']}. Download budget: {rep['max_mb']} MB.",
        "",
    ]
    if rep["budget_hit"]:
        out += [
            f"**Stopped: the --max-mb budget ({rep['max_mb']} MB) was reached; "
            "later sources were skipped.**",
            "",
        ]
    out += [
        "| source | plan | status | latency ms | MB/s | bytes | time unit | reason |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for s in rep["sources"]:
        out.append(
            f"| {s['id']} | {s['plan']} | {s['status']} | {s['latency_ms'] or ''} | "
            f"{s['mb_per_s'] or ''} | "
            f"{s['bytes'] or ''} | {s['timestamp_unit'] or ''} | {s['reason']} |"
        )
    out += ["", "## Details", ""]
    for s in rep["sources"]:
        extra = s["warnings"] + [f"limit: {n}" for n in s["rate_limit_notes"]]
        if s["url"] or extra or s["observed_columns"]:
            out.append(f"### {s['id']}")
            if s["url"]:
                out.append(f"- URL: {s['url']}")
            if s["observed_columns"]:
                out.append("- columns: " + ", ".join(s["observed_columns"]))
            out += [f"- {x}" for x in extra]
            out.append("")
    out += [
        rep["recommendation"]["line"],
        "",
        "Plan D (synthetic, E2a.5) is always the guaranteed fallback.",
        "",
    ]
    e = rep["estimate"]
    out += ["## Download estimate", ""]
    secs = f"about {e['seconds']} s" if e["seconds"] else "unknown (no speed measured)"
    out.append(
        f"Plan {e['plan']}, {e['symbols']} symbols, {e['months']} months: {e['download_mb']} MB, "
        f"{e['requests']} requests, {secs}."
    )
    out += [f"- {n}" for n in e["notes"]]
    out.append("")
    return "\n".join(out)


def write_reports(out: Path, rep: dict[str, Any]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.json").write_text(
        json.dumps(rep, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (out / "report.md").write_text(render_md(rep), encoding="utf-8")
