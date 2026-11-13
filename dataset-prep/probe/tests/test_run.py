from typing import Any

from probe.model import SourceResult
from probe.report import estimate, recommend
from probe.run import run_sources

from .helpers import AGG_URL, AGG_US, binance_routes, make_ctx, make_zip, route


def res(i: str, status: str, **details: Any) -> SourceResult:
    return SourceResult(id=i, plan="x", status=status, details=details)  # type: ignore[arg-type]


def test_timeout_fails_that_source_and_run_continues() -> None:
    routes = [route(AGG_URL + ".CHECKSUM", timeout=True)]
    out = run_sources(make_ctx(routes), ["binance_daily", "synthetic"])
    by = {r.id: r for r in out.results}
    assert by["binance_daily"].status == "failed"
    assert "timed out" in by["binance_daily"].reason
    assert by["synthetic"].status == "ok"


def test_missing_route_is_failed_not_crash() -> None:
    out = run_sources(make_ctx([]), ["kraken_ohlc"])
    assert out.results[0].status == "failed"


def test_max_mb_stops_run_and_skips_rest() -> None:
    routes = binance_routes(make_zip(AGG_US * 2000))
    out = run_sources(
        make_ctx(routes, max_mb=0.00001), ["binance_daily", "kraken_ohlc", "synthetic"]
    )
    assert out.budget_hit
    by = {r.id: r for r in out.results}
    assert by["kraken_ohlc"].status == "skipped"
    assert "max-mb" in by["kraken_ohlc"].reason
    assert by["synthetic"].status == "ok"  # costs no download


def test_keyed_source_without_key_is_skipped_by_runner() -> None:
    out = run_sources(make_ctx([]), ["alpaca_rest"])
    assert out.results[0].status == "skipped"


def test_exception_text_never_contains_secret() -> None:
    env = {"STOOQ_APIKEY": "stooq-secret-789"}
    ctx = make_ctx([route("https://stooq.com/q/d/l/", timeout=True)], env)
    out = run_sources(ctx, ["stooq"])
    assert "stooq-secret-789" not in repr(out.results)


def test_recommendation_rule() -> None:
    a = res("binance_daily", "ok")
    b = res("alpaca_rest", "ok", day_trades=500)
    c = res("kraken_ohlc", "ok")
    bad = res("binance_daily", "failed")
    assert recommend([a, b, c])[0] == "A"
    assert recommend([bad, b, c])[0] == "B"
    assert recommend([bad, res("alpaca_rest", "failed"), c])[0] == "C"
    assert recommend([bad, res("alpaca_rest", "skipped"), res("stooq", "needs_key")])[0] == "D"
    assert "Plan A" in recommend([a])[1]


def test_estimate_scales_with_symbols_and_months() -> None:
    a = SourceResult(
        id="binance_daily",
        plan="A",
        status="ok",
        bytes=2_000_000,
        mb_per_s=4.0,
        details={"bytes_per_symbol_day": 2_000_000},
    )
    e1 = estimate("A", [a], symbols=1, months=1)
    e2 = estimate("A", [a], symbols=30, months=12)
    assert e1["download_mb"] == 60.0
    assert e2["download_mb"] == e1["download_mb"] * 360
    assert estimate("D", [], symbols=30, months=12)["download_mb"] == 0


def test_archive_over_budget_sets_budget_hit_and_skips_rest() -> None:
    rows = "".join(
        f"{i},4300{i}.1,0.1,{i},{i},{1768348800123456 + i * 7919},True,True\n" for i in range(3000)
    )
    ctx = make_ctx(binance_routes(make_zip(rows)), max_mb=0.005)
    out = run_sources(ctx, ["binance_daily", "kraken_ohlc"])
    assert out.results[0].status == "partial"
    assert out.budget_hit
    assert out.results[1].status == "skipped"


def test_checksum_451_is_geoblocked() -> None:
    routes = [route(AGG_URL + ".CHECKSUM", status=451, body_bytes=b"")]
    assert run_sources(make_ctx(routes), ["binance_daily"]).results[0].status == "geoblocked"
