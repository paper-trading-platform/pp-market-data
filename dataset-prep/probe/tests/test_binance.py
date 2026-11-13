from typing import Any

from probe.model import SourceResult
from probe.run import run_sources
from probe.sources import (
    probe_binance_daily,
    probe_binance_klines,
    probe_binance_rest_api,
    probe_binance_rest_vision,
    probe_binance_ws,
)

from .helpers import (
    AGG_HEADER,
    AGG_MS,
    AGG_URL,
    AGG_US,
    KLINES_URL,
    D,
    binance_routes,
    jbody,
    make_ctx,
    make_zip,
    route,
)


def run(text: str, **kw: Any) -> SourceResult:
    return probe_binance_daily(make_ctx(binance_routes(make_zip(text), **kw)))


def test_matching_checksum_is_ok_with_microseconds() -> None:
    r = run(AGG_US)
    assert r.status == "ok"
    assert r.timestamp_unit == "microseconds"
    assert r.sample_rows[0][1] == "43000.12000000"  # price stays a string
    assert len(r.sample_rows) == 3
    assert r.bytes > 0
    assert r.url.endswith(f"BTCUSDT-aggTrades-{D}.zip")
    assert any("no header" in w for w in r.warnings)


def test_millisecond_file_detected() -> None:
    assert run(AGG_MS).timestamp_unit == "milliseconds"


def test_header_row_is_noticed_and_columns_recorded() -> None:
    r = run(AGG_HEADER + AGG_US)
    assert r.status == "ok"
    assert r.observed_columns[:2] == ["agg_trade_id", "price"]
    assert r.details["has_header"] is True


def test_wrong_checksum_fails_with_reason() -> None:
    r = run(AGG_US, checksum="0" * 64)
    assert r.status == "failed"
    assert "checksum" in r.reason


def test_zero_rows_and_header_only_are_partial() -> None:
    assert run("").status == "partial"
    assert run(AGG_HEADER).status == "partial"


def test_archive_larger_than_budget_is_partial_without_download() -> None:
    rows = "".join(
        f"{i},4300{i}.1,0.1,{i},{i},{1768348800123456 + i * 7919},True,True\n" for i in range(3000)
    )
    ctx = make_ctx(binance_routes(make_zip(rows)), max_mb=0.005)
    r = probe_binance_daily(ctx)
    assert r.status == "partial"
    assert "max-mb" in r.reason


def test_klines_uses_open_time_column() -> None:
    text = "1768348800000000,43000,43010,42990,43005,1.5,1768348859999999,64000,10,0.7,30000,0\n"
    r = probe_binance_klines(make_ctx(binance_routes(make_zip(text), url=KLINES_URL)))
    assert r.status == "ok"
    assert r.timestamp_unit == "microseconds"


def test_rest_451_is_geoblocked() -> None:
    url = "https://api.binance.com/api/v3/aggTrades"
    r = probe_binance_rest_api(make_ctx([route(url, status=451, body_bytes=b"{}")]))
    assert r.status == "geoblocked"


def test_rest_ok_reports_columns() -> None:
    url = "https://data-api.binance.vision/api/v3/aggTrades"
    rows = [{"a": 1, "p": "43000.1", "q": "0.1", "f": 1, "l": 1, "T": 1768348800123, "m": True}]
    r = probe_binance_rest_vision(make_ctx([route(url, **jbody(rows))]))
    assert r.status == "ok"
    assert "p" in r.observed_columns
    assert r.timestamp_unit == "milliseconds"


def test_ws_collects_messages() -> None:
    url = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"
    msgs = ['{"e":"aggTrade","T":1768348800123,"p":"43000.1"}'] * 5
    assert probe_binance_ws(make_ctx([], ws={url: msgs})).status == "ok"
    assert probe_binance_ws(make_ctx([], ws={url: msgs[:2]})).status == "partial"


def test_missing_checksum_route_is_failed_not_exception() -> None:
    ctx = make_ctx([route(AGG_URL, body_bytes=make_zip(AGG_US))])
    assert run_sources(ctx, ["binance_daily"]).results[0].status == "failed"
