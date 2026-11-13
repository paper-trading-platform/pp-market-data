from probe.sources import (
    probe_alpaca_rest,
    probe_alpaca_ws,
    probe_kraken_bulk,
    probe_kraken_ohlc,
    probe_kraken_trades,
    probe_stooq,
    probe_synthetic,
)

from .helpers import ALPACA_URL, KRAKEN_OHLC, KRAKEN_TRADES, STOOQ_URL, jbody, make_ctx, route

KEYS = {"APCA_API_KEY_ID": "fake-id-123", "APCA_API_SECRET_KEY": "fake-secret-456"}


def trade(n: int) -> dict[str, object]:
    return {"t": f"2026-01-14T14:30:0{n}.123456Z", "x": "V", "p": "187.45", "s": 10, "c": ["@"]}


def test_alpaca_without_keys_is_skipped() -> None:
    r = probe_alpaca_rest(make_ctx([]))
    assert r.status == "skipped"
    assert "no key" in r.reason


def test_alpaca_401_fails_clearly_and_never_leaks_keys() -> None:
    r = probe_alpaca_rest(make_ctx([route(ALPACA_URL, status=401, body_bytes=b"{}")], KEYS))
    assert r.status == "failed"
    assert "401" in r.reason
    assert "fake-id-123" not in repr(r)
    assert "fake-secret-456" not in repr(r)


def test_alpaca_follows_pages_and_counts_trades() -> None:
    p1 = {"trades": {"AAPL": [trade(1), trade(2)]}, "next_page_token": "tok"}
    p2 = {"trades": {"AAPL": [trade(3)]}, "next_page_token": None}
    hdr = {"x-ratelimit-limit": "200"}
    routes = [
        route(ALPACA_URL, params={"page_token": "tok"}, **jbody(p2)),
        route(ALPACA_URL, absent=["page_token"], **jbody(p1)),
    ]
    routes[1]["headers"].update(hdr)
    r = probe_alpaca_rest(make_ctx(routes, KEYS))
    assert r.status == "ok"
    assert r.details["day_trades"] == 3
    assert r.details["pages"] == 2
    assert r.timestamp_unit == "rfc3339"
    assert any("IEX" in w for w in r.warnings)
    assert any("x-ratelimit-limit" in n for n in r.rate_limit_notes)


def test_alpaca_zero_trades_is_partial() -> None:
    body: dict[str, object] = {"trades": {"AAPL": []}, "next_page_token": None}
    assert probe_alpaca_rest(make_ctx([route(ALPACA_URL, **jbody(body))], KEYS)).status == "partial"


def test_alpaca_429_fails() -> None:
    r = probe_alpaca_rest(make_ctx([route(ALPACA_URL, status=429, body_bytes=b"{}")], KEYS))
    assert r.status == "failed"
    assert "429" in r.reason


def test_alpaca_ws_trade_message_is_ok() -> None:
    url = "wss://stream.data.alpaca.markets/v2/iex"
    msgs = ['[{"T":"success","msg":"connected"}]', '[{"T":"t","S":"AAPL","p":187.4}]']
    assert probe_alpaca_ws(make_ctx([], KEYS, ws={url: msgs})).status == "ok"
    assert probe_alpaca_ws(make_ctx([], {}, ws={url: msgs})).status == "skipped"


HTML = b"<!DOCTYPE html><html><body>Use /q/d/l/?s=aapl.us&i=d&apikey=XXXX to download</body></html>"
CSV = b"Date,Open,High,Low,Close,Volume\n2026-01-14,187.1,188.0,186.5,187.9,1000\n"


def test_stooq_html_with_200_is_needs_key_not_ok() -> None:
    routes = [route(STOOQ_URL, body_bytes=HTML, headers={"content-type": "text/html"})]
    r = probe_stooq(make_ctx(routes))
    assert r.status == "needs_key"
    assert any("apikey" in w for w in r.warnings)


def test_stooq_retries_with_key_and_uses_detected_name() -> None:
    routes = [
        route(STOOQ_URL, params={"apikey": "stooq-secret-789"}, body_bytes=CSV),
        route(STOOQ_URL, absent=["apikey"], body_bytes=HTML),
    ]
    r = probe_stooq(make_ctx(routes, {"STOOQ_APIKEY": "stooq-secret-789"}))
    assert r.status == "ok"
    assert "stooq-secret-789" not in r.url
    assert r.observed_columns[0] == "Date"


def test_kraken_ohlc_counts_candles() -> None:
    rows = [
        [1768348800 + 60 * i, "43000", "43010", "42990", "43005", "43002", "1.5", 10]
        for i in range(3)
    ]
    ok = {"error": [], "result": {"XXBTZUSD": rows, "last": 1}}
    r = probe_kraken_ohlc(make_ctx([route(KRAKEN_OHLC, **jbody(ok))]))
    assert r.status == "ok"
    assert r.details["candles"] == 3
    assert r.timestamp_unit == "seconds"
    err = {"error": ["EGeneral:Invalid arguments"], "result": {}}
    assert probe_kraken_ohlc(make_ctx([route(KRAKEN_OHLC, **jbody(err))])).status == "failed"


def test_kraken_trades_page_size() -> None:
    rows = [["43000.1", "0.01", 1768348800.1234, "b", "m", "", 1]] * 4
    body = {"error": [], "result": {"XXBTZUSD": rows, "last": "1"}}
    r = probe_kraken_trades(make_ctx([route(KRAKEN_TRADES, **jbody(body))]))
    assert r.status == "ok"
    assert r.details["page_size"] == 4


def test_kraken_bulk_without_url_is_skipped() -> None:
    r = probe_kraken_bulk(make_ctx([]), url="")
    assert r.status == "skipped"
    assert "no url" in r.reason


def test_kraken_bulk_html_page_is_partial() -> None:
    u = "https://example.test/bulk"
    ctx = make_ctx([route(u, method="HEAD", headers={"content-type": "text/html"})])
    assert probe_kraken_bulk(ctx, url=u).status == "partial"


def test_synthetic_always_ok() -> None:
    assert probe_synthetic(make_ctx([])).status == "ok"
