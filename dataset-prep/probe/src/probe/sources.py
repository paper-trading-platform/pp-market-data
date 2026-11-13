"""One probe per source. Each takes the context, makes its requests through `ctx.get`, and
returns a SourceResult. Every URL and limit here is a claim to verify, not a fact."""

import csv
import hashlib
import io
import json
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from probe.ctx import Context, Fetched
from probe.http import RequestFailed
from probe.model import SourceResult
from probe.util import (
    detect_timestamp_unit,
    find_key_param,
    is_html,
    loads,
    looks_like_header,
    mb_per_s,
)

KRAKEN_BULK_URL = (
    ""  # the owner fills in the link from Kraken's "Downloadable historical OHLCVT data"
)
VISION = "https://data.binance.vision/data/spot/daily"
SYMBOL = "BTCUSDT"
AGG_NAMES = [
    "agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id",
    "transact_time", "is_buyer_maker", "is_best_match",
]  # fmt: skip
KLINE_NAMES = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_volume", "trades", "taker_buy_base", "taker_buy_quote", "ignore",
]  # fmt: skip
SAMPLE_BYTES = 65536
GEOBLOCK = (451, 403)


def _res(sid: str, plan: str, status: Any = "failed", **kw: Any) -> SourceResult:
    return SourceResult(id=sid, plan=plan, status=status, **kw)


def _rate_notes(f: Fetched) -> list[str]:
    return [
        f"{k}: {v}"
        for k, v in sorted(f.resp.headers.items())
        if "ratelimit" in k or "used-weight" in k
    ]


def _timing(r: SourceResult, f: Fetched) -> None:
    r.latency_ms = round(f.resp.elapsed_ms, 1)
    r.bytes = len(f.resp.body)
    r.mb_per_s = mb_per_s(r.bytes, f.resp.elapsed_ms)


# ---------------------------------------------------------------- Plan A: Binance


def _binance_archive(
    ctx: Context, sid: str, url: str, ts_col: int, names: list[str]
) -> SourceResult:
    r = _res(sid, "A", url=url)
    cs = ctx.get(url + ".CHECKSUM")
    if cs.resp.status != 200:
        r.reason = f"checksum file: HTTP {cs.resp.status}"
        if cs.resp.status in GEOBLOCK:
            r.status = "geoblocked"
        return r
    parts = cs.resp.body.decode("utf-8", "replace").split()
    expected = parts[0].lower() if parts else ""
    if len(expected) != 64:
        r.reason = "checksum file is not a SHA-256 line"
        return r
    size = 0
    try:
        head = ctx.get(url, method="HEAD")
        if head.resp.status == 200:
            size = int(head.resp.headers.get("content-length", "0") or 0)
    except (RequestFailed, ValueError):
        size = 0
    r.details["archive_bytes"] = size
    if size and size > ctx.remaining:
        r.status = "partial"
        r.details["budget_hit"] = True  # the run stops here and says so in both reports
        r.reason = (
            f"archive is {size / 1e6:.1f} MB, more than the {ctx.remaining / 1e6:.1f} MB "
            "left of --max-mb; checksum file reachable, archive not downloaded"
        )
        return r
    z = ctx.get(url)
    _timing(r, z)
    if z.resp.status != 200:
        r.reason = f"archive: HTTP {z.resp.status}"
        r.status = "geoblocked" if z.resp.status in GEOBLOCK else "failed"
        return r
    got = hashlib.sha256(z.resp.body).hexdigest()
    if got != expected:
        r.reason = f"checksum mismatch: expected {expected[:12]}..., got {got[:12]}..."
        return r
    try:
        with zipfile.ZipFile(io.BytesIO(z.resp.body)) as zf:
            with zf.open(zf.namelist()[0]) as fh:
                raw = fh.read(SAMPLE_BYTES)
    except (zipfile.BadZipFile, IndexError):
        r.reason = "archive is not a readable zip"
        return r
    lines = raw.decode("utf-8", "replace").splitlines()
    if len(raw) == SAMPLE_BYTES and lines:
        lines = lines[:-1]  # the last line may be cut
    rows = [row for row in csv.reader(lines) if row]
    r.details["bytes_per_symbol_day"] = r.bytes
    if not rows:
        r.status = "partial"
        r.reason = "archive has no rows"
        return r
    has_header = looks_like_header(rows[0])
    data = rows[1:] if has_header else rows
    r.details["has_header"] = has_header
    if has_header:
        r.observed_columns = rows[0]
    elif len(rows[0]) == len(names):
        r.observed_columns = names
        r.warnings.append("no header row; column names taken from the Binance docs")
    else:
        r.observed_columns = [f"col{i}" for i in range(len(rows[0]))]
        r.warnings.append("no header row and an unexpected column count")
    if not data:
        r.status = "partial"
        r.reason = "header only, no data rows"
        return r
    r.sample_rows = [list(x) for x in data[:3]]
    try:
        r.timestamp_unit = detect_timestamp_unit(int(data[0][ts_col]))
    except (ValueError, IndexError):
        r.warnings.append("timestamp column is not an integer")
    r.status = "ok"
    return r


def _day_str(ctx: Context) -> str:
    return ctx.day.isoformat()


def probe_binance_daily(ctx: Context) -> SourceResult:
    url = f"{VISION}/aggTrades/{SYMBOL}/{SYMBOL}-aggTrades-{_day_str(ctx)}.zip"
    return _binance_archive(ctx, "binance_daily", url, 5, AGG_NAMES)


def probe_binance_klines(ctx: Context) -> SourceResult:
    url = f"{VISION}/klines/{SYMBOL}/1m/{SYMBOL}-1m-{_day_str(ctx)}.zip"
    r = _binance_archive(ctx, "binance_klines", url, 0, KLINE_NAMES)
    r.plan = "C"
    return r


def _binance_rest(ctx: Context, sid: str, url: str) -> SourceResult:
    r = _res(sid, "A")
    f = ctx.get(url, params={"symbol": SYMBOL, "limit": "5"})
    r.url = f.url
    _timing(r, f)
    r.rate_limit_notes = _rate_notes(f)
    s = f.resp.status
    if s in GEOBLOCK:
        r.status = "geoblocked"
        r.reason = f"HTTP {s}: blocked in this region"
        return r
    if s != 200:
        r.reason = f"HTTP {s}"
        return r
    rows = loads(f.resp.body)
    if not isinstance(rows, list) or not rows:
        r.status = "partial"
        r.reason = "no trades returned"
        return r
    r.observed_columns = list(rows[0])
    r.sample_rows = [[str(v) for v in x.values()] for x in rows[:3]]
    if str(rows[0].get("T", "")).isdigit():
        r.timestamp_unit = detect_timestamp_unit(int(rows[0]["T"]))
    r.status = "ok"
    return r


def probe_binance_rest_vision(ctx: Context) -> SourceResult:
    return _binance_rest(
        ctx, "binance_rest_vision", "https://data-api.binance.vision/api/v3/aggTrades"
    )


def probe_binance_rest_api(ctx: Context) -> SourceResult:
    return _binance_rest(ctx, "binance_rest_api", "https://api.binance.com/api/v3/aggTrades")


def probe_binance_ws(ctx: Context) -> SourceResult:
    url = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"
    r = _res("binance_ws", "A", url=url)
    msgs = ctx.client.ws_collect(url, [], 5, 15)
    r.bytes = sum(len(m) for m in msgs)
    r.details["messages"] = len(msgs)
    if not msgs:
        r.reason = "no messages within 15 s"
        return r
    first = loads(msgs[0])
    r.observed_columns = list(first) if isinstance(first, dict) else []
    r.sample_rows = [[m[:200]] for m in msgs[:3]]
    if isinstance(first, dict) and str(first.get("T", "")).isdigit():
        r.timestamp_unit = detect_timestamp_unit(int(first["T"]))
    if len(msgs) < 5:
        r.status = "partial"
        r.reason = f"only {len(msgs)} of 5 messages"
    else:
        r.status = "ok"
    return r


# ---------------------------------------------------------------- Plan B: Alpaca

ALPACA_URL = "https://data.alpaca.markets/v2/stocks/trades"
ALPACA_KEYS = ("APCA_API_KEY_ID", "APCA_API_SECRET_KEY")
ALPACA_PAGES = 5


def probe_alpaca_rest(ctx: Context) -> SourceResult:
    r = _res("alpaca_rest", "B", url=ALPACA_URL)
    if not ctx.has_keys(ALPACA_KEYS):
        r.status = "skipped"
        r.reason = "no key: set APCA_API_KEY_ID and APCA_API_SECRET_KEY"
        return r
    secret = {
        "APCA-API-KEY-ID": ctx.key(ALPACA_KEYS[0]) or "",
        "APCA-API-SECRET-KEY": ctx.key(ALPACA_KEYS[1]) or "",
    }
    base = {
        "symbols": "AAPL",
        "feed": "iex",
        "start": f"{ctx.day.isoformat()}T00:00:00Z",
        "end": f"{(ctx.day + timedelta(days=1)).isoformat()}T00:00:00Z",
        "limit": "1000",
    }
    token: str | None = None
    pages = trades = 0
    total_ms = 0.0
    first: dict[str, Any] | None = None
    sample: list[list[str]] = []
    for _ in range(ALPACA_PAGES):
        params = dict(base)
        if token:
            params["page_token"] = token
        f = ctx.get(ALPACA_URL, params=params, secret_headers=secret)
        s = f.resp.status
        if s in (401, 403):
            r.reason = f"HTTP {s}: keys rejected or the plan has no access to this feed"
            return r
        if s == 429:
            r.reason = "HTTP 429: rate limited"
            return r
        if s != 200:
            r.reason = f"HTTP {s}"
            return r
        if pages == 0:
            r.rate_limit_notes = _rate_notes(f)
        pages += 1
        r.bytes += len(f.resp.body)
        total_ms += f.resp.elapsed_ms
        body = loads(f.resp.body)
        raw = body.get("trades") or {}
        rows: list[dict[str, Any]] = (
            [t for lst in raw.values() for t in lst] if isinstance(raw, dict) else list(raw)
        )
        trades += len(rows)
        if rows and first is None:
            first = rows[0]
        sample += [
            [str(x.get("t")), str(x.get("p")), str(x.get("s"))] for x in rows[: 3 - len(sample)]
        ]
        token = body.get("next_page_token")
        if not token:
            break
    r.latency_ms = round(total_ms / max(pages, 1), 1)
    r.mb_per_s = mb_per_s(r.bytes, total_ms)
    r.details.update(
        pages=pages, day_trades=trades, bytes_per_trade=(r.bytes // trades) if trades else 0
    )
    r.sample_rows = sample
    if first:
        r.observed_columns = list(first)
        if isinstance(first.get("t"), str):
            r.timestamp_unit = "rfc3339"
    r.warnings.append(
        "free plan is IEX only (one exchange): trade counts look low and a replay of real "
        "stock ticks would be thin"
    )
    limit = next(
        (n.split(": ", 1)[1] for n in r.rate_limit_notes if n.startswith("x-ratelimit-limit")), ""
    )
    if limit and limit != "200":
        r.warnings.append(f"observed rate limit {limit} per minute, documented 200")
    if token:
        r.warnings.append(f"day not fully paged after {ALPACA_PAGES} pages; real count is higher")
    if trades == 0:
        r.status = "partial"
        r.reason = "no trades returned for that day"
    else:
        r.status = "ok"
    return r


def probe_alpaca_ws(ctx: Context) -> SourceResult:
    url = "wss://stream.data.alpaca.markets/v2/iex"
    r = _res("alpaca_ws", "B", url=url)
    if not ctx.has_keys(ALPACA_KEYS):
        r.status = "skipped"
        r.reason = "no key: set APCA_API_KEY_ID and APCA_API_SECRET_KEY"
        return r
    auth = json.dumps(
        {"action": "auth", "key": ctx.key(ALPACA_KEYS[0]), "secret": ctx.key(ALPACA_KEYS[1])}
    )
    sub = json.dumps({"action": "subscribe", "trades": ["AAPL", "MSFT", "SPY"]})
    raw = ctx.client.ws_collect(url, [auth, sub], 5, 15)
    r.bytes = sum(len(m) for m in raw)
    msgs: list[dict[str, Any]] = []
    for m in raw:
        data = loads(m)
        msgs += data if isinstance(data, list) else [data]
    r.sample_rows = [[ctx.redact(json.dumps(m))[:200]] for m in msgs[:3]]
    r.details["messages"] = len(msgs)
    errors = [str(m.get("msg", "error")) for m in msgs if m.get("T") == "error"]
    if errors:
        r.reason = "stream error: " + ctx.redact("; ".join(errors))
    elif any(m.get("T") == "t" for m in msgs):
        r.status = "ok"
    elif msgs:
        r.status = "partial"
        r.reason = "connected, but no trades arrived (market closed?)"
    else:
        r.reason = "no messages within 15 s"
    return r


# ---------------------------------------------------------------- Plan C: bar sources


def _kraken(
    ctx: Context, sid: str, url: str, params: dict[str, str], columns: list[str], key: str
) -> SourceResult:
    r = _res(sid, "C")
    f = ctx.get(url, params=params)
    r.url = f.url
    _timing(r, f)
    r.rate_limit_notes = _rate_notes(f)
    if f.resp.status != 200:
        r.reason = f"HTTP {f.resp.status}"
        return r
    body = loads(f.resp.body)
    if body.get("error"):
        r.reason = "; ".join(map(str, body["error"]))
        return r
    result = body.get("result", {})
    rows = next((v for k, v in result.items() if k != "last" and isinstance(v, list)), [])
    r.details[key] = len(rows)
    if not rows:
        r.status = "partial"
        r.reason = "no rows returned"
        return r
    r.observed_columns = columns
    r.sample_rows = [[str(v) for v in row] for row in rows[:3]]
    r.timestamp_unit = detect_timestamp_unit(int(float(rows[0][0 if key == "candles" else 2])))
    r.status = "ok"
    return r


def probe_kraken_ohlc(ctx: Context) -> SourceResult:
    cols = ["time", "open", "high", "low", "close", "vwap", "volume", "count"]
    r = _kraken(
        ctx, "kraken_ohlc", "https://api.kraken.com/0/public/OHLC",
        {"pair": "XBTUSD", "interval": "1"}, cols, "candles",
    )  # fmt: skip
    if r.status == "ok":
        r.rate_limit_notes.append(f"one call returned {r.details['candles']} candles")
    return r


def probe_kraken_trades(ctx: Context) -> SourceResult:
    cols = ["price", "volume", "time", "side", "type", "misc", "id"]
    r = _kraken(
        ctx, "kraken_trades", "https://api.kraken.com/0/public/Trades",
        {"pair": "XBTUSD"}, cols, "page_size",
    )  # fmt: skip
    if r.status == "ok":
        r.rate_limit_notes.append(f"one call returned {r.details['page_size']} trades")
    return r


def probe_kraken_bulk(ctx: Context, url: str = KRAKEN_BULK_URL) -> SourceResult:
    r = _res("kraken_bulk", "C", url=url)
    if not url:
        r.status = "skipped"
        r.reason = "no url: set KRAKEN_BULK_URL in probe/sources.py"
        return r
    f = ctx.get(url, method="HEAD")
    _timing(r, f)
    ctype = f.resp.headers.get("content-type", "")
    r.bytes = int(f.resp.headers.get("content-length", "0") or 0)
    if f.resp.status != 200:
        r.reason = f"HTTP {f.resp.status}"
    elif is_html(b"", ctype):
        r.status = "partial"
        r.reason = "an HTML page, not a file: probably browser-only"
    else:
        r.status = "ok"
    return r


STOOQ_URL = "https://stooq.com/q/d/l/"


def _stooq_csv(r: SourceResult, f: Fetched) -> SourceResult:
    rows = [row for row in csv.reader(io.StringIO(f.resp.body.decode("utf-8", "replace"))) if row]
    if not rows:
        r.status, r.reason = "partial", "empty answer"
        return r
    r.observed_columns = rows[0]
    r.sample_rows = rows[1:4]
    r.details["rows_in_answer"] = len(rows) - 1
    if len(rows) < 2:
        r.status, r.reason = "partial", "header only"
    else:
        r.status = "ok"
    return r


def probe_stooq(ctx: Context) -> SourceResult:
    r = _res("stooq", "C")
    params = {"s": "aapl.us", "i": "d"}
    f = ctx.get(STOOQ_URL, params=params)
    r.url = f.url
    _timing(r, f)
    ctype = f.resp.headers.get("content-type", "")
    if not is_html(f.resp.body, ctype):
        return _stooq_csv(r, f) if f.resp.status == 200 else _with(r, f"HTTP {f.resp.status}")
    r.status = "needs_key"
    r.reason = "an HTML page instead of CSV (downloads now need an API key)"
    name = find_key_param(f.resp.body.decode("utf-8", "replace"))
    if name:
        r.warnings.append(f"the page names the key parameter {name}")
    else:
        r.warnings.append("could not find the key parameter name in the page; not guessing")
    key = ctx.key("STOOQ_APIKEY")
    if key and name:
        f2 = ctx.get(STOOQ_URL, params=params, secret_params={name: key})
        _timing(r, f2)
        if not is_html(f2.resp.body, f2.resp.headers.get("content-type", "")):
            r.warnings.append(f"retried with STOOQ_APIKEY as parameter {name}: worked")
            return _stooq_csv(r, f2)
        r.reason = "still HTML with the key: the key was rejected or the parameter name is wrong"
    elif not key:
        r.reason += "; STOOQ_APIKEY not set"
    return r


def _with(r: SourceResult, reason: str) -> SourceResult:
    r.reason = reason
    return r


def _keyed(ctx: Context, sid: str, env: str, url: str, **req: dict[str, str]) -> SourceResult:
    r = _res(sid, "C", url=url)
    if not ctx.key(env):
        r.status, r.reason = "skipped", f"no key: set {env}"
        return r
    key = ctx.key(env) or ""
    secret_headers = {k: v.replace("{key}", key) for k, v in req.get("secret_headers", {}).items()}
    secret_params = {k: v.replace("{key}", key) for k, v in req.get("secret_params", {}).items()}
    f = ctx.get(
        url, params=req.get("params"), secret_params=secret_params, secret_headers=secret_headers
    )
    r.url = f.url
    _timing(r, f)
    r.rate_limit_notes = _rate_notes(f)
    s = f.resp.status
    if s != 200:
        r.reason = f"HTTP {s}" + (": key rejected" if s in (401, 403) else "")
        return r
    body = loads(f.resp.body)
    notes = (
        [
            str(body[k])
            for k in ("Note", "Information", "message", "error")
            if isinstance(body, dict) and k in body
        ]
        if isinstance(body, dict)
        else []
    )
    r.rate_limit_notes += [ctx.redact(n)[:200] for n in notes]
    r.status = "partial" if notes else "ok"
    if notes:
        r.reason = "the provider sent a notice instead of data (see the notes)"
    return r


def probe_tiingo(ctx: Context) -> SourceResult:
    return _keyed(
        ctx, "tiingo", "TIINGO_API_KEY", "https://api.tiingo.com/tiingo/daily/aapl/prices",
        params={"startDate": ctx.day.isoformat()},
        secret_headers={"Authorization": "Token {key}"},
    )  # fmt: skip


def probe_polygon(ctx: Context) -> SourceResult:
    d = ctx.day.isoformat()
    return _keyed(
        ctx, "polygon", "POLYGON_API_KEY",
        f"https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/{d}/{d}",
        secret_params={"apiKey": "{key}"},
    )  # fmt: skip


def probe_alphavantage(ctx: Context) -> SourceResult:
    return _keyed(
        ctx, "alphavantage", "ALPHAVANTAGE_API_KEY", "https://www.alphavantage.co/query",
        params={"function": "TIME_SERIES_DAILY", "symbol": "AAPL"},
        secret_params={"apikey": "{key}"},
    )  # fmt: skip


# ---------------------------------------------------------------- Plan D


def probe_synthetic(ctx: Context) -> SourceResult:  # noqa: ARG001
    return _res("synthetic", "D", "ok", reason="the guaranteed fallback (E2a.5); nothing to probe")


# ---------------------------------------------------------------- registry


@dataclass(frozen=True)
class Source:
    id: str
    plan: str
    group: str  # "default", "live" or "extras"
    fn: Callable[[Context], SourceResult]
    keys: tuple[str, ...] = ()  # required: the source is skipped without them
    optional_keys: tuple[str, ...] = ()


SOURCES: list[Source] = [
    Source("binance_daily", "A", "default", probe_binance_daily),
    Source("binance_klines", "C", "default", probe_binance_klines),
    Source("binance_rest_vision", "A", "default", probe_binance_rest_vision),
    Source("binance_rest_api", "A", "default", probe_binance_rest_api),
    Source("binance_ws", "A", "live", probe_binance_ws),
    Source("alpaca_rest", "B", "default", probe_alpaca_rest, keys=ALPACA_KEYS),
    Source("alpaca_ws", "B", "live", probe_alpaca_ws, keys=ALPACA_KEYS),
    Source("kraken_ohlc", "C", "default", probe_kraken_ohlc),
    Source("kraken_trades", "C", "default", probe_kraken_trades),
    Source("kraken_bulk", "C", "default", probe_kraken_bulk),
    Source("stooq", "C", "default", probe_stooq, optional_keys=("STOOQ_APIKEY",)),
    Source("tiingo", "C", "extras", probe_tiingo, keys=("TIINGO_API_KEY",)),
    Source("polygon", "C", "extras", probe_polygon, keys=("POLYGON_API_KEY",)),
    Source("alphavantage", "C", "extras", probe_alphavantage, keys=("ALPHAVANTAGE_API_KEY",)),
    Source("synthetic", "D", "default", probe_synthetic),
]
BY_ID = {s.id: s for s in SOURCES}
