"""Builders for in-code fixture routes and contexts."""

import hashlib
import io
import json
import zipfile
from collections.abc import Mapping
from datetime import date
from typing import Any

from probe.ctx import Context
from probe.http import FixtureClient

DAY = date(2026, 1, 14)
D = DAY.isoformat()

AGG_URL = f"https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{D}.zip"
KLINES_URL = f"https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-{D}.zip"
ALPACA_URL = "https://data.alpaca.markets/v2/stocks/trades"
STOOQ_URL = "https://stooq.com/q/d/l/"
KRAKEN_OHLC = "https://api.kraken.com/0/public/OHLC"
KRAKEN_TRADES = "https://api.kraken.com/0/public/Trades"

AGG_US = (
    "1,43000.12000000,0.00100000,1,1,1768348800123456,True,True\n"
    "2,43000.50000000,0.00200000,2,2,1768348800223456,False,True\n"
    "3,43001.00000000,0.01000000,3,3,1768348800323456,False,True\n"
    "4,43001.00000000,0.01000000,4,4,1768348800423456,False,True\n"
)
AGG_MS = (
    "1,43000.12000000,0.00100000,1,1,1768348800123,True,True\n"
    "2,43000.50000000,0.00200000,2,2,1768348800223,False,True\n"
)
AGG_HEADER = (
    "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,"
    "is_buyer_maker,is_best_match\n"
)


def make_zip(text: str, name: str = "data.csv") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, text)
    return buf.getvalue()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def route(url: str, **kw: Any) -> dict[str, Any]:
    r: dict[str, Any] = {"method": "GET", "url": url, "status": 200}
    r.update(kw)
    return r


def binance_routes(
    zip_bytes: bytes, *, checksum: str | None = None, url: str = AGG_URL
) -> list[dict[str, Any]]:
    cs = checksum if checksum is not None else sha(zip_bytes)
    name = url.rsplit("/", 1)[1]
    return [
        route(url + ".CHECKSUM", body_bytes=f"{cs}  {name}\n".encode()),
        route(url, body_bytes=zip_bytes),
    ]


def make_ctx(
    routes: list[dict[str, Any]],
    env: Mapping[str, str] | None = None,
    max_mb: float = 50,
    ws: Mapping[str, list[str]] | None = None,
) -> Context:
    client = FixtureClient(routes, ws=dict(ws or {}))
    return Context(
        client=client,
        env=dict(env or {}),
        day=DAY,
        max_bytes=int(max_mb * 1_000_000),
        symbols=30,
        months=12,
    )


def jbody(obj: Any) -> dict[str, Any]:
    return {"body_bytes": json.dumps(obj).encode(), "headers": {"content-type": "application/json"}}
