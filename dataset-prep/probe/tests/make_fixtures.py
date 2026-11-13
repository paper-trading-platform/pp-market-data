"""Regenerates tests/fixtures. Everything is synthetic, shaped like the real answers
(data.binance.vision archives, Kraken and Binance REST JSON, a Stooq HTML page).
Run: uv run python -m tests.make_fixtures"""

import json
from pathlib import Path
from typing import Any

from .helpers import (
    AGG_URL,
    AGG_US,
    ALPACA_URL,
    KLINES_URL,
    KRAKEN_OHLC,
    KRAKEN_TRADES,
    STOOQ_URL,
    D,
    make_zip,
    sha,
)

OUT = Path(__file__).parent / "fixtures"
KLINES = "".join(
    f"{1768348800000000 + i * 60_000_000},43000.00,43010.00,42990.00,43005.00,1.5,"
    f"{1768348859999999 + i * 60_000_000},64500.00,10,0.7,30000.00,0\n"
    for i in range(5)
)


def main() -> None:
    OUT.mkdir(exist_ok=True)
    routes: list[dict[str, Any]] = []
    for url, text, name in ((AGG_URL, AGG_US, "aggtrades"), (KLINES_URL, KLINES, "klines")):
        z = make_zip(text)
        (OUT / f"{name}.zip").write_bytes(z)
        file_name = url.rsplit("/", 1)[1]
        routes.append({"url": url + ".CHECKSUM", "body_text": f"{sha(z)}  {file_name}\n"})
        routes.append({"url": url, "body_file": f"{name}.zip"})
    js = {"headers": {"content-type": "application/json"}}
    vision_rows = [
        {
            "a": 1,
            "p": "43000.12000000",
            "q": "0.00100000",
            "f": 1,
            "l": 1,
            "T": 1768348800123,
            "m": True,
            "M": True,
        }
    ]
    routes += [
        {
            "url": "https://data-api.binance.vision/api/v3/aggTrades",
            "body_text": json.dumps(vision_rows),
            **js,
        },
        {"url": "https://api.binance.com/api/v3/aggTrades", "status": 451, "body_text": "{}"},
        {"url": ALPACA_URL, "status": 401, "body_text": '{"message":"forbidden"}', **js},
        {
            "url": STOOQ_URL,
            "headers": {"content-type": "text/html"},
            "body_text": "<!DOCTYPE html><html><body>"
            "Download needs /q/d/l/?s=aapl.us&i=d&apikey=...</body></html>",
        },
    ]
    candles = [
        [1768348800 + 60 * i, "43000.0", "43010.0", "42990.0", "43005.0", "43002.0", "1.5", 10]
        for i in range(3)
    ]
    trades = [["43000.10000", "0.01000000", 1768348800.1234, "b", "m", "", 1 + i] for i in range(4)]
    routes += [
        {
            "url": KRAKEN_OHLC,
            "body_text": json.dumps({"error": [], "result": {"XXBTZUSD": candles, "last": 1}}),
            **js,
        },
        {
            "url": KRAKEN_TRADES,
            "body_text": json.dumps({"error": [], "result": {"XXBTZUSD": trades, "last": "1"}}),
            **js,
        },
    ]
    agg = json.dumps(
        {"e": "aggTrade", "a": 1, "p": "43000.12", "q": "0.001", "T": 1768348800123, "m": True}
    )
    spec = {
        "_note": "synthetic fixtures, regenerate with: uv run python -m tests.make_fixtures",
        "date": D,
        "routes": routes,
        "ws": {
            "wss://stream.binance.com:9443/ws/btcusdt@aggTrade": [agg] * 5,
            "wss://stream.data.alpaca.markets/v2/iex": ['[{"T":"success","msg":"connected"}]'],
        },
    }
    (OUT / "routes.json").write_text(json.dumps(spec, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
