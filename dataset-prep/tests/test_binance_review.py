"""Tests added after the fresh-context review of the Binance adapter (E2a.2)."""

import json
import zipfile
from decimal import Decimal
from pathlib import Path

import pytest

from dataset_prep.adapters.binance import (
    AdapterError,
    Tracker,
    find_files,
    parse_scaled,
    row_ticks,
    symbol_ticks,
)
from dataset_prep.cli import main

REAL = Path(__file__).parent / "fixtures" / "binance"
US = 1794268800075986  # 2026-11-10 00:00:00.075986 UTC
DAY = 86_400_000_000
HEADER = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
    "is_best_match",
]


def row(i: int, ts: int = US, price: str = "100.50000000", maker: str = "False") -> list[str]:
    return [str(i), price, "0.01000000", str(i), str(i), str(ts), maker, "True"]


def text(rows: list[list[str]]) -> str:
    return "".join(",".join(r) + "\n" for r in rows)


def write_csv(path: Path, rows: list[list[str]], prefix: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(prefix + text(rows), encoding="utf-8", newline="\n")
    return path


def write_zip(path: Path, rows: list[list[str]]) -> Path:
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(path.name.replace(".zip", ".csv"), text(rows))
    return path


def convert(rows: list[list[str]]) -> list[object]:
    return list(row_ticks("BTCUSDT", rows, "f.csv", 1, Tracker()))


# ------------------------------------------------------------ the first row


def test_a_utf8_bom_does_not_eat_the_first_trade(tmp_path: Path) -> None:
    p = write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1), row(2)], prefix="﻿")
    assert [t.seq for t in symbol_ticks("BTCUSDT", [p])] == [1, 2]


def test_a_first_row_that_is_not_a_header_is_an_error_not_skipped() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv:1"):
        convert([["x", "y"], row(1)])
    with pytest.raises(AdapterError, match=r"f\.csv:1"):
        convert([["oops", "1", "1", "1", "1", "1794268800075986", "True", "True"], row(2)])


def test_a_real_header_is_still_skipped() -> None:
    assert len(convert([HEADER, row(1), row(2)])) == 2


def test_a_file_without_trade_rows_is_an_error() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv.*no trade rows"):
        convert([])
    with pytest.raises(AdapterError, match="no trade rows"):
        convert([HEADER])


def test_the_last_column_is_checked_too() -> None:
    r = row(1)
    r[7] = ""
    with pytest.raises(AdapterError, match=r"f\.csv:1.*best-match"):
        convert([r])


def test_non_ascii_digits_are_refused_with_the_line() -> None:
    r = row(1)
    r[5] = "١٢٣" * 5
    with pytest.raises(AdapterError, match=r"f\.csv:1"):
        convert([r])


# ------------------------------------------------------------ ids and time


def test_aggregate_ids_that_go_back_or_repeat_with_other_content_are_refused() -> None:
    for rows in ([row(5), row(4)], [row(5), row(5, price="999.00000000")]):
        with pytest.raises(AdapterError, match=r"f\.csv:2.*aggregate trade id"):
            list(row_ticks("BTCUSDT", rows, "f.csv", 1, Tracker()))


def test_missing_aggregate_ids_are_counted_not_fatal() -> None:
    tr = Tracker()
    ticks = list(row_ticks("BTCUSDT", [row(5), row(6), row(9), row(10), row(20)], "f.csv", 1, tr))
    assert len(ticks) == 5
    assert tr.gaps == 2
    assert "7 to 8" in tr.examples[0]
    assert "f.csv:3" in tr.examples[0]


def test_time_going_back_names_the_file_and_line() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv:2.*ts_us goes back"):
        convert([row(1, ts=US + 10), row(2, ts=US + 5)])


def test_ids_and_time_are_checked_across_files(tmp_path: Path) -> None:
    a = write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1, US), row(2, US + 1)])
    b = write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-11.csv", [row(2, US + DAY)])
    with pytest.raises(
        AdapterError, match=r"BTCUSDT-aggTrades-2026-11-11\.csv:1.*aggregate trade id"
    ):
        list(symbol_ticks("BTCUSDT", [a, b]))
    c = write_csv(tmp_path / "x" / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1, US + DAY // 2)])
    d = write_csv(tmp_path / "x" / "BTCUSDT-aggTrades-2026-11-10b.csv", [row(2, US)])
    with pytest.raises(AdapterError, match=r"10b\.csv:1.*ts_us goes back"):
        list(symbol_ticks("BTCUSDT", [c, d]))


def test_a_file_whose_trades_are_on_another_day_is_refused(tmp_path: Path) -> None:
    p = write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-11.csv", [row(1, US)])  # day 10 in file 11
    with pytest.raises(AdapterError, match=r"2026-11-10.*2026-11-11"):
        list(symbol_ticks("BTCUSDT", [p]))
    q = write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11.csv", [row(1, US), row(2, US + 40 * DAY)])
    with pytest.raises(AdapterError, match="last trade"):
        list(symbol_ticks("BTCUSDT", [q]))


# ------------------------------------------------------------ files


def test_a_monthly_and_a_daily_file_for_the_same_month_are_refused(tmp_path: Path) -> None:
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11.zip", [row(1)])
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip", [row(1)])
    with pytest.raises(AdapterError, match="2026-11"):
        find_files(tmp_path, "BTCUSDT")


def test_an_impossible_date_in_a_file_name_is_refused(tmp_path: Path) -> None:
    write_csv(tmp_path / "BTCUSDT-aggTrades-2026-02-30.csv", [row(1)])
    with pytest.raises(AdapterError, match="2026-02-30"):
        find_files(tmp_path, "BTCUSDT")
    write_csv(tmp_path / "x" / "BTCUSDT-aggTrades-2026-13.csv", [row(1)])
    with pytest.raises(AdapterError, match="2026-13"):
        find_files(tmp_path / "x", "BTCUSDT")


def test_corrupt_deflate_data_is_an_adapter_error_naming_the_file(tmp_path: Path) -> None:
    rows = [row(i, ts=US + i) for i in range(1, 3000)]
    p = write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip", rows)
    raw = bytearray(p.read_bytes())
    mid = len(raw) // 2
    for i in range(mid, mid + 20):
        raw[i] ^= 0xFF
    p.write_bytes(bytes(raw))
    with pytest.raises(AdapterError, match="BTCUSDT-aggTrades-2026-11-10.zip"):
        list(symbol_ticks("BTCUSDT", [p]))


def test_a_truncated_zip_is_an_adapter_error(tmp_path: Path) -> None:
    rows = [row(i, ts=US + i) for i in range(1, 3000)]
    p = write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip", rows)
    p.write_bytes(p.read_bytes()[: len(p.read_bytes()) // 2])
    with pytest.raises(AdapterError, match="BTCUSDT-aggTrades-2026-11-10.zip"):
        list(symbol_ticks("BTCUSDT", [p]))


def test_a_csv_with_bad_utf8_names_the_file(tmp_path: Path) -> None:
    p = tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv"
    p.write_bytes(text([row(1), row(2)]).encode() + b"3,\xff\xfe,1,1,1,1,True,True\n")
    with pytest.raises(
        AdapterError, match=r"BTCUSDT-aggTrades-2026-11-10\.csv: cannot be read at or after line"
    ):
        list(symbol_ticks("BTCUSDT", [p]))


# ------------------------------------------------------------ the real sample, independently


def test_every_trade_of_the_real_sample_matches_an_independent_conversion() -> None:
    """Reparse each raw line with Decimal (none of the adapter's own parsing) and compare."""
    raw = (REAL / "BTCUSDT-aggTrades-2026-11-10.csv").read_text(encoding="utf-8").splitlines()
    ticks = list(symbol_ticks("BTCUSDT", find_files(REAL, "BTCUSDT")))
    assert len(raw) == len(ticks) == 500
    sides = set()
    for i, (line, t) in enumerate(zip(raw, ticks, strict=True), 1):
        f = line.split(",")
        assert t.price == int(Decimal(f[1]) * 10**8)
        assert t.qty == int(Decimal(f[2]) * 10**8)
        assert t.ts_us == int(f[5])
        assert t.side == ("sell" if f[6] == "True" else "buy")
        assert t.seq == i
        sides.add(t.side)
    assert sides == {"buy", "sell"}  # the real data exercises both mappings


def test_the_first_real_buy_row_converted_by_hand() -> None:
    ticks = list(symbol_ticks("BTCUSDT", find_files(REAL, "BTCUSDT")))
    raw = (REAL / "BTCUSDT-aggTrades-2026-11-10.csv").read_text(encoding="utf-8").splitlines()
    i = next(n for n, line in enumerate(raw) if line.split(",")[6] == "False")
    f = raw[i].split(",")
    assert (ticks[i].side, ticks[i].price, ticks[i].qty) == (
        "buy",
        parse_scaled(f[1]),
        parse_scaled(f[2]),
    )
    assert ticks[i].seq == i + 1


# ------------------------------------------------------------ the command


def line(i: int, ts: int) -> str:
    return f"{i},100.50000000,0.01000000,{i},{i},{ts},False,True\n"


def run(root: Path, out: Path, symbols: str = "BTCUSDT") -> int:
    args = ["binance", str(root), "--symbols", symbols, "--out", str(out)]
    return main([*args, "--created-at", "2026-01-01T00:00:00Z"])


def test_missing_trade_ids_are_warned_about_with_a_count(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "in"
    root.mkdir()
    (root / "BTCUSDT-aggTrades-2026-11-10.csv").write_text(
        line(1, US) + line(5, US + 1) + line(9, US + 2), encoding="utf-8"
    )
    assert run(root, tmp_path / "out") == 0
    err = capsys.readouterr().err
    assert "warning" in err
    assert "2 gaps" in err


def test_a_bom_file_converts_every_row(tmp_path: Path) -> None:
    root = tmp_path / "in"
    root.mkdir()
    (root / "BTCUSDT-aggTrades-2026-11-10.csv").write_text(
        "﻿" + line(1, US) + line(2, US + 1), encoding="utf-8"
    )
    assert run(root, tmp_path / "out") == 0
    m = json.loads((tmp_path / "out" / "manifest.json").read_text(encoding="utf-8"))
    assert m["symbols"][0]["files"][0]["rows"] == 2


def test_symbols_with_different_spans_and_mixed_files_are_warned_about(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "in"
    root.mkdir()
    for sym, days in (("BTCUSDT", (10, 11)), ("ETHUSDT", (10,))):
        for n, d in enumerate(days):
            (root / f"{sym}-aggTrades-2026-11-{d}.csv").write_text(
                line(n + 1, US + n * DAY), encoding="utf-8"
            )
    assert run(root, tmp_path / "out", "BTCUSDT,ETHUSDT") == 0
    assert "different" in capsys.readouterr().err
    write_zip(root / "SOLUSDT-aggTrades-2026-10.zip", [row(1, US - 20 * DAY)])
    write_zip(root / "SOLUSDT-aggTrades-2026-11-10.zip", [row(2, US)])
    assert run(root, tmp_path / "out2", "SOLUSDT") == 0
    assert "mixed" in capsys.readouterr().err
