import gzip
import io
import json
import zipfile
from collections.abc import Iterator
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
from dataset_prep.tickfile import Tick

REAL = Path(__file__).parent / "fixtures" / "binance"
US = 1794268800075986  # 2026-11-10 00:00:00.075986 UTC, from the real sample


def row(
    i: int, price: str = "100.50000000", qty: str = "0.01000000", ts: int = US, maker: str = "False"
) -> list[str]:
    return [str(i), price, qty, str(i * 3), str(i * 3 + 1), str(ts), maker, "True"]


# ------------------------------------------------------------ decimals


@pytest.mark.parametrize(
    ("text", "scaled"),
    [
        ("43000.12000000", 4_300_012_000_000),
        ("0.00000001", 1),
        ("1", 100_000_000),
        ("10", 1_000_000_000),
        ("0.5", 50_000_000),
        ("0.001", 100_000),
        ("123.45", 12_345_000_000),
        ("1.123456780", 112_345_678),  # a ninth digit that is zero loses nothing
        ("75368.41000000", 7_536_841_000_000),
    ],
)
def test_parse_scaled(text: str, scaled: int) -> None:
    assert parse_scaled(text) == scaled


@pytest.mark.parametrize(
    "bad",
    [
        "1.123456789",
        "0.000000001",
        "1.000000001",
        "",
        "abc",
        "-1.5",
        "+1.5",
        "1e-8",
        "1.2.3",
        " 1",
        "1 ",
        ".5",
        "5.",
    ],
)
def test_parse_scaled_rejects_instead_of_rounding(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_scaled(bad)


def test_the_last_digit_is_never_lost() -> None:
    # 67890.12345679 is not representable as a binary fraction
    assert parse_scaled("67890.12345679") == 6_789_012_345_679


# ------------------------------------------------------------ rows to ticks


def convert(rows: list[list[str]], first_seq: int = 1) -> list[Tick]:
    return list(row_ticks("BTCUSDT", rows, "f.csv", first_seq, Tracker()))


def test_microsecond_file_is_kept_and_millisecond_file_is_scaled() -> None:
    assert convert([row(1, ts=US)])[0].ts_us == US
    assert convert([row(1, ts=US // 1000)])[0].ts_us == (US // 1000) * 1000


def test_second_or_nanosecond_timestamps_are_refused() -> None:
    with pytest.raises(AdapterError, match="f.csv:1"):
        convert([row(1, ts=US // 1_000_000)])
    with pytest.raises(AdapterError, match="f.csv:1"):
        convert([row(1, ts=US * 1000)])


def test_mixed_units_inside_one_file_are_refused_with_the_line() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv:3"):
        convert([row(1, ts=US), row(2, ts=US + 1), row(3, ts=US // 1000)])


def test_header_row_is_skipped_only_on_the_first_line() -> None:
    header = [
        "agg_trade_id",
        "price",
        "quantity",
        "first_trade_id",
        "last_trade_id",
        "transact_time",
        "is_buyer_maker",
        "is_best_match",
    ]
    ticks = convert([header, row(1), row(2)])
    assert [t.seq for t in ticks] == [1, 2]
    with pytest.raises(AdapterError, match=r"f\.csv:3"):
        convert([row(1), row(2), header])  # a header in the middle is data corruption


def test_side_follows_the_buyer_maker_flag() -> None:
    assert (
        convert([row(1, maker="True")])[0].side == "sell"
    )  # the buyer was the maker: a sell hit it
    assert convert([row(1, maker="False")])[0].side == "buy"
    assert convert([row(1, maker="true")])[0].side == "sell"
    assert convert([row(1, maker="FALSE")])[0].side == "buy"
    with pytest.raises(AdapterError, match=r"f\.csv:1.*buyer"):
        convert([row(1, maker="maybe")])


def test_nine_decimal_price_is_rejected_with_the_line() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv:2.*price"):
        convert([row(1), row(2, price="100.123456789")])
    with pytest.raises(AdapterError, match=r"f\.csv:1.*qty"):
        convert([row(1, qty="0.000000001")])


def test_zero_price_or_quantity_is_rejected() -> None:
    with pytest.raises(AdapterError):
        convert([row(1, price="0.00000000")])
    with pytest.raises(AdapterError):
        convert([row(1, qty="0")])


def test_wrong_column_count_is_rejected() -> None:
    with pytest.raises(AdapterError, match=r"f\.csv:1.*8 columns"):
        convert([row(1)[:7]])
    with pytest.raises(AdapterError, match=r"8 columns"):
        convert([row(1) + ["x"]])


def test_seq_starts_where_told_and_counts_up_not_the_aggregate_id() -> None:
    ticks = convert([row(900, ts=US), row(901, ts=US), row(902, ts=US + 5)], first_seq=41)
    assert [t.seq for t in ticks] == [41, 42, 43]  # equal timestamps are fine


def test_rows_are_streamed_not_collected() -> None:
    def rows() -> Iterator[list[str]]:
        yield row(1)
        raise RuntimeError("second row was read")

    it = row_ticks("BTCUSDT", rows(), "f.csv", 1)
    assert next(it).seq == 1  # the first tick is out before the second row is touched


# ------------------------------------------------------------ files


def csv_text(rows: list[list[str]]) -> str:
    return "".join(",".join(r) + "\n" for r in rows)


def write_csv(path: Path, rows: list[list[str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(csv_text(rows), encoding="utf-8", newline="\n")
    return path


def write_zip(path: Path, rows: list[list[str]], member: str | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(member or path.name.replace(".zip", ".csv"), csv_text(rows))
    return path


DAY1 = US
DAY2 = US + 86_400_000_000


def test_files_are_found_in_date_order_for_the_right_symbol(tmp_path: Path) -> None:
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11-11.zip", [row(1, ts=DAY2)])
    write_csv(tmp_path / "sub" / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1, ts=DAY1)])
    write_zip(tmp_path / "ETHUSDT-aggTrades-2026-11-10.zip", [row(1, ts=DAY1)])
    (tmp_path / "notes.txt").write_text("x", encoding="utf-8")
    (tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip.CHECKSUM").write_text("x", encoding="utf-8")
    (tmp_path / "BTCUSDT-aggTrades-2026-11-12.zip.part").write_bytes(b"x")
    files = find_files(tmp_path, "BTCUSDT")
    assert [f.name for f in files] == [
        "BTCUSDT-aggTrades-2026-11-10.csv",
        "BTCUSDT-aggTrades-2026-11-11.zip",
    ]


def test_monthly_files_are_found_and_sorted(tmp_path: Path) -> None:
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-02.zip", [row(1, ts=DAY1)])
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-01.zip", [row(1, ts=DAY1)])
    assert [f.name for f in find_files(tmp_path, "BTCUSDT")] == [
        "BTCUSDT-aggTrades-2026-01.zip",
        "BTCUSDT-aggTrades-2026-02.zip",
    ]


def test_the_same_period_twice_is_refused(tmp_path: Path) -> None:
    write_zip(tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip", [row(1)])
    write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1)])
    with pytest.raises(AdapterError, match="2026-11-10"):
        find_files(tmp_path, "BTCUSDT")


def test_symbol_with_no_files_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(AdapterError, match="BTCUSDT"):
        find_files(tmp_path, "BTCUSDT")


def test_a_symbol_that_is_a_prefix_of_another_is_not_confused(tmp_path: Path) -> None:
    write_csv(tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1)])
    write_csv(tmp_path / "BTCUSDTX-aggTrades-2026-11-10.csv", [row(1)])
    assert [f.name for f in find_files(tmp_path, "BTCUSDT")] == ["BTCUSDT-aggTrades-2026-11-10.csv"]


def test_seq_continues_across_files_and_zip_equals_csv(tmp_path: Path) -> None:
    a = write_zip(
        tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip", [row(1, ts=DAY1), row(2, ts=DAY1 + 1)]
    )
    b = write_csv(
        tmp_path / "BTCUSDT-aggTrades-2026-11-11.csv", [row(3, ts=DAY2), row(4, ts=DAY2 + 1)]
    )
    ticks = list(symbol_ticks("BTCUSDT", [a, b]))
    assert [t.seq for t in ticks] == [1, 2, 3, 4]
    assert ticks[2].ts_us == DAY2
    # the same rows as a csv give the same ticks
    c = write_csv(
        tmp_path / "other" / "BTCUSDT-aggTrades-2026-11-10.csv",
        [row(1, ts=DAY1), row(2, ts=DAY1 + 1)],
    )
    assert list(symbol_ticks("BTCUSDT", [c]))[:2] == ticks[:2]


def test_zip_with_two_members_or_none_is_refused(tmp_path: Path) -> None:
    p = tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr("a.csv", csv_text([row(1)]))
        z.writestr("b.csv", csv_text([row(2)]))
    with pytest.raises(AdapterError, match="one"):
        list(symbol_ticks("BTCUSDT", [p]))
    empty = tmp_path / "BTCUSDT-aggTrades-2026-11-11.zip"
    with zipfile.ZipFile(empty, "w"):
        pass
    with pytest.raises(AdapterError):
        list(symbol_ticks("BTCUSDT", [empty]))


def test_a_corrupt_zip_is_an_adapter_error(tmp_path: Path) -> None:
    p = tmp_path / "BTCUSDT-aggTrades-2026-11-10.zip"
    p.write_bytes(b"not a zip")
    with pytest.raises(AdapterError, match="BTCUSDT-aggTrades-2026-11-10.zip"):
        list(symbol_ticks("BTCUSDT", [p]))


def test_errors_name_the_file_and_line(tmp_path: Path) -> None:
    p = write_csv(
        tmp_path / "BTCUSDT-aggTrades-2026-11-10.csv", [row(1), row(2, price="1.123456789")]
    )
    with pytest.raises(AdapterError, match=r"BTCUSDT-aggTrades-2026-11-10\.csv:2"):
        list(symbol_ticks("BTCUSDT", [p]))


# ------------------------------------------------------------ the real sample


def test_first_real_row_converted_by_hand() -> None:
    """Row 1 of the real file: 4110918892,75368.41000000,0.01827000,...,1794268800075986,True,True.
    Worked out here without the adapter: price 75368.41 * 10**8, qty 0.01827 * 10**8, and a
    buyer-maker flag of True means the aggressor sold."""
    first = next(symbol_ticks("BTCUSDT", find_files(REAL, "BTCUSDT")))
    assert first == Tick("BTCUSDT", 1794268800075986, 1, 7_536_841_000_000, 1_827_000, "sell")


def test_real_sample_converts_all_500_rows_in_order() -> None:
    ticks = list(symbol_ticks("BTCUSDT", find_files(REAL, "BTCUSDT")))
    assert len(ticks) == 500
    assert [t.seq for t in ticks] == list(range(1, 501))
    assert all(a.ts_us <= b.ts_us for a, b in zip(ticks, ticks[1:], strict=False))
    assert {t.side for t in ticks} <= {"buy", "sell"}
    assert ticks[-1].ts_us == 1794268858927745
    assert ticks[-1].price == 7_536_729_000_000  # 75367.29


def test_gzip_helper_still_roundtrips() -> None:
    assert gzip.decompress(gzip.compress(b"x")) == b"x"
    assert json.loads(io.StringIO("{}").read()) == {}


# ------------------------------------------------------------ exact repeats (real file)


def _rows(ids: list[int], base_ts: int = US) -> list[list[str]]:
    return [row(i, ts=base_ts + n) for n, i in enumerate(ids)]


def test_an_exact_repeat_of_earlier_rows_is_dropped_and_counted() -> None:
    clean = _rows([1, 2, 3, 4, 5, 6])
    # ids 2 and 3 come again, identical, after 4: as the real file does with blocks of 1000
    with_repeat = [clean[0], clean[1], clean[2], clean[3], clean[1], clean[2], clean[4], clean[5]]
    tr = Tracker()
    got = list(row_ticks("BTCUSDT", with_repeat, "f.csv", 1, tr))
    want = list(row_ticks("BTCUSDT", clean, "f.csv", 1))
    assert got == want  # the same ticks, the same seq: nothing renumbered, nothing lost
    assert tr.duplicates == 2
    assert tr.dup_examples and "f.csv:5" in tr.dup_examples[0]
    assert tr.gaps == 0


def test_a_block_repeated_twice_and_a_repeat_across_files_are_dropped() -> None:
    clean = _rows(list(range(1, 21)))
    tr = Tracker()
    first = clean[:12] + clean[5:12] + clean[5:12]  # ids 6..12 twice more, in one file
    second = clean[8:12] + clean[12:]  # ids 9..12 again at the start of the next file
    got = list(row_ticks("BTCUSDT", first, "a.csv", 1, tr))
    got += list(row_ticks("BTCUSDT", second, "b.csv", len(got) + 1, tr))
    assert [t.seq for t in got] == list(range(1, 21))
    assert len({t.ts_us for t in got}) == 20  # twenty different trades, none twice
    assert tr.duplicates == 14 + 4


def test_a_repeated_id_with_different_content_is_still_an_error() -> None:
    rows = _rows([1, 2, 3, 4])
    changed = row(2, price="999.00000000", ts=US + 1)
    with pytest.raises(AdapterError, match="not an exact repeat"):
        list(row_ticks("BTCUSDT", [*rows, changed], "f.csv", 1, Tracker()))


def test_a_repeat_from_further_back_than_the_window_is_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("dataset_prep.adapters.binance.DUP_WINDOW", 3)
    rows = _rows(list(range(1, 11)))
    with pytest.raises(AdapterError, match="not an exact repeat of a recent trade"):
        list(
            row_ticks("BTCUSDT", [*rows, rows[1]], "f.csv", 1, Tracker())
        )  # id 2 after id 10: 8 rows back


def test_ids_that_go_back_without_being_a_repeat_are_still_refused() -> None:
    rows = _rows([5, 6, 7])
    with pytest.raises(AdapterError, match="not an exact repeat"):
        list(row_ticks("BTCUSDT", [*rows, row(3, ts=US + 9)], "f.csv", 1, Tracker()))


def test_repeats_do_not_disturb_the_gap_count_or_the_time_check() -> None:
    rows = _rows([1, 2, 3, 7, 8])  # ids 4 to 6 are missing: one gap of 3
    tr = Tracker()
    got = list(row_ticks("BTCUSDT", [*rows, rows[3], rows[4]], "f.csv", 1, tr))
    assert len(got) == 5 and tr.gaps == 1 and tr.missing == 3 and tr.duplicates == 2


def test_the_window_stays_small() -> None:
    tr = Tracker()
    rows = _rows(list(range(1, 400_001)))
    for _ in row_ticks("BTCUSDT", rows, "f.csv", 1, tr):
        pass
    assert len(tr.recent) <= 200_000  # a bounded memory, whatever the length of the file
