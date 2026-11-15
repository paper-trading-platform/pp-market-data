"""Tests added after the fresh-context review of the dataset check (E2a.6)."""

import json
import shutil
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dataset_prep.check import Row, _scaled, check_dataset, check_rows
from dataset_prep.cli import main
from dataset_prep.tickfile import DAY_US

from .conftest_helpers import rewrite_file, rewrite_manifest

DAY0 = 20_089 * DAY_US  # 2025-01-01 00:00:00 UTC
P, Q = 100_00000000, 1_00000000
HOUR = 3_600_000_000


def r(ts: int, seq: int, price: int = P, qty: int = Q) -> Row:
    return Row(ts, seq, price, qty)


def run(capsys: pytest.CaptureFixture[str], root: Path, *extra: str) -> tuple[int, str, str]:
    code = main(["check", str(root), *extra])
    cap = capsys.readouterr()
    return code, cap.out, cap.err


# ------------------------------------------------------------ a corrupt timestamp


@pytest.mark.parametrize("ts", [10**17, 10**19, -(10**17), 10**30])
def test_a_corrupt_timestamp_is_reported_not_a_hang_or_a_crash(ts: int) -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), r(ts, 2), r(DAY0 + 1, 3)])
    assert rep.errors() != []  # the row that is out of place is an error
    assert isinstance(rep.to_dict()["last_ts_iso"], str)  # printable whatever the value


def test_missing_days_are_counted_arithmetically_and_only_five_are_named() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), r(DAY0 + 1000 * DAY_US, 2)], max_gap_us=10**30)
    assert rep.days == 2
    assert rep.missing_day_count == 999
    assert len(rep.missing_days) == 5


def test_a_bad_future_row_does_not_hide_the_days_that_follow() -> None:
    rows = [r(DAY0, 1), r(DAY0 + 400 * DAY_US, 2), r(DAY0 + 5 * DAY_US, 3), r(DAY0 + 8 * DAY_US, 4)]
    rep = check_rows("BTCUSDT", rows, max_gap_us=10**30)
    assert rep.days == 4  # days 0, 5, 8 and 400 all have a tick
    assert rep.missing_day_count == 401 - 4
    assert rep.missing_days[:4] == ["2025-01-02", "2025-01-03", "2025-01-04", "2025-01-05"]


# ------------------------------------------------------------ one defect, one count


def test_two_rows_swapped_in_seq_count_as_one_gap_and_one_disorder() -> None:
    rows = [r(DAY0 + i, s) for i, s in enumerate([1, 2, 4, 3, 5])]
    rep = check_rows("BTCUSDT", rows)
    assert (rep.seq_gaps, rep.out_of_order) == (1, 1)


def test_a_dip_in_time_that_comes_back_is_one_disorder_and_no_false_silence() -> None:
    rows = [r(DAY0 + 10, 1), r(DAY0 + 11, 2), r(DAY0 - 2 * HOUR, 3), r(DAY0 + 12, 4)]
    rep = check_rows("BTCUSDT", rows, max_gap_us=HOUR)
    assert rep.out_of_order == 1
    assert rep.time_gaps == 0
    assert rep.seq_gaps == 0  # the dip row's seq (3) still counts, so seq 4 is no gap


def test_a_rewound_stretch_counts_every_repeated_row() -> None:
    rows = [r(DAY0 + i, s) for i, s in enumerate([1, 2, 3, 1, 2, 3, 4])]
    rep = check_rows("BTCUSDT", rows)
    assert rep.out_of_order == 3
    assert rep.seq_gaps == 0


def test_a_garbage_row_fails_the_verdict_whatever_the_exact_counts() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0 + 10, 1), r(DAY0 + 5, 9), r(DAY0 + 11, 2)])
    assert rep.out_of_order >= 1
    assert rep.errors() != []


# ------------------------------------------------------------ the _scaled parser


@given(st.integers(min_value=0, max_value=10**15), st.integers(min_value=0, max_value=10**8 - 1))
def test_the_fast_path_equals_exact_decimal_arithmetic(whole: int, frac: int) -> None:
    text = f"{whole}.{frac:08d}"
    assert _scaled(text) == int(Decimal(text) * 10**8)


@pytest.mark.parametrize(
    "text",
    [
        "5",
        "5.5",
        "0.1",
        "-3.25",
        "-0.00000001",
        "0.123456789",
        "12.3456789012",
        "007.50000000",
        "-0",
    ],
)
def test_the_slow_path_matches_decimal_truncated_toward_zero(text: str) -> None:
    want = int((Decimal(text) * 10**8).to_integral_value(rounding=ROUND_DOWN))
    assert _scaled(text) == want


@pytest.mark.parametrize(
    "bad", ["", "abc", "1.2.3", "--1", "+1.5", "1e5", " 1", "1_0", "٣.00000000", "."]
)
def test_garbage_is_refused(bad: str) -> None:
    with pytest.raises(ValueError):
        _scaled(bad)


# ------------------------------------------------------------ files and manifests


def test_an_unreadable_or_missing_file_is_an_error_even_without_the_format_check(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-02.csv.gz").write_bytes(b"not gzip")
    (valid_copy / "ETHUSDT" / "ETHUSDT-2026-01-03.csv.gz").unlink()
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1
    data = json.loads(out)
    text = " ".join(e for s in data["symbols"] for e in s["errors"])
    assert "BTCUSDT-2026-01-02.csv.gz" in text
    assert "ETHUSDT-2026-01-03.csv.gz" in text


def test_a_dataset_with_no_symbols_fails_even_without_the_format_check(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def empty(m: dict[str, Any]) -> None:
        m["symbols"] = []

    rewrite_manifest(valid_copy, empty)
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1
    assert json.loads(out)["structure_problems"]


@pytest.mark.parametrize("symbols", ['"x"', "{}", "[1, null]"])
def test_a_manifest_whose_symbols_are_not_a_list_of_objects_fails(
    valid_copy: Path, capsys: pytest.CaptureFixture[str], symbols: str
) -> None:
    manifest = json.loads((valid_copy / "manifest.json").read_text(encoding="utf-8"))
    manifest["symbols"] = json.loads(symbols)
    (valid_copy / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    code, _, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1


def test_a_symbol_with_no_files_or_no_rows_fails(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def no_files(m: dict[str, Any]) -> None:
        m["symbols"][0]["files"] = []

    rewrite_manifest(valid_copy, no_files)
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1
    first = json.loads(out)["symbols"][0]
    assert first["rows"] == 0
    assert any("no rows" in e for e in first["errors"])


def test_a_malformed_file_list_is_reported_not_raised(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def malformed(m: dict[str, Any]) -> None:
        m["symbols"][0]["files"] = [3, "x"]

    rewrite_manifest(valid_copy, malformed)
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1
    assert any("malformed" in e for e in json.loads(out)["symbols"][0]["errors"])


def test_files_listed_in_reverse_date_order_are_still_read_in_date_order(valid_copy: Path) -> None:
    clean = check_dataset(valid_copy, format_check=False).to_dict()

    def reverse(m: dict[str, Any]) -> None:
        for s in m["symbols"]:
            s["files"].reverse()

    rewrite_manifest(valid_copy, reverse)
    assert check_dataset(valid_copy, format_check=False).to_dict() == {
        **clean,
        "dataset": clean["dataset"],
    }


def test_a_row_with_the_wrong_column_count_is_counted_as_unparsed(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def cut(t: str) -> str:
        lines = t.split("\n")
        lines[5] = "BTCUSDT,1767312004000000,5"
        return "\n".join(lines)

    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", cut)
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 1
    first = json.loads(out)["symbols"][0]
    assert first["unparsed"] == 1
    assert first["rows"] == 39


def test_crlf_lines_are_read_like_lf_lines(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", lambda t: t.replace("\n", "\r\n"))
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 0  # the content is fine; only the format check objects to CRLF
    assert json.loads(out)["symbols"][0]["rows"] == 40
    code, out, _ = run(capsys, valid_copy, "--json")
    assert code == 1
    assert any("CRLF" in p for p in json.loads(out)["format_problems"])


# ------------------------------------------------------------ jobs, flags and exact counts


def test_two_jobs_agree_with_one_on_a_dataset_with_defects(valid_copy: Path) -> None:
    rewrite_file(
        valid_copy,
        "BTCUSDT/BTCUSDT-2026-01-02.csv.gz",
        lambda t: t.replace("95000.00000000", "0.00000000", 1),
    )
    one = check_dataset(valid_copy, jobs=1).to_dict()
    two = check_dataset(valid_copy, jobs=2).to_dict()
    assert one == two
    assert one["errors"] >= 1


@pytest.mark.parametrize(
    "flags",
    [
        ["--max-gap-minutes", "inf"],
        ["--max-gap-minutes", "nan"],
        ["--max-gap-minutes", "0"],
        ["--max-gap-minutes", "-5"],
        ["--jobs", "0"],
    ],
)
def test_bad_flag_values_exit_one_with_an_error_line(
    valid_dir: Path, capsys: pytest.CaptureFixture[str], flags: list[str]
) -> None:
    code, _, err = run(capsys, valid_dir, *flags)
    assert code == 1
    assert err.startswith("error:")


def test_each_planted_defect_is_counted_exactly(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def swap(t: str) -> str:
        lines = t.split("\n")
        lines[3] = lines[3].replace("1767312002000000", "1767312004000000")
        lines[4] = lines[4].replace("1767312003000000", "1767312001000000")
        return "\n".join(lines)

    cases: dict[str, tuple[Any, dict[str, int]]] = {
        "out_of_order": (swap, {"out_of_order": 1, "seq_gaps": 0, "duplicates": 0}),
        "price": (
            lambda t: t.replace("95000.00000000", "0.00000000", 1),
            {"non_positive_price": 1, "non_positive_qty": 0},
        ),
        "qty": (
            lambda t: t.replace("1.00000000,unknown", "0.00000000,unknown", 1),
            {"non_positive_qty": 1, "non_positive_price": 0},
        ),
        "duplicate": (
            lambda t: t.replace("\n", "\n" + t.split("\n")[1] + "\n", 1),
            {"duplicates": 1, "out_of_order": 0},
        ),
        "gap": (
            lambda t: "\n".join(x for i, x in enumerate(t.split("\n")) if i != 4),
            {"seq_gaps": 1, "seq_missing": 1, "out_of_order": 0},
        ),
    }
    for name, (change, expected) in cases.items():
        broken = valid_copy.parent / f"b-{name}"
        shutil.copytree(valid_copy, broken)
        rewrite_file(broken, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", change)
        code, out, _ = run(
            capsys, broken, "--json", "--no-format"
        )  # the content alone must fail it
        btc = json.loads(out)["symbols"][0]
        assert code == 1, name
        for key, value in expected.items():
            assert btc[key] == value, (name, key, btc[key])
