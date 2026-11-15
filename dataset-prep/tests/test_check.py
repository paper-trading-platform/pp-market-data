import json
from pathlib import Path
from typing import Any

import pytest

from dataset_prep.check import Row, check_dataset, check_rows, raw_rows
from dataset_prep.cli import main
from dataset_prep.tickfile import DAY_US, Tick, read_manifest, write_dataset

from .conftest_helpers import rewrite_file, rewrite_manifest

DAY0 = 20_089 * DAY_US  # 2025-01-01 00:00:00 UTC
P = 100_00000000
Q = 1_00000000
HOUR = 3_600_000_000


def r(ts: int, seq: int, price: int = P, qty: int = Q) -> Row:
    return Row(ts, seq, price, qty)


def good(n: int = 5, start: int = DAY0) -> list[Row]:
    return [r(start + i * 1_000_000, i + 1) for i in range(n)]


# ------------------------------------------------------------ the pure function, one defect each


def test_a_clean_stream_has_hand_counted_numbers_and_no_findings() -> None:
    rep = check_rows("BTCUSDT", good(5))
    assert (rep.rows, rep.first_ts, rep.last_ts, rep.days) == (5, DAY0, DAY0 + 4_000_000, 1)
    assert rep.errors() == []
    assert rep.warnings() == []


def test_seq_gaps_are_counted_with_the_missing_total_and_the_first_places() -> None:
    rows = [r(DAY0 + i, s) for i, s in enumerate([1, 2, 4, 5, 9])]
    rep = check_rows("BTCUSDT", rows)
    assert (rep.seq_gaps, rep.seq_missing) == (2, 1 + 3)
    assert "2 -> 4" in rep.seq_gap_examples[0]
    assert rep.out_of_order == rep.duplicates == 0
    assert any("seq" in e for e in rep.errors())


def test_only_five_examples_are_kept_but_all_gaps_are_counted() -> None:
    rows = [r(DAY0 + i, 1 + 2 * i) for i in range(20)]  # a gap before every row
    rep = check_rows("BTCUSDT", rows)
    assert rep.seq_gaps == 19  # the first row, seq 1, is right; every later row has a gap before it
    assert len(rep.seq_gap_examples) == 5


def test_a_first_seq_other_than_one_is_a_gap() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 3), r(DAY0 + 1, 4)])
    assert rep.seq_gaps == 1
    assert "starts at 3" in rep.seq_gap_examples[0]


def test_time_going_back_is_out_of_order() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0 + 10, 1), r(DAY0 + 5, 2), r(DAY0 + 20, 3)])
    assert rep.out_of_order == 1
    assert rep.seq_gaps == rep.duplicates == 0
    assert any("order" in e for e in rep.errors())


def test_seq_that_does_not_rise_is_out_of_order() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), r(DAY0 + 1, 2), r(DAY0 + 2, 2), r(DAY0 + 3, 3)])
    assert rep.out_of_order == 1
    assert rep.duplicates == 0


def test_a_repeated_row_is_a_duplicate_not_out_of_order() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), r(DAY0 + 1, 2), r(DAY0 + 1, 2), r(DAY0 + 2, 3)])
    assert rep.duplicates == 1
    assert rep.out_of_order == 0
    assert any("duplicate" in e for e in rep.errors())


def test_non_positive_prices_and_quantities_are_counted_apart() -> None:
    rows = [r(DAY0, 1, price=0), r(DAY0 + 1, 2, price=-5), r(DAY0 + 2, 3, qty=0), r(DAY0 + 3, 4)]
    rep = check_rows("BTCUSDT", rows)
    assert (rep.non_positive_price, rep.non_positive_qty) == (2, 1)
    assert len(rep.errors()) == 2


def test_rows_that_could_not_be_parsed_are_errors() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), None, r(DAY0 + 1, 2)])
    assert rep.unparsed == 1
    assert rep.rows == 2
    assert any("parse" in e for e in rep.errors())


def test_a_long_silence_is_a_warning_not_an_error() -> None:
    rows = [r(DAY0, 1), r(DAY0 + 1_000_000, 2), r(DAY0 + 1_000_000 + 2 * HOUR, 3)]
    rep = check_rows("BTCUSDT", rows, max_gap_us=HOUR)
    assert rep.errors() == []
    assert rep.time_gaps == 1
    assert rep.longest_gap_us == 2 * HOUR
    assert any("silence" in w for w in rep.warnings())


def test_a_gap_of_exactly_the_limit_is_not_a_silence() -> None:
    rep = check_rows("BTCUSDT", [r(DAY0, 1), r(DAY0 + HOUR, 2)], max_gap_us=HOUR)
    assert rep.time_gaps == 0


def test_days_without_any_tick_between_the_first_and_the_last_are_listed() -> None:
    rows = [r(DAY0, 1), r(DAY0 + 1, 2), r(DAY0 + 3 * DAY_US, 3)]
    rep = check_rows("BTCUSDT", rows, max_gap_us=10 * DAY_US)
    assert rep.days == 2
    assert rep.missing_days == ["2025-01-02", "2025-01-03"]
    assert any("no ticks" in w for w in rep.warnings())
    assert rep.errors() == []


def test_a_defect_is_counted_once_and_the_stream_goes_on_from_the_bad_row() -> None:
    rows = [r(DAY0 + 10, 1), r(DAY0 + 5, 2), r(DAY0 + 11, 3), r(DAY0 + 12, 4)]
    assert check_rows("BTCUSDT", rows).out_of_order == 1


def test_it_accepts_any_iterator_without_collecting_it() -> None:
    seen = 0

    def stream() -> Any:
        nonlocal seen
        for i in range(10_000):
            seen += 1
            yield r(DAY0 + i, i + 1)

    assert check_rows("BTCUSDT", stream()).rows == 10_000
    assert seen == 10_000


def test_tick_objects_work_too() -> None:
    ticks = [Tick("BTCUSDT", DAY0 + i, i + 1, P, Q, "buy") for i in range(3)]
    assert check_rows("BTCUSDT", ticks).rows == 3


# ------------------------------------------------------------ reading files


def two_day_dataset(path: Path) -> Path:
    ticks = []
    seq = 0
    for day in (0, 1):
        for i in range(3):
            seq += 1
            ticks.append(Tick("BTCUSDT", DAY0 + day * DAY_US + i * 1_000_000, seq, P, Q, "buy"))
    write_dataset(path, "d", "synthetic", True, 1, {"BTCUSDT": ticks}, "2026-01-01T00:00:00Z")
    return path


def test_the_reader_streams_rows_across_files_in_date_order(tmp_path: Path) -> None:
    root = two_day_dataset(tmp_path / "ds")
    entry = read_manifest(root)["symbols"][0]
    it = raw_rows(root, entry, [])
    assert iter(it) is it  # a generator, not a list
    rows = list(it)
    assert [x.seq for x in rows if x] == [1, 2, 3, 4, 5, 6]  # seq counted across the two files
    assert check_rows("BTCUSDT", rows).seq_gaps == 0


def test_the_reader_reads_zero_and_negative_values_instead_of_refusing(valid_copy: Path) -> None:
    rewrite_file(
        valid_copy,
        "BTCUSDT/BTCUSDT-2026-01-02.csv.gz",
        lambda t: t.replace("95000.00000000", "-1.50000000", 1),
    )
    entry = read_manifest(valid_copy)["symbols"][0]
    first = next(iter(raw_rows(valid_copy, entry, [])))
    assert first is not None
    assert first.price == -150_000_000


# ------------------------------------------------------------ a whole dataset


def test_the_valid_sample_has_the_hand_counted_numbers(valid_dir: Path) -> None:
    rep = check_dataset(valid_dir)
    assert rep.errors == 0
    by = {s.symbol: s for s in rep.symbols}
    assert {s: (x.rows, x.days, x.seq_gaps) for s, x in by.items()} == {
        "BTCUSDT": (40, 2, 0),
        "ETHUSDT": (40, 2, 0),
    }
    assert by["BTCUSDT"].first_ts == 1767312000000000
    assert by["BTCUSDT"].last_ts == 1767398419000000
    assert rep.format_problems == []


def test_two_jobs_give_the_same_report_as_one(valid_dir: Path) -> None:
    assert check_dataset(valid_dir, jobs=2).to_dict() == check_dataset(valid_dir, jobs=1).to_dict()


# ------------------------------------------------------------ the command


def run(capsys: pytest.CaptureFixture[str], root: Path, *extra: str) -> tuple[int, str, str]:
    code = main(["check", str(root), *extra])
    cap = capsys.readouterr()
    return code, cap.out, cap.err


def test_a_clean_dataset_exits_zero_and_prints_valid_json(
    valid_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = run(capsys, valid_dir, "--json")
    assert code == 0
    data = json.loads(out)
    assert data["ok"] is True
    assert data["errors"] == 0
    assert [s["symbol"] for s in data["symbols"]] == ["BTCUSDT", "ETHUSDT"]
    assert data["symbols"][0]["rows"] == 40


def test_the_human_table_names_every_symbol_and_the_verdict(
    valid_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = run(capsys, valid_dir)
    assert code == 0
    assert "BTCUSDT" in out
    assert "ETHUSDT" in out
    assert "OK" in out


def test_the_24_hour_pause_between_the_sample_days_is_only_a_warning(
    valid_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = run(capsys, valid_dir, "--json")
    assert code == 0
    assert json.loads(out)["warnings"] >= 2  # one silence per symbol
    code, out, _ = run(capsys, valid_dir, "--json", "--max-gap-minutes", "1500")
    assert json.loads(out)["warnings"] == 0


def mutate_first(valid_copy: Path, change: Any) -> None:
    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", change)


def test_each_defect_in_a_file_makes_the_command_fail_and_names_it(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def swap_times(t: str) -> str:
        lines = t.split("\n")
        lines[3], lines[4] = (
            lines[3].replace("1767312002000000", "1767312004000000"),
            lines[4].replace("1767312003000000", "1767312001000000"),
        )
        return "\n".join(lines)

    cases = {
        "out_of_order": swap_times,
        "non_positive_price": lambda t: t.replace("95000.00000000", "0.00000000", 1),
        "non_positive_qty": lambda t: t.replace("1.00000000,unknown", "0.00000000,unknown", 1),
        "duplicates": lambda t: t.replace("\n", "\n" + t.split("\n")[1] + "\n", 1),
        "seq_gaps": lambda t: "\n".join(x for i, x in enumerate(t.split("\n")) if i != 4),
    }
    for field, change in cases.items():
        broken = valid_copy.parent / f"broken-{field}"
        import shutil

        shutil.copytree(valid_copy, broken)
        mutate_first(broken, change)
        code, out, _ = run(capsys, broken, "--json")
        data = json.loads(out)
        btc = next(s for s in data["symbols"] if s["symbol"] == "BTCUSDT")
        assert code == 1, field
        assert data["ok"] is False
        assert btc[field] >= 1, (field, btc)


def test_format_problems_fail_the_run_unless_skipped(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def break_hash(m: dict[str, Any]) -> None:
        m["symbols"][0]["files"][0]["sha256"] = "0" * 64

    rewrite_manifest(valid_copy, break_hash)
    code, out, _ = run(capsys, valid_copy, "--json")
    data = json.loads(out)
    assert code == 1
    assert any("sha256" in p for p in data["format_problems"])
    code, out, _ = run(capsys, valid_copy, "--json", "--no-format")
    assert code == 0
    assert json.loads(out)["format_problems"] == []


def test_a_folder_that_is_not_a_dataset_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, tmp_path / "nope")
    assert code == 1
    assert "manifest" in (out + err)


def test_a_huge_list_of_format_problems_is_capped_in_the_report(
    valid_copy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for f in valid_copy.rglob("*.csv.gz"):
        f.write_bytes(b"not gzip")
    code, out, _ = run(capsys, valid_copy, "--json")
    data = json.loads(out)
    assert code == 1
    assert data["format_problem_count"] >= 4
    assert len(data["format_problems"]) <= 50
