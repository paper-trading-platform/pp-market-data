import gzip
import json
import shutil
import zipfile
from pathlib import Path

import pytest

from dataset_prep.cli import main
from dataset_prep.tickfile import validate_dataset

REAL = Path(__file__).parent / "fixtures" / "binance"
CREATED = "2026-01-01T00:00:00Z"
DAY = 86_400_000_000
T0 = 1794268800075986


def line(i: int, ts: int, price: str = "100.50000000", maker: str = "False") -> str:
    return f"{i},{price},0.01000000,{i},{i},{ts},{maker},True\n"


def make_inputs(root: Path) -> None:
    """Two symbols, two days each: one day as a zip, the next as a csv."""
    root.mkdir(parents=True, exist_ok=True)
    for sym in ("BTCUSDT", "ETHUSDT"):
        with zipfile.ZipFile(root / f"{sym}-aggTrades-2026-11-10.zip", "w") as z:
            z.writestr(
                f"{sym}-aggTrades-2026-11-10.csv", line(1, T0) + line(2, T0 + 5, maker="True")
            )
        (root / f"{sym}-aggTrades-2026-11-11.csv").write_text(
            line(3, T0 + DAY) + line(4, T0 + DAY + 1), encoding="utf-8", newline="\n"
        )


def convert(src: Path, out: Path, *extra: str, symbols: str = "BTCUSDT,ETHUSDT") -> int:
    return main(
        [
            "binance",
            str(src),
            "--symbols",
            symbols,
            "--out",
            str(out),
            "--created-at",
            CREATED,
            *extra,
        ]
    )


def test_converts_two_symbols_over_two_days_into_a_valid_dataset(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "out") == 0
    assert validate_dataset(tmp_path / "out") == []
    m = json.loads((tmp_path / "out" / "manifest.json").read_text(encoding="utf-8"))
    assert m["source"] == "binance-aggtrades"
    assert m["synthetic"] is False
    assert m["seed"] is None
    assert m["createdAt"] == CREATED
    assert [s["symbol"] for s in m["symbols"]] == ["BTCUSDT", "ETHUSDT"]
    files = m["symbols"][0]["files"]
    assert [f["date"] for f in files] == ["2026-11-10", "2026-11-11"]
    assert (files[0]["firstSeq"], files[0]["lastSeq"], files[1]["firstSeq"]) == (1, 2, 3)


def test_dataset_id_defaults_to_the_covered_dates_and_can_be_set(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "a") == 0
    assert convert(tmp_path / "in", tmp_path / "b", "--dataset-id", "my-set") == 0
    ids = [
        json.loads((tmp_path / d / "manifest.json").read_text(encoding="utf-8"))["datasetId"]
        for d in ("a", "b")
    ]
    assert ids == ["binance-aggtrades-2026-11-10_2026-11-11", "my-set"]


def test_same_input_gives_the_same_bytes(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "a") == 0
    assert convert(tmp_path / "in", tmp_path / "b") == 0
    for p in sorted((tmp_path / "a").rglob("*")):
        if p.is_file():
            assert p.read_bytes() == (tmp_path / "b" / p.relative_to(tmp_path / "a")).read_bytes()


def test_real_sample_matches_the_committed_golden_dataset(tmp_path: Path) -> None:
    """The golden dataset was made by this adapter and then checked by hand (see SOURCE.md).
    CSV text and manifest are compared exactly; the .gz bytes depend on the zlib build, so
    they are compared by content, with the manifest's sha256 checked against our own file."""
    out = tmp_path / "out"
    assert (
        main(
            [
                "binance",
                str(REAL),
                "--symbols",
                "BTCUSDT",
                "--out",
                str(out),
                "--created-at",
                CREATED,
            ]
        )
        == 0
    )
    gold = REAL / "expected"
    got = sorted(p.relative_to(out).as_posix() for p in out.rglob("*") if p.is_file())
    want = sorted(p.relative_to(gold).as_posix() for p in gold.rglob("*") if p.is_file())
    assert got == want
    for rel in got:
        if rel.endswith(".gz"):
            assert gzip.decompress((out / rel).read_bytes()) == gzip.decompress(
                (gold / rel).read_bytes()
            )
    new = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    old = json.loads((gold / "manifest.json").read_text(encoding="utf-8"))
    for m in (new, old):
        for s in m["symbols"]:
            for f in s["files"]:
                f.pop("sha256")
    assert new == old
    assert validate_dataset(out) == []


def test_missing_symbol_files_bad_input_and_existing_output_exit_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "o1", symbols="BTCUSDT,SOLUSDT") == 1
    assert "SOLUSDT" in capsys.readouterr().err
    assert not (tmp_path / "o1").exists()  # nothing half-written
    assert convert(tmp_path / "nowhere", tmp_path / "o2") == 1
    assert capsys.readouterr().err.startswith("error:")
    assert convert(tmp_path / "in", tmp_path / "o3") == 0
    assert convert(tmp_path / "in", tmp_path / "o3") == 1
    assert "already exists" in capsys.readouterr().err
    assert convert(tmp_path / "in", tmp_path / "o4", symbols="btc") == 1
    assert convert(tmp_path / "in", tmp_path / "o5", "--created-at", "yesterday") == 1


def test_a_bad_row_stops_the_run_with_file_and_line_and_leaves_no_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    bad = tmp_path / "in" / "ETHUSDT-aggTrades-2026-11-11.csv"
    bad.write_text(line(3, T0 + DAY) + line(4, T0 + DAY + 1, price="1.123456789"), encoding="utf-8")
    assert convert(tmp_path / "in", tmp_path / "out") == 1
    err = capsys.readouterr().err
    assert "ETHUSDT-aggTrades-2026-11-11.csv:2" in err
    assert not (tmp_path / "out").exists()


def test_time_going_back_across_files_is_reported(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    shutil.copy(
        tmp_path / "in" / "BTCUSDT-aggTrades-2026-11-10.zip",
        tmp_path / "in" / "BTCUSDT-aggTrades-2026-11-12.zip",
    )
    assert convert(tmp_path / "in", tmp_path / "out", symbols="BTCUSDT") == 1
    # a file that repeats an earlier one is all exact repeats: refused, with the reason
    assert "is an exact repeat of an earlier row" in capsys.readouterr().err


def test_missing_days_are_warned_about_not_failed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "in"
    root.mkdir()
    (root / "BTCUSDT-aggTrades-2026-11-10.csv").write_text(line(1, T0), encoding="utf-8")
    (root / "BTCUSDT-aggTrades-2026-11-13.csv").write_text(line(2, T0 + 3 * DAY), encoding="utf-8")
    assert convert(root, tmp_path / "out", symbols="BTCUSDT") == 0
    err = capsys.readouterr().err
    assert "warning" in err
    assert "2026-11-11" in err
    assert "2026-11-12" in err


def test_summary_line_counts_ticks(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "out") == 0
    assert "8 ticks" in capsys.readouterr().out
