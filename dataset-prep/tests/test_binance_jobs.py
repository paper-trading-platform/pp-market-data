"""`binance --jobs N`: one process per symbol, the same bytes as one process."""

import zipfile
from pathlib import Path

import pytest

from .test_binance_cli import CREATED, DAY, T0, convert, line, make_inputs

SYMS = "BTCUSDT,ETHUSDT,BNBUSDT"


def tree(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def warnings_of(err: str) -> list[str]:
    """The warning lines of stderr: progress lines come from other processes, in any order."""
    return sorted(ln for ln in err.splitlines() if ln.startswith("warning:"))


def make_three(root: Path) -> None:
    make_inputs(root)  # BTCUSDT and ETHUSDT
    with zipfile.ZipFile(root / "BNBUSDT-aggTrades-2026-11-10.zip", "w") as z:
        z.writestr("BNBUSDT-aggTrades-2026-11-10.csv", line(1, T0) + line(2, T0 + 9))
    (root / "BNBUSDT-aggTrades-2026-11-11.csv").write_text(
        line(3, T0 + DAY), encoding="utf-8", newline="\n"
    )


def test_parallel_output_is_byte_identical_to_one_process(tmp_path: Path) -> None:
    make_three(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "one", symbols=SYMS) == 0
    assert convert(tmp_path / "in", tmp_path / "many", "--jobs", "3", symbols=SYMS) == 0
    assert tree(tmp_path / "one") == tree(tmp_path / "many")
    assert "manifest.json" in tree(tmp_path / "many")


def test_more_jobs_than_symbols_is_fine(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "out", "--jobs", "8") == 0


def test_id_gap_warnings_survive_the_worker_processes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_three(tmp_path / "in")
    # ETHUSDT loses aggregate trade id 3 (ids 1, 2, 4 on the second day)
    (tmp_path / "in" / "ETHUSDT-aggTrades-2026-11-11.csv").write_text(
        line(4, T0 + DAY), encoding="utf-8", newline="\n"
    )
    assert convert(tmp_path / "in", tmp_path / "one", symbols=SYMS) == 0
    one = warnings_of(capsys.readouterr().err)
    assert convert(tmp_path / "in", tmp_path / "many", "--jobs", "3", symbols=SYMS) == 0
    many = warnings_of(capsys.readouterr().err)
    assert any("ETHUSDT: 1 gaps" in ln for ln in one)
    assert many == one


def test_a_bad_file_in_a_worker_fails_the_run_and_leaves_no_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_three(tmp_path / "in")
    (tmp_path / "in" / "ETHUSDT-aggTrades-2026-11-11.csv").write_text(
        "not,a,row\n", encoding="utf-8", newline="\n"
    )
    assert convert(tmp_path / "in", tmp_path / "out", "--jobs", "3", symbols=SYMS) == 1
    assert "error:" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_a_non_empty_output_folder_is_refused_with_jobs(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "keep.txt").write_text("x", encoding="utf-8")
    assert convert(tmp_path / "in", tmp_path / "out", "--jobs", "2") == 1
    assert (tmp_path / "out" / "keep.txt").read_text(encoding="utf-8") == "x"


@pytest.mark.parametrize("jobs", ["0", "-1"])
def test_jobs_below_one_is_refused(tmp_path: Path, jobs: str) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "out", "--jobs", jobs) == 1


def test_created_at_is_the_same_whatever_the_jobs(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert convert(tmp_path / "in", tmp_path / "out", "--jobs", "2") == 0
    assert CREATED in (tmp_path / "out" / "manifest.json").read_text(encoding="utf-8")
