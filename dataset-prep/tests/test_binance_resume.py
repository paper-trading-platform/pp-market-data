"""Resuming `binance`: a failed or interrupted conversion keeps the symbols that finished, and the
next run does only the rest (E2a.10 reopened: an hour of finished work was thrown away)."""

import json
import os
import shutil
from pathlib import Path

import pytest

from dataset_prep import cli, resume
from dataset_prep.cli import main
from dataset_prep.tickfile import validate_dataset

from .test_binance_cli import CREATED, DAY, T0, line
from .test_binance_jobs import SYMS, make_three, tree

SORTED = ["BNBUSDT", "BTCUSDT", "ETHUSDT"]


def run(src: Path, out: Path, *extra: str, symbols: str = SYMS) -> int:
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


def break_eth(src: Path) -> bytes:
    p = src / "ETHUSDT-aggTrades-2026-11-11.csv"
    good = p.read_bytes()
    p.write_bytes(b"not,a,row\n")
    return good


def partial(out: Path) -> Path:
    return out.parent / (out.name + ".partial")


@pytest.fixture
def reference(tmp_path: Path) -> dict[str, bytes]:
    """What a conversion that never fails writes."""
    make_three(tmp_path / "ref-in")
    assert run(tmp_path / "ref-in", tmp_path / "ref-out") == 0
    return tree(tmp_path / "ref-out")


@pytest.mark.parametrize("jobs", ["1", "2"])
def test_a_failure_keeps_the_finished_symbols_and_the_rerun_converts_only_the_rest(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], reference: dict[str, bytes], jobs: str
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out, "--jobs", jobs) == 1
    err = capfd.readouterr().err
    assert "error: ETHUSDT:" in err
    assert out.exists() is False
    kept = sorted(p.name for p in partial(out).iterdir() if p.is_dir() and p.name != ".state")
    if jobs == "1":  # in order: BNB and BTC were done before ETH failed
        assert kept == ["BNBUSDT", "BTCUSDT"]
        assert "kept in" in err and "2 of 3" in err and "run the same command again" in err
    assert "ETHUSDT" not in kept  # the failed symbol leaves no half-written folder
    before = {p: p.stat().st_mtime_ns for p in partial(out).rglob("*.csv.gz")}

    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out, "--jobs", jobs) == 0
    err = capfd.readouterr().err
    assert f"resuming: {len(kept)} of 3 symbols" in err
    for s in kept:
        assert f"[{s}] start" not in err  # not converted again
    assert "[ETHUSDT] start" in err
    assert tree(out) == reference  # the same bytes as a conversion that never failed
    assert not partial(out).exists()
    assert validate_dataset(out) == []
    for p in out.rglob("*.csv.gz"):  # the finished files are the ones that were kept
        rel = p.relative_to(out)
        old = partial(out) / rel
        assert old not in before or before[old] == p.stat().st_mtime_ns


def test_an_interrupt_keeps_the_finished_symbols_too(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    reference: dict[str, bytes],
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    real = cli._convert_symbol

    def interrupted(symbol: str, *a: object, **k: object) -> object:
        if symbol == "ETHUSDT":
            raise KeyboardInterrupt
        return real(symbol, *a, **k)  # type: ignore[arg-type]

    monkeypatch.setattr(cli, "_convert_symbol", interrupted)
    assert run(src, out) == 130
    err = capsys.readouterr().err
    assert "interrupted" in err and "kept in" in err and str(partial(out)) in err
    monkeypatch.undo()
    assert run(src, out) == 0
    assert tree(out) == reference


def test_a_changed_input_is_converted_again_not_trusted(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    # BTCUSDT's file changes after its conversion: the kept result is stale
    extra = src / "BTCUSDT-aggTrades-2026-11-11.csv"
    extra.write_text(
        line(3, T0 + DAY) + line(4, T0 + DAY + 1) + line(5, T0 + DAY + 2),
        encoding="utf-8",
        newline="\n",
    )
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out) == 0
    err = capfd.readouterr().err
    assert "resuming: 1 of 3 symbols" in err  # only BNBUSDT is still good
    assert "BTCUSDT: the input changed" in err and "[BTCUSDT] start" in err
    rows = sum(
        f["rows"]
        for s in json.loads((out / "manifest.json").read_text(encoding="utf-8"))["symbols"]
        if s["symbol"] == "BTCUSDT"
        for f in s["files"]
    )
    assert rows == 5  # 2 + 3: the new input, not the old result


def test_a_partial_of_another_dataset_is_refused_and_fresh_starts_over(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out, "--dataset-id", "first-set") == 1
    capfd.readouterr()
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out, "--dataset-id", "second-set") == 1
    err = capfd.readouterr().err
    assert "first-set" in err and "--fresh" in err
    assert partial(out).exists()  # refusing touched nothing
    assert run(src, out, "--dataset-id", "second-set", "--fresh") == 0
    err = capfd.readouterr().err
    assert "[BNBUSDT] start" in err and "resuming" not in err
    assert (
        json.loads((out / "manifest.json").read_text(encoding="utf-8"))["datasetId"] == "second-set"
    )


def test_the_creation_time_of_the_first_run_is_kept(tmp_path: Path) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    base = ["binance", str(src), "--symbols", SYMS, "--out", str(out)]  # no --created-at
    assert main(base) == 1
    state = partial(out) / ".state" / "run.json"
    doc = json.loads(state.read_text(encoding="utf-8"))
    doc["createdAt"] = "2020-01-01T00:00:00Z"
    state.write_text(json.dumps(doc), encoding="utf-8")
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert main(base) == 0
    assert (
        json.loads((out / "manifest.json").read_text(encoding="utf-8"))["createdAt"]
        == "2020-01-01T00:00:00Z"
    )


def test_leftovers_of_a_killed_run_are_cleaned_and_a_corrupt_marker_is_not_trusted(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], reference: dict[str, bytes]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    # a killed process leaves a half-written folder with no marker, and a damaged marker
    half = partial(out) / "ETHUSDT"
    half.mkdir()
    (half / "ETHUSDT-2026-11-10.csv.gz").write_bytes(b"half")
    (partial(out) / ".state" / "BTCUSDT.json").write_text("{ not json", encoding="utf-8")
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out) == 0
    err = capfd.readouterr().err
    assert (
        "resuming: 1 of 3 symbols" in err and "[BTCUSDT] start" in err and "[ETHUSDT] start" in err
    )
    assert tree(out) == reference


def test_a_marker_whose_files_are_gone_is_not_trusted(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], reference: dict[str, bytes]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    shutil.rmtree(partial(out) / "BNBUSDT")  # the marker stays, the data is gone
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out) == 0
    err = capfd.readouterr().err
    assert "[BNBUSDT] start" in err
    assert tree(out) == reference


def test_a_symbol_no_longer_asked_for_is_dropped_from_the_partial(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out, symbols="BTCUSDT,ETHUSDT") == 0
    names = [
        s["symbol"]
        for s in json.loads((out / "manifest.json").read_text(encoding="utf-8"))["symbols"]
    ]
    assert names == ["BTCUSDT", "ETHUSDT"]
    assert not (out / "BNBUSDT").exists()


def test_a_successful_conversion_leaves_no_partial_and_no_state(tmp_path: Path) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    assert run(src, out) == 0
    assert not partial(out).exists()
    assert not (out / ".state").exists()
    assert sorted(p.name for p in out.iterdir()) == [
        "BNBUSDT",
        "BTCUSDT",
        "ETHUSDT",
        "manifest.json",
    ]


def test_a_non_empty_output_folder_is_still_refused_and_the_partial_is_untouched(
    tmp_path: Path,
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    snapshot = tree(partial(out))
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    out.mkdir()
    (out / "keep.txt").write_text("x", encoding="utf-8")
    assert run(src, out) == 1
    assert (out / "keep.txt").read_text(encoding="utf-8") == "x"
    assert tree(partial(out)) == snapshot


def test_gap_warnings_of_a_kept_symbol_are_printed_again(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    # BNBUSDT loses an aggregate trade id (1, 2, then 4 on the second day)
    (src / "BNBUSDT-aggTrades-2026-11-11.csv").write_text(
        line(4, T0 + DAY), encoding="utf-8", newline="\n"
    )
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    assert run(src, out) == 0
    assert "warning: BNBUSDT: 1 gaps" in capfd.readouterr().err


def _failed_run(tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> tuple[Path, Path, bytes]:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    return src, out, good_eth


def _finish_run(src: Path, out: Path, good_eth: bytes) -> int:
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    return run(src, out)


def test_a_crash_in_the_last_step_leaves_the_whole_partial_and_the_rerun_finishes_it(
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    reference: dict[str, bytes],
) -> None:
    src, out, good_eth = _failed_run(tmp_path, capfd)
    (src / "ETHUSDT-aggTrades-2026-11-11.csv").write_bytes(good_eth)
    real_replace = os.replace

    def failing(a: str | os.PathLike[str], b: str | os.PathLike[str]) -> None:
        if str(a).endswith(".partial"):
            raise PermissionError("locked by something")
        real_replace(a, b)

    monkeypatch.setattr(os, "replace", failing)
    assert run(src, out) == 1
    err = capfd.readouterr().err
    assert "intact" in err and "run the same command again" in err
    assert not out.exists()
    assert (partial(out) / ".state" / "run.json").exists()  # nothing of the work was lost
    assert {p.name for p in partial(out).iterdir() if p.is_dir()} >= {
        "BNBUSDT",
        "BTCUSDT",
        "ETHUSDT",
    }
    monkeypatch.undo()
    assert run(src, out) == 0
    err = capfd.readouterr().err
    assert "resuming: 3 of 3 symbols" in err
    assert tree(out) == reference


@pytest.mark.parametrize(
    "damage", ["truncate", "extra-file", "missing-file", "bad-path", "bad-type"]
)
def test_a_kept_symbol_whose_files_or_marker_do_not_match_is_converted_again(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], reference: dict[str, bytes], damage: str
) -> None:
    src, out, good_eth = _failed_run(tmp_path, capfd)
    folder = partial(out) / "BNBUSDT"
    marker = partial(out) / ".state" / "BNBUSDT.json"
    first = sorted(folder.iterdir())[0]
    doc = json.loads(marker.read_text(encoding="utf-8"))
    if damage == "truncate":  # a power cut: the marker survived, the data did not
        first.write_bytes(first.read_bytes()[:10])
    elif damage == "extra-file":
        (folder / "stray.txt").write_text("x", encoding="utf-8")
    elif damage == "missing-file":
        first.unlink()
    elif damage == "bad-path":
        doc["entries"][0]["path"] = "../escape.csv.gz"
        marker.write_text(json.dumps(doc), encoding="utf-8")
    else:
        doc["entries"][0]["rows"] = "four"
        marker.write_text(json.dumps(doc), encoding="utf-8")
    assert _finish_run(src, out, good_eth) == 0
    err = capfd.readouterr().err
    assert "[BNBUSDT] start" in err and "BNBUSDT:" in err and "converting it again" in err
    assert tree(out) == reference
    assert not (tmp_path / "escape.csv.gz").exists()


def test_the_fingerprint_follows_the_checksum_file_and_the_modification_time(
    tmp_path: Path,
) -> None:
    f = tmp_path / "BTCUSDT-aggTrades-2026-01.zip"
    f.write_bytes(b"x" * 10)
    with_mtime = resume.fingerprint([f])
    assert resume.fingerprint([f]) == with_mtime  # stable
    f.write_bytes(b"y" * 10)  # same size, new content and time
    assert resume.fingerprint([f]) != with_mtime
    checksum = tmp_path / "BTCUSDT-aggTrades-2026-01.zip.CHECKSUM"
    checksum.write_text("aaaa  BTCUSDT-aggTrades-2026-01.zip\n", encoding="utf-8")
    a = resume.fingerprint([f])
    checksum.write_text("bbbb  BTCUSDT-aggTrades-2026-01.zip\n", encoding="utf-8")
    assert resume.fingerprint([f]) != a  # a re-downloaded file of the same size is told apart


def test_symbols_must_look_like_symbols_before_anything_is_written(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    for bad in ("run", ".state", "btc usdt"):
        assert run(src, out, symbols=bad) == 1
        assert "upper-case symbol" in capsys.readouterr().err
    assert not partial(out).exists()


def test_an_unreadable_run_record_is_cleared_and_says_so(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out, good_eth = _failed_run(tmp_path, capfd)
    (partial(out) / ".state" / "run.json").write_text("{ not json", encoding="utf-8")
    assert _finish_run(src, out, good_eth) == 0
    err = capfd.readouterr().err
    assert "no readable run record" in err and "clearing it" in err


def _with_repeats(src: Path) -> None:
    """BNBUSDT's second day repeats its first two rows after the third (identical rows)."""
    (src / "BNBUSDT-aggTrades-2026-11-11.csv").write_text(
        line(3, T0 + DAY)
        + line(4, T0 + DAY + 1)
        + line(3, T0 + DAY)
        + line(4, T0 + DAY + 1)
        + line(5, T0 + DAY + 2),
        encoding="utf-8",
        newline="\n",
    )


def test_a_file_with_repeated_rows_converts_to_the_same_bytes_as_the_clean_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clean_in, dup_in = tmp_path / "clean", tmp_path / "dup"
    for d in (clean_in, dup_in):
        make_three(d)
    (clean_in / "BNBUSDT-aggTrades-2026-11-11.csv").write_text(
        line(3, T0 + DAY) + line(4, T0 + DAY + 1) + line(5, T0 + DAY + 2),
        encoding="utf-8",
        newline="\n",
    )
    _with_repeats(dup_in)
    assert run(clean_in, tmp_path / "clean-out") == 0
    capsys.readouterr()
    assert run(dup_in, tmp_path / "dup-out") == 0
    err = capsys.readouterr().err
    assert "warning: BNBUSDT: 2 duplicate rows dropped" in err
    assert tree(tmp_path / "dup-out") == tree(tmp_path / "clean-out")


def test_the_duplicate_warning_survives_a_resume(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    src, out = tmp_path / "in", tmp_path / "out"
    make_three(src)
    _with_repeats(src)
    good_eth = break_eth(src)
    assert run(src, out) == 1
    capfd.readouterr()
    assert _finish_run(src, out, good_eth) == 0
    err = capfd.readouterr().err
    assert "[BNBUSDT] start" not in err  # kept
    assert "warning: BNBUSDT: 2 duplicate rows dropped" in err
