"""Progress lines and prompt failure of `binance` (E2a.10 reopened: the first real convert printed
nothing for an hour and then left no trace)."""

import multiprocessing
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from dataset_prep.cli import _run_workers, main
from dataset_prep.progress import progress
from dataset_prep.tickfile import Tick

from .test_binance_cli import CREATED, DAY, T0, line, make_inputs

# ------------------------------------------------------------ the progress wrapper


def ticks(n: int, start_us: int = 1_767_312_000_000_000, step_us: int = 1000) -> Iterator[Tick]:
    for i in range(n):
        yield Tick("BTCUSDT", start_us + i * step_us, i + 1, 100_00000000, 1_00000000, "buy")


class Clock:
    """A clock that moves one second every time it is read."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        self.now += 1.0
        return self.now


def test_progress_passes_every_tick_through_unchanged_and_says_start_and_done() -> None:
    lines: list[str] = []
    src = list(ticks(200_000))
    out = list(
        progress(
            "BTCUSDT", iter(src), ["2026-01", "2026-02"], 1.0, emit=lines.append, clock=Clock()
        )
    )
    assert out == src
    assert lines[0] == "[BTCUSDT] start: 2 files, 2026-01 to 2026-02"
    assert lines[-1].startswith("[BTCUSDT] done: 200,000 rows")
    assert any(ln.startswith("[BTCUSDT] 2026-01 (1/2)") for ln in lines[1:-1])


def test_progress_reports_roughly_every_so_many_seconds_and_never_when_off() -> None:
    clk = Clock()
    lines: list[str] = []
    list(progress("X", ticks(65_536 * 6), ["2026-01"], 3.0, emit=lines.append, clock=clk))
    middle = lines[1:-1]
    assert 1 <= len(middle) <= 6  # every few reads of the clock, not every row
    lines.clear()
    list(progress("X", ticks(300_000), ["2026-01"], 0.0, emit=lines.append, clock=Clock()))
    assert [ln.split(":")[0] for ln in lines] == ["[X] start", "[X] done"]  # off: no periodic line


def test_progress_follows_the_month_of_the_ticks_and_the_rate_is_rows_per_second() -> None:
    lines: list[str] = []
    jan = 1_767_225_600_000_000  # 2026-01-01 UTC
    feb = 1_769_904_000_000_000  # 2026-02-01 UTC
    src = list(ticks(70_000, jan)) + [
        Tick("BTCUSDT", feb + i, 70_001 + i, 1, 1, "sell") for i in range(70_000)
    ]
    list(
        progress(
            "BTCUSDT",
            iter(src),
            ["2026-01", "2026-02", "2026-03"],
            1.0,
            emit=lines.append,
            clock=Clock(),
        )
    )
    assert any("(1/3)" in ln and "2026-01" in ln for ln in lines)
    assert any("(2/3)" in ln and "2026-02" in ln for ln in lines)
    assert any("rows/s" in ln for ln in lines)


def test_progress_with_daily_files_follows_the_day() -> None:
    lines: list[str] = []
    list(
        progress(
            "X",
            ticks(130_000, 1_767_312_000_000_000),
            ["2026-01-02", "2026-01-03"],
            1.0,
            emit=lines.append,
            clock=Clock(),
        )
    )
    assert any("2026-01-02 (1/2)" in ln for ln in lines)


# ------------------------------------------------------------ the command


def test_the_command_prints_start_done_and_symbol_counts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    assert (
        main(
            [
                "binance",
                str(tmp_path / "in"),
                "--symbols",
                "BTCUSDT,ETHUSDT",
                "--out",
                str(tmp_path / "out"),
                "--created-at",
                CREATED,
            ]
        )
        == 0
    )
    err = capsys.readouterr().err
    for sym in ("BTCUSDT", "ETHUSDT"):
        assert f"[{sym}] start: 2 files" in err
        assert f"[{sym}] done: 4 rows" in err
    assert "1/2 symbols finished" in err and "2/2 symbols finished" in err


def test_the_command_with_processes_prints_progress_too(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    code = main(
        [
            "binance",
            str(tmp_path / "in"),
            "--symbols",
            "BTCUSDT,ETHUSDT",
            "--out",
            str(tmp_path / "out"),
            "--created-at",
            CREATED,
            "--jobs",
            "2",
        ]
    )
    assert code == 0
    err = capfd.readouterr().err
    assert "[BTCUSDT] done" in err and "[ETHUSDT] done" in err
    assert "2/2 symbols finished" in err


def test_progress_seconds_zero_keeps_only_start_and_done(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    make_inputs(tmp_path / "in")
    assert (
        main(
            [
                "binance",
                str(tmp_path / "in"),
                "--symbols",
                "BTCUSDT",
                "--out",
                str(tmp_path / "out"),
                "--created-at",
                CREATED,
                "--progress-seconds",
                "0",
            ]
        )
        == 0
    )
    err = capsys.readouterr().err
    assert "[BTCUSDT] start" in err and "[BTCUSDT] done" in err


@pytest.mark.parametrize("jobs", ["1", "2"])
def test_a_failure_names_the_symbol_and_the_file_and_says_what_was_kept(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], jobs: str
) -> None:
    make_inputs(tmp_path / "in")
    (tmp_path / "in" / "ETHUSDT-aggTrades-2026-11-11.csv").write_text(
        "not,a,row\n", encoding="utf-8", newline="\n"
    )
    code = main(
        [
            "binance",
            str(tmp_path / "in"),
            "--symbols",
            "BTCUSDT,ETHUSDT",
            "--out",
            str(tmp_path / "out"),
            "--created-at",
            CREATED,
            "--jobs",
            jobs,
        ]
    )
    err = capfd.readouterr().err
    assert code == 1
    assert "error: ETHUSDT:" in err and "ETHUSDT-aggTrades-2026-11-11.csv" in err
    assert "nothing was kept" in err or "run the same command again" in err
    assert not (tmp_path / "out").exists()


def test_a_dead_worker_is_reported_as_such() -> None:
    with pytest.raises(ValueError, match="worker process died"):
        _run_workers(2, [("AAA", ()), ("BBB", ())], worker=_die)


def _die(*_: object) -> None:  # a worker that kills its own process, as an out-of-memory kill would
    import os

    os._exit(3)


def _sleep_forever(*_: object) -> None:
    time.sleep(120)


def _fail_at_once(*_: object) -> None:
    raise ValueError("ZZZ: bad file")


def test_one_failing_symbol_stops_the_others_at_once_instead_of_after_they_finish() -> None:
    started = time.monotonic()
    with pytest.raises(ValueError, match="ZZZ: bad file"):
        _run_workers(2, [("AAA", ()), ("ZZZ", ())], worker=_pick)
    assert time.monotonic() - started < 60  # the sleeper alone would take 120 s
    assert multiprocessing.active_children() == []


def _pick(symbol: str = "") -> None:  # tasks carry the symbol as the first argument
    if symbol == "ZZZ":
        _fail_at_once()
    else:
        _sleep_forever()


def test_an_interrupt_removes_the_partial_output_and_says_so(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    make_inputs(tmp_path / "in")

    def interrupted(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("dataset_prep.cli._convert_symbol", interrupted)
    code = main(
        ["binance", str(tmp_path / "in"), "--symbols", "BTCUSDT", "--out", str(tmp_path / "out")]
    )
    assert code == 130
    assert "interrupted" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_symbols_are_still_written_in_sorted_order_whatever_finishes_first(tmp_path: Path) -> None:
    make_inputs(tmp_path / "in")
    assert (
        main(
            [
                "binance",
                str(tmp_path / "in"),
                "--symbols",
                "ETHUSDT,BTCUSDT",
                "--out",
                str(tmp_path / "out"),
                "--created-at",
                CREATED,
                "--jobs",
                "2",
            ]
        )
        == 0
    )
    text = (tmp_path / "out" / "manifest.json").read_text(encoding="utf-8")
    assert text.index('"BTCUSDT"') < text.index('"ETHUSDT"')
    assert line(1, T0) and DAY  # the shared helpers are used, keep them imported
