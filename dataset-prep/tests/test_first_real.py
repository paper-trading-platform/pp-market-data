"""`dataset-prep first-real STEP`: the owner's runbook as one command, run end to end here
against a local fake archive host and a tiny list (the same code path as the real run)."""

import hashlib
import io
import json
import zipfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from dataset_prep.cli import main
from dataset_prep.firstreal import Scope, load_scope
from dataset_prep.tickfile import validate_dataset

from .fake_binance import FakeServer, archive_path

REAL_LIST = Path(__file__).parent.parent / "datasets" / "first-real.txt"
DAY_US = 86_400_000_000


def month_csv(symbol: str) -> bytes:
    """Two days of 2026-10, ids 1..6 with no gap."""
    start = int(datetime(2026, 10, 1, tzinfo=UTC).timestamp()) * 1_000_000
    rows = []
    for i in range(1, 7):
        ts = start + (i // 4) * DAY_US + i * 1000
        rows.append(f"{i},100.50000000,0.01000000,{i},{i},{ts},{'True' if i % 2 else 'False'},True")
    return ("\n".join(rows) + "\n").encode()


def add_archive(server: FakeServer, symbol: str, period: str, csv: bytes) -> int:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(f"{symbol}-aggTrades-{period}.csv", csv)
    body = buf.getvalue()
    path = archive_path(symbol, period)
    server.state.files[path] = body
    name = path.rsplit("/", 1)[1]
    server.state.files[path + ".CHECKSUM"] = (
        f"{hashlib.sha256(body).hexdigest()}  {name}\n".encode()
    )
    return len(body)


@pytest.fixture
def server() -> Iterator[FakeServer]:
    with FakeServer() as s:
        yield s


def write_list(path: Path, symbols: str = "BTCUSDT,ETHUSDT") -> Path:
    path.write_text(
        f"# a tiny scope\nsymbols = {symbols}\nfrom = 2026-10\nto = 2026-10\n"
        "dataset = tiny-2026-10\n",
        encoding="utf-8",
    )
    return path


def step(
    server: FakeServer, tmp_path: Path, name: str, *extra: str, list_file: Path | None = None
) -> int:
    return main(
        [
            "first-real",
            name,
            "--list",
            str(list_file or tmp_path / "list.txt"),
            "--raw",
            str(tmp_path / "raw"),
            "--datasets",
            str(tmp_path / "datasets"),
            "--jobs",
            "2",
            "--base-url",
            server.url,
            "--min-gap",
            "0",
            *extra,
        ]
    )


# ------------------------------------------------------------ the list file


def test_the_real_list_names_ten_symbols_and_twelve_months() -> None:
    scope = load_scope(REAL_LIST)
    assert scope.symbols == [
        "BTCUSDT",
        "ETHUSDT",
        "BNBUSDT",
        "SOLUSDT",
        "XRPUSDT",
        "DOGEUSDT",
        "ADAUSDT",
        "AVAXUSDT",
        "LINKUSDT",
        "TRXUSDT",
    ]
    assert (scope.from_, scope.to) == ("2025-11", "2026-10")
    assert scope.dataset == "binance-2025-11_2026-10"


def test_the_list_ignores_comments_and_blank_lines(tmp_path: Path) -> None:
    f = write_list(tmp_path / "l.txt", "BTCUSDT, ETHUSDT")
    assert load_scope(f) == Scope(["BTCUSDT", "ETHUSDT"], "2026-10", "2026-10", "tiny-2026-10")


@pytest.mark.parametrize(
    "text",
    [
        "from = 2026-10\nto = 2026-10\ndataset = d\n",  # no symbols
        "symbols = BTCUSDT\nto = 2026-10\ndataset = d\n",  # no from
        "symbols = btcusdt\nfrom = 2026-10\nto = 2026-10\ndataset = d\n",  # lower case
        "symbols = BTCUSDT,BTCUSDT\nfrom = 2026-10\nto = 2026-10\ndataset = d\n",  # repeated
        "symbols = BTCUSDT\nfrom = 2026-10\nto = 2026-10\ndataset = ../x\n",  # path in the name
        "symbols = BTCUSDT\nfrom = 2026-10\nto = 2026-10\ndataset = d\nwhat = 1\n",  # unknown key
        "symbols BTCUSDT\n",  # not key = value
    ],
)
def test_a_bad_list_is_refused(tmp_path: Path, text: str) -> None:
    f = tmp_path / "l.txt"
    f.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        load_scope(f)


# ------------------------------------------------------------ every step, in order


def test_every_step_runs_and_ends_in_a_dataset_that_check_accepts(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    write_list(tmp_path / "list.txt")
    for sym in ("BTCUSDT", "ETHUSDT"):
        add_archive(server, sym, "2026-10", month_csv(sym))

    assert step(server, tmp_path, "dry-run") == 0
    out = capsys.readouterr().out
    assert "BTCUSDT, ETHUSDT" in out and "2026-10 to 2026-10" in out
    assert "2 files" in out and "bytes" in out
    assert not (tmp_path / "raw").exists() or not list((tmp_path / "raw").rglob("*.zip"))

    assert step(server, tmp_path, "download") == 0
    assert "failed 0" in capsys.readouterr().out
    assert len(list((tmp_path / "raw").rglob("*-aggTrades-2026-10.zip"))) == 2

    assert step(server, tmp_path, "convert") == 0
    ds = tmp_path / "datasets" / "tiny-2026-10"
    assert validate_dataset(ds) == []

    assert step(server, tmp_path, "check") == 0
    assert step(server, tmp_path, "instruments") == 0
    doc = json.loads((ds / "instruments.json").read_text(encoding="utf-8"))
    assert [i["symbol"] for i in doc["instruments"]] == ["BTCUSDT", "ETHUSDT"]
    assert main(["check", str(ds)]) == 0


def test_all_runs_download_convert_check_and_instruments(
    server: FakeServer, tmp_path: Path
) -> None:
    write_list(tmp_path / "list.txt")
    for sym in ("BTCUSDT", "ETHUSDT"):
        add_archive(server, sym, "2026-10", month_csv(sym))
    assert step(server, tmp_path, "all") == 0
    assert (tmp_path / "datasets" / "tiny-2026-10" / "instruments.json").is_file()


def test_all_stops_at_the_first_failing_step(server: FakeServer, tmp_path: Path) -> None:
    write_list(tmp_path / "list.txt")
    add_archive(server, "BTCUSDT", "2026-10", month_csv("BTCUSDT"))  # ETHUSDT is missing
    assert step(server, tmp_path, "all") == 1
    assert not (tmp_path / "datasets").exists()


def test_convert_refuses_a_non_empty_dataset_folder_and_says_how_to_redo_it(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    write_list(tmp_path / "list.txt")
    for sym in ("BTCUSDT", "ETHUSDT"):
        add_archive(server, sym, "2026-10", month_csv(sym))
    assert step(server, tmp_path, "download") == 0
    assert step(server, tmp_path, "convert") == 0
    capsys.readouterr()
    assert step(server, tmp_path, "convert") == 1
    err = capsys.readouterr().err
    assert "already exists" in err and "tiny-2026-10" in err and "remove" in err
    assert validate_dataset(tmp_path / "datasets" / "tiny-2026-10") == []  # untouched


def test_download_is_safe_to_run_again(server: FakeServer, tmp_path: Path) -> None:
    write_list(tmp_path / "list.txt")
    for sym in ("BTCUSDT", "ETHUSDT"):
        add_archive(server, sym, "2026-10", month_csv(sym))
    assert step(server, tmp_path, "download") == 0
    before = len([r for r in server.state.log if r.method == "GET" and r.path.endswith(".zip")])
    assert step(server, tmp_path, "download") == 0
    after = len([r for r in server.state.log if r.method == "GET" and r.path.endswith(".zip")])
    assert after == before


def test_a_missing_month_is_a_failed_download_not_a_silent_gap(
    server: FakeServer, tmp_path: Path
) -> None:
    write_list(tmp_path / "list.txt")
    add_archive(server, "BTCUSDT", "2026-10", month_csv("BTCUSDT"))
    assert step(server, tmp_path, "download") == 1


def test_the_real_list_dry_run_counts_120_files_and_fetches_nothing(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scope = load_scope(REAL_LIST)
    months = [f"2025-{m:02d}" for m in (11, 12)] + [f"2026-{m:02d}" for m in range(1, 11)]
    total = 0
    for sym in scope.symbols:
        for m in months:
            total += add_archive(server, sym, m, b"1,1,1,1,1,1,True,True\n")
    code = step(server, tmp_path, "dry-run", list_file=REAL_LIST)
    out = capsys.readouterr().out
    assert code == 0
    assert "120 files" in out and f"{total} bytes" in out
    assert not [r for r in server.state.log if r.method == "GET" and r.path.endswith(".zip")]


def test_an_unknown_step_is_refused(server: FakeServer, tmp_path: Path) -> None:
    write_list(tmp_path / "list.txt")
    with pytest.raises(SystemExit) as e:
        step(server, tmp_path, "everything")
    assert e.value.code == 2


def test_a_bad_list_file_exits_1_with_a_message(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "list.txt").write_text("nonsense\n", encoding="utf-8")
    assert step(server, tmp_path, "dry-run") == 1
    assert "error:" in capsys.readouterr().err


def test_a_step_says_when_it_finished_and_when_it_failed(
    server: FakeServer, tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    write_list(tmp_path / "list.txt")
    for sym in ("BTCUSDT", "ETHUSDT"):
        add_archive(server, sym, "2026-10", month_csv(sym))
    assert step(server, tmp_path, "download") == 0
    assert "first-real: step download finished" in capfd.readouterr().err
    assert step(server, tmp_path, "convert") == 0
    err = capfd.readouterr().err
    assert "convert: 2 symbols in 2 processes" in err and "Ctrl-C" in err
    assert "first-real: step convert finished" in err
    assert step(server, tmp_path, "convert") == 1  # the folder is there now
    assert "first-real: step convert failed (exit code 1)" in capfd.readouterr().err
