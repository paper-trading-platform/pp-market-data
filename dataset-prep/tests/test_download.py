import hashlib
import re
import socket
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest

from dataset_prep.cli import main
from dataset_prep.download import Downloader, FileSpec, periods

from .fake_binance import FakeServer, archive_path, make_archive

MONTHS = ["2026-09", "2026-10"]
SYMS = ["BTCUSDT", "ETHUSDT"]
SIZE = 200_000


@pytest.fixture
def server() -> Iterator[FakeServer]:
    with FakeServer() as s:
        for sym in SYMS:
            for m in MONTHS:
                make_archive(s.state, sym, m, SIZE)
        yield s


def run(
    server: FakeServer,
    dest: Path,
    *extra: str,
    symbols: str = "BTCUSDT,ETHUSDT",
    frm: str = "2026-09",
    to: str = "2026-10",
) -> int:
    args = ["download", "--symbols", symbols, "--from", frm, "--to", to, "--dest", str(dest)]
    return main([*args, "--base-url", server.url, "--min-gap", "0", *extra])


def summary(out: str) -> dict[str, int]:
    m = re.search(r"fetched (\d+), skipped (\d+), missing (\d+), failed (\d+), (\d+) bytes", out)
    assert m, out
    return dict(
        zip(("fetched", "skipped", "missing", "failed", "bytes"), map(int, m.groups()), strict=True)
    )


def zip_path(dest: Path, sym: str, month: str) -> Path:
    return dest / sym / f"{sym}-aggTrades-{month}.zip"


def gets(server: FakeServer, suffix: str = ".zip") -> list[object]:
    return [r for r in server.state.log if r.method == "GET" and r.path.endswith(suffix)]


# ------------------------------------------------------------ periods


def test_monthly_periods_are_inclusive_and_cross_the_year() -> None:
    assert periods("2025-11", "2026-02", daily=False) == [
        "2025-11",
        "2025-12",
        "2026-01",
        "2026-02",
    ]
    assert periods("2026-10", "2026-10", daily=False) == ["2026-10"]


def test_daily_periods_are_inclusive() -> None:
    assert periods("2026-02-27", "2026-03-02", daily=True) == [
        "2026-02-27",
        "2026-02-28",
        "2026-03-01",
        "2026-03-02",
    ]


@pytest.mark.parametrize(
    ("a", "b", "daily"),
    [
        ("2026-10", "2026-09", False),
        ("2026-13", "2026-14", False),
        ("2026-10-01", "2026-10-02", False),
        ("2026-10", "2026-11", True),
        ("x", "y", False),
    ],
)
def test_bad_periods_are_refused(a: str, b: str, daily: bool) -> None:
    with pytest.raises(ValueError):
        periods(a, b, daily=daily)


def test_file_spec_names_and_urls() -> None:
    f = FileSpec("BTCUSDT", "2026-10", daily=False)
    assert f.name == "BTCUSDT-aggTrades-2026-10.zip"
    assert f.path == "monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-10.zip"
    d = FileSpec("BTCUSDT", "2026-10-05", daily=True)
    assert d.path == "daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-10-05.zip"


# ------------------------------------------------------------ the happy path


def test_downloads_verifies_and_lays_out_files(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(server, tmp_path) == 0
    s = summary(capsys.readouterr().out)
    assert s == {"fetched": 4, "skipped": 0, "missing": 0, "failed": 0, "bytes": 4 * SIZE}
    for sym in SYMS:
        for m in MONTHS:
            p = zip_path(tmp_path, sym, m)
            assert p.read_bytes() == server.state.files[archive_path(sym, m)]
            assert p.with_name(p.name + ".CHECKSUM").is_file()
    assert not list(tmp_path.rglob("*.part"))


def test_a_verified_file_is_skipped_and_a_damaged_one_is_fetched_again(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(server, tmp_path) == 0
    capsys.readouterr()
    n = len(gets(server))
    assert run(server, tmp_path) == 0
    assert summary(capsys.readouterr().out)["skipped"] == 4
    assert len(gets(server)) == n  # no body fetched again
    p = zip_path(tmp_path, "BTCUSDT", "2026-10")
    raw = bytearray(p.read_bytes())
    raw[10] ^= 0xFF
    p.write_bytes(bytes(raw))
    assert run(server, tmp_path) == 0
    s = summary(capsys.readouterr().out)
    assert (s["fetched"], s["skipped"]) == (1, 3)
    assert p.read_bytes() == server.state.files[archive_path("BTCUSDT", "2026-10")]


def test_daily_mode_uses_the_daily_path(tmp_path: Path) -> None:
    with FakeServer() as s:
        make_archive(s.state, "BTCUSDT", "2026-10-05", SIZE, kind="daily")
        args = [
            "download",
            "--symbols",
            "BTCUSDT",
            "--daily",
            "--from",
            "2026-10-05",
            "--to",
            "2026-10-05",
            "--dest",
            str(tmp_path),
            "--base-url",
            s.url,
            "--min-gap",
            "0",
        ]
        assert main(args) == 0
    assert (tmp_path / "BTCUSDT" / "BTCUSDT-aggTrades-2026-10-05.zip").is_file()


# ------------------------------------------------------------ resume


def test_resume_after_a_cut_connection_continues_from_the_cut(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.cut[path] = [SIZE * 4 // 10]
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]
    ranged = [r for r in server.state.log if r.method == "GET" and r.path == path and r.range]
    assert ranged and ranged[0].range == f"bytes={SIZE * 4 // 10}-"


def test_a_server_that_ignores_range_restarts_the_file_not_appends(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.cut[path] = [SIZE // 2]
    server.state.ignore_range = True
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]


def test_a_partial_file_from_an_earlier_run_is_resumed(server: FakeServer, tmp_path: Path) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.cut[path] = [10] * 10  # every try is cut after 10 bytes: the first run gives up
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 1
    part = zip_path(tmp_path, "BTCUSDT", "2026-10").with_name("BTCUSDT-aggTrades-2026-10.zip.part")
    assert part.is_file()
    assert part.stat().st_size > 0
    server.state.cut.clear()
    server.state.log.clear()
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]
    assert any(r.range for r in server.state.log if r.path == path)
    assert not part.exists()


def test_a_complete_part_file_is_verified_and_moved_without_a_download(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    part = zip_path(tmp_path, "BTCUSDT", "2026-10").with_name("BTCUSDT-aggTrades-2026-10.zip.part")
    part.parent.mkdir(parents=True)
    part.write_bytes(server.state.files[path])  # the run died right before the rename
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]


# ------------------------------------------------------------ checksums


def test_a_wrong_body_is_retried_then_accepted(server: FakeServer, tmp_path: Path) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.corrupt[path] = 2
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]
    assert len(gets(server)) == 3  # two bad bodies, one good


def test_a_body_that_never_matches_is_reported_failed_and_leaves_nothing(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.corrupt[path] = 99
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 1
    cap = capsys.readouterr()
    assert summary(cap.out)["failed"] == 1
    assert "checksum" in cap.err
    assert "BTCUSDT-aggTrades-2026-10.zip" in cap.err
    assert not zip_path(tmp_path, "BTCUSDT", "2026-10").exists()
    assert not list(tmp_path.rglob("*.part"))  # a bad file is never kept to be resumed
    assert len(gets(server)) == 3  # at most 3 downloads


def test_a_checksum_file_that_is_not_a_hash_is_a_failure(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.files[path + ".CHECKSUM"] = b"<html>oops</html>"
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 1


# ------------------------------------------------------------ missing, unreachable, retries


def test_an_unpublished_month_is_missing_not_failed_and_the_rest_continues(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    del server.state.files[archive_path("ETHUSDT", "2026-10")]
    del server.state.files[archive_path("ETHUSDT", "2026-10") + ".CHECKSUM"]
    assert run(server, tmp_path) == 1
    cap = capsys.readouterr()
    s = summary(cap.out)
    assert (s["fetched"], s["missing"], s["failed"]) == (3, 1, 0)
    assert "ETHUSDT-aggTrades-2026-10" in cap.err


def test_an_unreachable_host_exits_two_with_one_clear_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0))
        port = sk.getsockname()[1]  # nothing listens here once the socket is closed
    args = [
        "download",
        "--symbols",
        "BTCUSDT",
        "--from",
        "2026-10",
        "--to",
        "2026-10",
        "--dest",
        str(tmp_path),
        "--base-url",
        f"http://127.0.0.1:{port}/data/spot",
        "--min-gap",
        "0",
    ]
    assert main(args) == 2
    err = capsys.readouterr().err.strip().splitlines()
    assert len(err) == 1
    assert f"127.0.0.1:{port}" in err[0]
    assert "own machine" in err[0]


def test_429_and_5xx_are_retried_with_a_backoff(server: FakeServer, tmp_path: Path) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.fail_once[path + ".CHECKSUM"] = [429, 503]
    server.state.fail_once[path] = [502]
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    assert zip_path(tmp_path, "BTCUSDT", "2026-10").read_bytes() == server.state.files[path]


def test_a_permanent_server_error_is_a_failure_after_three_retries(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.fail_once[path + ".CHECKSUM"] = [500] * 10
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 1
    assert (
        len(
            [
                r
                for r in server.state.log
                if r.path.endswith(".CHECKSUM")
                and "BTCUSDT-aggTrades-2026-10" in r.path
                and r.method == "GET"
            ]
        )
        <= 5
    )


# ------------------------------------------------------------ politeness


def test_one_second_between_requests_and_a_generic_user_agent(
    server: FakeServer, tmp_path: Path
) -> None:
    now = [0.0]
    slept: list[float] = []

    def sleep(s: float) -> None:
        slept.append(s)
        now[0] += s

    d = Downloader(server.url, tmp_path, clock=lambda: now[0], sleep=sleep, min_gap=1.0)
    files = [FileSpec(sym, m, daily=False) for sym in SYMS for m in MONTHS]
    summary_ = d.run(d.plan(files))
    assert summary_.failed == 0
    requests_made = len(server.state.log)
    assert requests_made >= 12
    assert sum(slept) >= requests_made - 1 - 1e-6  # a second between neighbours
    agents = {r.user_agent for r in server.state.log}
    assert len(agents) == 1
    ua = agents.pop() or ""
    assert ua.startswith("paper-trading-uni-project")
    assert "@" not in ua


def test_the_gap_cannot_be_lowered_for_the_real_host(tmp_path: Path) -> None:
    d = Downloader("https://data.binance.vision/data/spot", tmp_path, min_gap=0.0)
    assert d.min_gap >= 1.0
    local = Downloader("http://127.0.0.1:1/data/spot", tmp_path, min_gap=0.0)
    assert local.min_gap == 0.0


# ------------------------------------------------------------ dry run, budget, disk


def test_dry_run_sums_the_sizes_and_downloads_nothing(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(server, tmp_path, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "4 files" in out
    assert str(4 * SIZE) in out.replace(",", "").replace("_", "")
    assert "free" in out.lower()
    assert not gets(server)
    assert not list(tmp_path.rglob("*.zip"))
    assert {r.method for r in server.state.log} == {"HEAD"}


def test_dry_run_counts_only_what_is_still_missing(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(server, tmp_path, symbols="BTCUSDT") == 0
    capsys.readouterr()
    assert run(server, tmp_path, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "2 to fetch" in out
    assert "2 already here" in out


def test_dry_run_reports_unpublished_months(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    del server.state.files[archive_path("BTCUSDT", "2026-09")]
    assert run(server, tmp_path, "--dry-run") == 1
    assert "BTCUSDT-aggTrades-2026-09" in capsys.readouterr().err


def test_max_gb_stops_the_run_and_says_so(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    budget_gb = 2.5 * SIZE / 1e9  # room for two files, not three
    assert run(server, tmp_path, "--max-gb", f"{budget_gb:.10f}") == 1
    cap = capsys.readouterr()
    s = summary(cap.out)
    assert s["fetched"] == 2
    assert "--max-gb" in cap.err
    assert len(list(tmp_path.rglob("*.zip"))) == 2


def test_not_enough_disk_refuses_before_downloading(
    server: FakeServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        "dataset_prep.download.shutil.disk_usage",
        lambda _p: SimpleNamespace(total=100, used=99, free=1_000),
    )
    assert run(server, tmp_path) == 1
    assert "disk" in capsys.readouterr().err.lower()
    assert not gets(server)


# ------------------------------------------------------------ arguments


@pytest.mark.parametrize(
    "extra",
    [
        ["--from", "2026-10", "--to", "2026-09"],
        ["--from", "oct", "--to", "nov"],
        ["--symbols", "btc"],
        ["--symbols", ""],
        ["--plan", "C"],
        ["--max-gb", "0"],
        ["--max-gb", "-1"],
    ],
)
def test_bad_arguments_exit_one_with_an_error_line(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str]
) -> None:
    base = {"--symbols": "BTCUSDT", "--from": "2026-09", "--to": "2026-10"}
    given = dict(zip(extra[::2], extra[1::2], strict=True))
    merged = {**base, **given}
    args = ["download", "--dest", str(tmp_path), "--base-url", server.url, "--min-gap", "0"]
    for k, v in merged.items():
        args += [k, v]
    if "--plan" in given:
        args = args  # the plan option is passed as given
    assert main(args) == 1
    assert capsys.readouterr().err.startswith("error:")
    assert not gets(server)


def test_checksum_helper_is_sha256_of_the_body(server: FakeServer, tmp_path: Path) -> None:
    assert run(server, tmp_path, symbols="BTCUSDT", frm="2026-10") == 0
    p = zip_path(tmp_path, "BTCUSDT", "2026-10")
    side = p.with_name(p.name + ".CHECKSUM").read_text(encoding="utf-8").split()[0]
    assert side == hashlib.sha256(p.read_bytes()).hexdigest()
