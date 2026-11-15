"""Tests added after the fresh-context review of the downloader (E2a.3)."""

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from dataset_prep.cli import main
from dataset_prep.download import Downloader, FileSpec, _copy

from .fake_binance import FakeServer, archive_path, make_archive

SIZE = 100_000
SYMS = ["BTCUSDT", "ETHUSDT"]
MONTHS = ["2026-09", "2026-10"]


@pytest.fixture
def server() -> Iterator[FakeServer]:
    with FakeServer() as s:
        for sym in SYMS:
            for m in MONTHS:
                make_archive(s.state, sym, m, SIZE)
        yield s


def files() -> list[FileSpec]:
    return [FileSpec(s, m, daily=False) for s in SYMS for m in MONTHS]


def downloader(server: FakeServer, dest: Path, **kw: Any) -> Downloader:
    kw.setdefault("min_gap", 0.0)
    return Downloader(server.url, dest, **kw)


def cli(server: FakeServer, dest: Path, *extra: str) -> int:
    args = ["download", "--symbols", "BTCUSDT,ETHUSDT", "--from", "2026-09", "--to", "2026-10"]
    return main([*args, "--dest", str(dest), "--base-url", server.url, "--min-gap", "0", *extra])


# ------------------------------------------------------------ a stall while reading


def test_a_stalled_checksum_read_fails_that_file_and_the_run_goes_on(
    server: FakeServer, tmp_path: Path
) -> None:
    server.state.stall[archive_path("BTCUSDT", "2026-09") + ".CHECKSUM"] = 1.0
    d = downloader(server, tmp_path, timeout=0.3)
    s = d.run(d.plan(files()))
    assert s.failed >= 1
    assert s.fetched == 3  # the other three files are fine
    assert any("BTCUSDT-aggTrades-2026-09" in p for p in s.problems)


def test_a_stall_inside_the_zip_body_is_a_cut_and_resumes(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.stall[path] = 0.8
    d = downloader(server, tmp_path, timeout=0.3)
    d.run(d.plan([FileSpec("BTCUSDT", "2026-10", daily=False)]))
    server.state.stall.clear()
    s = d.run(d.plan([FileSpec("BTCUSDT", "2026-10", daily=False)]))
    assert s.failed == 0
    assert (
        tmp_path / "BTCUSDT" / "BTCUSDT-aggTrades-2026-10.zip"
    ).read_bytes() == server.state.files[path]


# ------------------------------------------------------------ a body that trickles


class _Trickle:
    """A response that gives `n` bytes per read and takes `seconds` of (fake) time for each."""

    def __init__(self, clock: list[float], seconds: float, total: int) -> None:
        self.clock, self.seconds, self.left = clock, seconds, total

    def read(self, n: int) -> bytes:
        if self.left <= 0:
            return b""
        self.clock[0] += self.seconds
        k = min(n, 1000, self.left)
        self.left -= k
        return b"x" * k


class _Sink:
    def __init__(self) -> None:
        self.size = 0

    def write(self, b: bytes) -> int:
        self.size += len(b)
        return len(b)


def test_a_body_that_crawls_below_the_floor_is_treated_as_a_cut() -> None:
    from dataset_prep.download import _Cut

    now = [0.0]
    with pytest.raises(_Cut):
        _copy(_Trickle(now, seconds=10.0, total=10**6), _Sink(), lambda: now[0])  # type: ignore[arg-type]


def test_a_healthy_body_is_not_mistaken_for_slow() -> None:
    now = [0.0]
    sink = _Sink()
    got = _copy(_Trickle(now, seconds=0.001, total=500_000), sink, lambda: now[0])  # type: ignore[arg-type]
    assert got == sink.size == 500_000


# ------------------------------------------------------------ local errors are not cut connections


def test_a_write_error_stops_the_run_with_a_clear_message(
    server: FakeServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    real_open = Path.open

    def failing(self: Path, mode: str = "r", *a: Any, **k: Any) -> Any:
        if self.name.endswith(".part") and "w" in mode + "a":
            if "b" in mode and ("w" in mode or "a" in mode):
                raise OSError(28, "No space left on device")
        return real_open(self, mode, *a, **k)

    monkeypatch.setattr(Path, "open", failing)
    assert cli(server, tmp_path) == 1
    err = capsys.readouterr().err
    assert "cannot write" in err
    assert "No space left" in err
    zip_gets = [r for r in server.state.log if r.method == "GET" and r.path.endswith(".zip")]
    assert len(zip_gets) == 1  # it did not go on hammering the host file after file


# ------------------------------------------------------------ throttled or blocked


def test_three_failed_files_in_a_row_stop_the_run(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for sym in SYMS:
        for m in MONTHS:
            server.state.fail_once[archive_path(sym, m) + ".CHECKSUM"] = [500] * 20
    assert cli(server, tmp_path) == 1
    err = capsys.readouterr().err
    assert "in a row" in err
    attempted = {
        r.path for r in server.state.log if r.method == "GET" and r.path.endswith(".CHECKSUM")
    }
    assert len(attempted) == 3  # the fourth file was never tried


@pytest.mark.parametrize("status", [403, 418])
def test_a_block_status_stops_the_run_at_once(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str], status: int
) -> None:
    server.state.fail_once[archive_path("BTCUSDT", "2026-09") + ".CHECKSUM"] = [status] * 10
    assert cli(server, tmp_path) == 1
    err = capsys.readouterr().err.lower()
    assert "blocked" in err or "refus" in err
    gets = [r for r in server.state.log if r.method == "GET"]
    assert len(gets) == 1


def test_retry_after_is_honoured(server: FakeServer, tmp_path: Path) -> None:
    now = [0.0]
    slept: list[float] = []

    def sleep(s: float) -> None:
        slept.append(s)
        now[0] += s

    server.state.retry_after = "7"
    server.state.fail_once[archive_path("BTCUSDT", "2026-10") + ".CHECKSUM"] = [429]
    d = Downloader(server.url, tmp_path, min_gap=0.0, clock=lambda: now[0], sleep=sleep)
    s = d.run(d.plan([FileSpec("BTCUSDT", "2026-10", daily=False)]))
    assert s.failed == 0
    assert max(slept) >= 7


# ------------------------------------------------------------ sizes that are not known


def test_head_without_content_length_is_reported_unknown_in_the_dry_run(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server.state.no_length_head.add(archive_path("BTCUSDT", "2026-10"))
    assert cli(server, tmp_path, "--dry-run") == 1
    assert "size unknown" in capsys.readouterr().err


def test_max_gb_is_checked_after_a_file_whose_size_was_unknown(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for sym in SYMS:
        for m in MONTHS:
            server.state.no_length_head.add(archive_path(sym, m))
    assert cli(server, tmp_path, "--max-gb", f"{1.5 * SIZE / 1e9:.10f}") == 1
    assert "--max-gb" in capsys.readouterr().err
    assert len(list(tmp_path.rglob("*.zip"))) == 2  # one over the budget, then it stopped


# ------------------------------------------------------------ the URL and the host


def test_only_http_and_https_base_urls_are_accepted(tmp_path: Path) -> None:
    for bad in ("file:///tmp/x", "ftp://example.test/x", "data.binance.vision/data/spot", ""):
        with pytest.raises(ValueError):
            Downloader(bad, tmp_path)


def test_the_gap_floor_holds_whatever_the_case_or_port_of_the_real_host(tmp_path: Path) -> None:
    for url in (
        "https://DATA.binance.vision/data/spot",
        "https://data.binance.vision:443/data/spot",
        "https://user@data.binance.vision/data/spot",
    ):
        assert Downloader(url, tmp_path, min_gap=0.0).min_gap >= 1.0


def test_a_redirect_to_another_host_is_not_followed(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server.state.redirect[archive_path("BTCUSDT", "2026-10")] = "http://localhost:1/elsewhere"
    assert cli(server, tmp_path, "--dry-run") == 1
    assert "size unknown" in capsys.readouterr().err


def test_an_absurd_range_is_refused(
    server: FakeServer, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = [
        "download",
        "--symbols",
        "BTCUSDT",
        "--daily",
        "--from",
        "0001-01-01",
        "--to",
        "9999-12-31",
    ]
    assert main([*args, "--dest", str(tmp_path), "--base-url", server.url, "--min-gap", "0"]) == 1
    assert "too many files" in capsys.readouterr().err


# ------------------------------------------------------------ interruption


def test_ctrl_c_ends_the_run_with_a_summary_and_keeps_the_partial_file(
    server: FakeServer, tmp_path: Path
) -> None:
    calls = itertools.count()

    def say(msg: str) -> None:
        if msg.startswith("fetching") and next(calls) == 1:
            raise KeyboardInterrupt

    d = downloader(server, tmp_path, say=say)
    s = d.run(d.plan(files()))
    assert s.interrupted
    assert s.fetched == 1
    assert any("interrupted" in p for p in s.problems)


# ------------------------------------------------------------ a stale server behaviour


def test_a_206_that_starts_in_the_wrong_place_restarts_the_file(
    server: FakeServer, tmp_path: Path
) -> None:
    path = archive_path("BTCUSDT", "2026-10")
    server.state.cut[path] = [SIZE // 2]
    spec = FileSpec("BTCUSDT", "2026-10", daily=False)
    d = downloader(server, tmp_path)
    original = server.state.files[path]
    server.state.files[path] = original  # unchanged; the lie is in the Content-Range header below
    from http.server import BaseHTTPRequestHandler

    sent = BaseHTTPRequestHandler.send_header

    def lying(self: Any, key: str, value: str) -> None:
        if key == "Content-Range" and value.startswith("bytes ") and "-" in value:
            value = "bytes 0-" + value.split("-", 1)[1]
        sent(self, key, value)

    BaseHTTPRequestHandler.send_header = lying  # type: ignore[assignment]
    try:
        s = d.run(d.plan([spec]))
    finally:
        BaseHTTPRequestHandler.send_header = sent  # type: ignore[method-assign]
    assert s.failed == 0
    assert (tmp_path / "BTCUSDT" / "BTCUSDT-aggTrades-2026-10.zip").read_bytes() == original
