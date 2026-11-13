import json
from pathlib import Path
from typing import Any

import pytest

from probe.cli import main

FIX = str(Path(__file__).parent / "fixtures")
KEYS = ("APCA_API_KEY_ID", "APCA_API_SECRET_KEY", "STOOQ_APIKEY", "TIINGO_API_KEY")


def load(out: Path) -> dict[str, Any]:
    return json.loads((out / "report.json").read_text(encoding="utf-8"))  # type: ignore[no-any-return]


def by_id(out: Path) -> dict[str, dict[str, Any]]:
    return {s["id"]: s for s in load(out)["sources"]}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for k in KEYS:
        monkeypatch.delenv(k, raising=False)


def test_list_shows_ids_and_key_presence_never_values(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("APCA_API_KEY_ID", "fake-id-123")
    assert main(["--list"]) == 0
    text = capsys.readouterr().out
    assert "binance_daily" in text
    assert "synthetic" in text
    assert "fake-id-123" not in text
    alpaca = next(line for line in text.splitlines() if line.startswith("alpaca_rest"))
    assert "key: no" in alpaca  # only one of the two keys is set
    monkeypatch.setenv("APCA_API_SECRET_KEY", "fake-secret-456")
    main(["--list"])
    alpaca = next(
        line for line in capsys.readouterr().out.splitlines() if line.startswith("alpaca_rest")
    )
    assert "key: yes" in alpaca


def test_offline_run_writes_both_reports(tmp_path: Path) -> None:
    assert main(["--offline-fixtures", FIX, "--out", str(tmp_path)]) == 0
    by = by_id(tmp_path)
    assert by["binance_daily"]["status"] == "ok"
    assert by["binance_daily"]["timestamp_unit"] == "microseconds"
    assert by["binance_klines"]["status"] == "ok"
    assert by["binance_rest_api"]["status"] == "geoblocked"
    assert by["binance_rest_vision"]["status"] == "ok"
    assert by["alpaca_rest"]["status"] == "skipped"
    assert by["stooq"]["status"] == "needs_key"
    assert by["kraken_bulk"]["status"] == "skipped"
    assert by["synthetic"]["status"] == "ok"
    assert "binance_ws" not in by  # needs --live
    md = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "Recommendation: Plan A" in md
    assert "Download estimate" in md


def test_sources_flag_runs_only_that_source(tmp_path: Path) -> None:
    args = ["--sources", "binance_daily", "--offline-fixtures", FIX, "--out", str(tmp_path)]
    assert main(args) == 0
    assert list(by_id(tmp_path)) == ["binance_daily"]


def test_fake_keys_never_reach_the_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APCA_API_KEY_ID", "fake-id-123")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "fake-secret-456")
    assert main(["--offline-fixtures", FIX, "--out", str(tmp_path)]) == 0
    assert by_id(tmp_path)["alpaca_rest"]["status"] == "failed"  # the fixture answers 401
    for f in tmp_path.iterdir():
        text = f.read_text(encoding="utf-8")
        assert "fake-id-123" not in text
        assert "fake-secret-456" not in text


def test_live_and_extras_add_ids(tmp_path: Path) -> None:
    assert main(["--live", "--extras", "--offline-fixtures", FIX, "--out", str(tmp_path)]) == 0
    by = by_id(tmp_path)
    assert by["binance_ws"]["status"] == "ok"
    assert by["tiingo"]["status"] == "skipped"


def test_max_mb_is_reported_in_both_files(tmp_path: Path) -> None:
    args = ["--max-mb", "0.00001", "--offline-fixtures", FIX, "--out", str(tmp_path)]
    assert main(args) == 0
    assert load(tmp_path)["budget_hit"] is True
    assert "max-mb" in (tmp_path / "report.md").read_text(encoding="utf-8")
