import copy
import gzip
import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from dataset_prep.tickfile import (
    Tick,
    read_dataset,
    validate_dataset,
    write_dataset,
)

DAY_US = 86_400_000_000
META: dict[str, Any] = {
    "dataset_id": "valid",
    "source": "synthetic",
    "synthetic": True,
    "seed": 20260104,
    "created_at": "2026-01-04T00:00:00Z",
}


def load(path: Path) -> dict[str, list[Tick]]:
    return {sym: list(it) for sym, it in read_dataset(path).items()}


def gz_files(root: Path) -> list[Path]:
    return sorted(root.rglob("*.csv.gz"))


def test_roundtrip_valid_sample_csv_is_byte_identical(valid_dir: Path, tmp_path: Path) -> None:
    """Read the E0.2 valid sample and write it again. The decompressed CSV of every file is
    identical, and so is the manifest once the sha256 of the compressed bytes (which depends
    on the zlib build that wrote them) is set aside."""
    out = tmp_path / "again"
    write_dataset(out, ticks_by_symbol=load(valid_dir), **META)
    original = gz_files(valid_dir)
    assert len(original) == 4
    for f in original:
        again = out / f.relative_to(valid_dir)
        assert gzip.decompress(again.read_bytes()) == gzip.decompress(f.read_bytes())

    def strip(m: dict[str, Any]) -> dict[str, Any]:
        m = copy.deepcopy(m)
        for s in m["symbols"]:
            for entry in s["files"]:
                entry["sha256"] = "x"
        return m

    old = json.loads((valid_dir / "manifest.json").read_text(encoding="utf-8"))
    new = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    assert strip(new) == strip(old)
    for s in new["symbols"]:  # our sha256 is the hash of our own compressed bytes
        for entry in s["files"]:
            assert entry["sha256"] == hashlib.sha256((out / entry["path"]).read_bytes()).hexdigest()
    assert validate_dataset(out) == []


def test_write_is_deterministic_byte_identical(valid_dir: Path, tmp_path: Path) -> None:
    ticks = load(valid_dir)
    a, b = tmp_path / "a", tmp_path / "b"
    write_dataset(a, ticks_by_symbol=ticks, **META)
    write_dataset(b, ticks_by_symbol=ticks, **META)
    files = [p.relative_to(a) for p in a.rglob("*") if p.is_file()]
    assert len(files) == 5
    for rel in files:
        assert (a / rel).read_bytes() == (b / rel).read_bytes()


def test_gzip_header_has_no_mtime_and_no_filename(valid_dir: Path, tmp_path: Path) -> None:
    write_dataset(tmp_path / "o", ticks_by_symbol=load(valid_dir), **META)
    for f in gz_files(tmp_path / "o"):
        head = f.read_bytes()[:10]
        assert head[:3] == b"\x1f\x8b\x08"
        assert head[3] == 0  # no flags: no FNAME, no extra, no comment
        assert head[4:8] == b"\x00\x00\x00\x00"  # mtime 0


def test_manifest_is_sorted_and_ends_with_newline(valid_dir: Path, tmp_path: Path) -> None:
    write_dataset(tmp_path / "o", ticks_by_symbol=load(valid_dir), **META)
    text = (tmp_path / "o" / "manifest.json").read_text(encoding="utf-8")
    assert text.endswith("}\n")
    assert json.dumps(json.loads(text), indent=2, sort_keys=True) + "\n" == text


def tick(sym: str, ts: int, seq: int, side: str = "buy") -> Tick:
    return Tick(sym, ts, seq, 100_000_000 + seq, 50_000_000, side)  # type: ignore[arg-type]


def test_day_split_is_utc_and_seq_continues(tmp_path: Path) -> None:
    day2 = 20_455 * DAY_US  # 2026-01-02 00:00:00 UTC
    ticks = [
        tick("BTCUSDT", day2 + DAY_US - 1, 1),  # 23:59:59.999999
        tick("BTCUSDT", day2 + DAY_US, 2),  # 00:00:00 the next day
        tick("BTCUSDT", day2 + DAY_US + 5, 3),
    ]
    m = write_dataset(tmp_path / "o", ticks_by_symbol={"BTCUSDT": ticks}, **META)
    files = m["symbols"][0]["files"]
    assert [f["date"] for f in files] == ["2026-01-02", "2026-01-03"]
    assert [(f["rows"], f["firstSeq"], f["lastSeq"]) for f in files] == [(1, 1, 1), (2, 2, 3)]
    assert (tmp_path / "o" / "BTCUSDT" / "BTCUSDT-2026-01-03.csv.gz").is_file()
    assert validate_dataset(tmp_path / "o") == []


@pytest.mark.parametrize(
    "ticks",
    [
        [tick("BTCUSDT", 5, 1), tick("BTCUSDT", 4, 2)],  # time goes back
        [tick("BTCUSDT", 5, 2)],  # seq must start at 1
        [tick("BTCUSDT", 5, 1), tick("BTCUSDT", 6, 3)],  # gap
        [tick("BTCUSDT", 5, 1), tick("BTCUSDT", 6, 1)],  # repeat
        [tick("ETHUSDT", 5, 1)],  # tick of another symbol
        [],  # no rows
    ],
)
def test_writer_refuses_ticks_that_break_the_format(tmp_path: Path, ticks: list[Tick]) -> None:
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "o", ticks_by_symbol={"BTCUSDT": ticks}, **META)


def test_writer_refuses_bad_arguments(tmp_path: Path) -> None:
    ok = {"BTCUSDT": [tick("BTCUSDT", 5, 1)]}
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "a", ticks_by_symbol={}, **META)
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "b", ticks_by_symbol=ok, **{**META, "source": "kraken"})
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "c", ticks_by_symbol=ok, **{**META, "created_at": "yesterday"})
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "d", ticks_by_symbol=ok, **{**META, "dataset_id": ""})
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "e", ticks_by_symbol=ok, **{**META, "seed": 1.5})
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "f", ticks_by_symbol={"btc": ok["BTCUSDT"]}, **META)


def test_writer_will_not_overwrite_a_dataset(valid_copy: Path) -> None:
    with pytest.raises(FileExistsError):
        write_dataset(valid_copy, ticks_by_symbol={"BTCUSDT": [tick("BTCUSDT", 5, 1)]}, **META)


def test_writer_accepts_one_shot_iterators(tmp_path: Path) -> None:
    gen = (tick("BTCUSDT", 10 + i, 1 + i) for i in range(5))
    m = write_dataset(tmp_path / "o", ticks_by_symbol={"BTCUSDT": gen}, **META)
    assert m["symbols"][0]["files"][0]["rows"] == 5


def test_reader_streams_lazily(valid_dir: Path) -> None:
    per_symbol = read_dataset(valid_dir)
    assert sorted(per_symbol) == ["BTCUSDT", "ETHUSDT"]
    it = per_symbol["BTCUSDT"]
    assert iter(it) is it  # an iterator, not a list
    first = next(it)
    assert first == Tick("BTCUSDT", 1767312000000000, 1, 9_500_000_000_000, 100_000_000, "unknown")
    assert [t.seq for t in it] == list(range(2, 41))  # continues into the second day


def test_reader_reports_bad_row_with_file_and_line(valid_copy: Path) -> None:
    f = valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-02.csv.gz"
    lines = gzip.decompress(f.read_bytes()).decode().split("\n")
    lines[3] = "BTCUSDT,1,3,1.5,1.00000000,buy"
    f.write_bytes(gzip.compress("\n".join(lines).encode()))
    with pytest.raises(ValueError, match=r"BTCUSDT-2026-01-02\.csv\.gz:4:"):
        list(read_dataset(valid_copy)["BTCUSDT"])


ticks_strategy = st.lists(
    st.tuples(
        st.integers(min_value=0, max_value=4 * DAY_US),  # four UTC days from the epoch
        st.integers(min_value=1, max_value=10**15),
        st.integers(min_value=1, max_value=10**12),
        st.sampled_from(["buy", "sell", "unknown"]),
    ),
    min_size=1,
    max_size=40,
)


def build(sym: str, rows: list[tuple[int, int, int, str]]) -> list[Tick]:
    ordered = sorted(rows, key=lambda r: r[0])
    return [Tick(sym, ts, i + 1, p, q, s) for i, (ts, p, q, s) in enumerate(ordered)]  # type: ignore[arg-type]


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(a=ticks_strategy, b=ticks_strategy)
def test_write_then_read_returns_the_same_ticks(
    a: list[tuple[int, int, int, str]], b: list[tuple[int, int, int, str]]
) -> None:
    data = {"BTCUSDT": build("BTCUSDT", a), "ETHUSDT": build("ETHUSDT", b)}
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "ds"
        write_dataset(out, ticks_by_symbol=data, **META)
        assert validate_dataset(out) == []
        assert load(out) == data


def test_failed_write_leaves_nothing_behind(tmp_path: Path) -> None:
    bad = {"BTCUSDT": [tick("BTCUSDT", 5, 1), tick("BTCUSDT", 6, 3)]}
    with pytest.raises(ValueError):
        write_dataset(tmp_path / "new", ticks_by_symbol=bad, **META)
    assert not (tmp_path / "new").exists()
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(ValueError):
        write_dataset(empty, ticks_by_symbol=bad, **META)
    assert list(empty.iterdir()) == []


def test_iterator_that_fails_midway_leaves_nothing_behind(tmp_path: Path) -> None:
    def broken() -> Any:
        yield tick("BTCUSDT", 5, 1)
        raise RuntimeError("source died")

    with pytest.raises(RuntimeError):
        write_dataset(tmp_path / "o", ticks_by_symbol={"BTCUSDT": broken()}, **META)
    assert not (tmp_path / "o").exists()


def test_writer_refuses_things_that_are_not_ticks(tmp_path: Path) -> None:
    class Duck:
        symbol = "BTCUSDT"
        ts_us = 1.0
        seq = 1
        price = 1
        qty = 1
        side = "buy"

    with pytest.raises(TypeError):
        write_dataset(tmp_path / "o", ticks_by_symbol={"BTCUSDT": [Duck()]}, **META)  # type: ignore[list-item]


def test_reader_reports_a_broken_manifest_as_value_error(valid_copy: Path) -> None:
    (valid_copy / "manifest.json").write_text('{"symbols": [{"files": []}]}', encoding="utf-8")
    with pytest.raises(ValueError, match="manifest"):
        read_dataset(valid_copy)
