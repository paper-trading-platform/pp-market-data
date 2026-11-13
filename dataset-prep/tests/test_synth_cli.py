import json
from pathlib import Path

import pytest

from dataset_prep.cli import main
from dataset_prep.tickfile import validate_dataset


def synth(out: Path, *extra: str) -> int:
    return main(
        [
            "synth",
            "--seed",
            "42",
            "--symbols",
            "SYN001,SYN002",
            "--days",
            "1",
            "--rate",
            "0.05",
            "--out",
            str(out),
            *extra,
        ]
    )


def snapshot(root: Path) -> dict[str, bytes]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def test_two_runs_are_byte_identical(tmp_path: Path) -> None:
    assert synth(tmp_path / "s1") == 0
    assert synth(tmp_path / "s2") == 0
    a, b = snapshot(tmp_path / "s1"), snapshot(tmp_path / "s2")
    assert a.keys() == b.keys()
    assert len(a) == 3  # manifest plus one file per symbol for one day
    assert a == b  # every .gz and the manifest, createdAt included


def test_output_is_a_valid_synthetic_dataset(tmp_path: Path) -> None:
    assert synth(tmp_path / "s") == 0
    assert validate_dataset(tmp_path / "s") == []
    m = json.loads((tmp_path / "s" / "manifest.json").read_text(encoding="utf-8"))
    assert m["synthetic"] is True
    assert m["source"] == "synthetic"
    assert m["seed"] == 42
    assert [s["symbol"] for s in m["symbols"]] == ["SYN001", "SYN002"]
    assert m["symbols"][0]["files"][0]["date"] == "2025-01-02"
    assert m["symbols"][0]["files"][0]["rows"] > 1000  # about 0.05 * 86400


def test_a_different_seed_changes_the_files(tmp_path: Path) -> None:
    assert synth(tmp_path / "a") == 0
    assert (
        main(
            [
                "synth",
                "--seed",
                "43",
                "--symbols",
                "SYN001,SYN002",
                "--days",
                "1",
                "--rate",
                "0.05",
                "--out",
                str(tmp_path / "b"),
            ]
        )
        == 0
    )
    a, b = snapshot(tmp_path / "a"), snapshot(tmp_path / "b")
    assert a["SYN001/SYN001-2025-01-02.csv.gz"] != b["SYN001/SYN001-2025-01-02.csv.gz"]


def test_created_at_has_a_fixed_default_and_can_be_set(tmp_path: Path) -> None:
    assert synth(tmp_path / "a") == 0
    assert synth(tmp_path / "b", "--created-at", "2030-05-06T07:08:09Z") == 0
    default = json.loads((tmp_path / "a" / "manifest.json").read_text(encoding="utf-8"))[
        "createdAt"
    ]
    custom = json.loads((tmp_path / "b" / "manifest.json").read_text(encoding="utf-8"))["createdAt"]
    assert default == "2025-01-01T00:00:00Z"
    assert custom == "2030-05-06T07:08:09Z"


def test_multi_day_dataset_splits_files_and_continues_seq(tmp_path: Path) -> None:
    out = tmp_path / "s"
    args = [
        "synth",
        "--symbols",
        "SYN001",
        "--start",
        "2025-01-02",
        "--days",
        "3",
        "--rate",
        "0.02",
        "--out",
        str(out),
    ]
    assert main(args) == 0
    assert validate_dataset(out) == []
    files = json.loads((out / "manifest.json").read_text(encoding="utf-8"))["symbols"][0]["files"]
    assert [f["date"] for f in files] == ["2025-01-02", "2025-01-03", "2025-01-04"]
    assert files[1]["firstSeq"] == files[0]["lastSeq"] + 1


def test_defaults_make_a_small_demo_dataset(tmp_path: Path) -> None:
    out = tmp_path / "demo"
    assert main(["synth", "--out", str(out)]) == 0
    assert validate_dataset(out) == []
    rows = sum(
        f["rows"]
        for s in json.loads((out / "manifest.json").read_text(encoding="utf-8"))["symbols"]
        for f in s["files"]
    )
    assert 0 < rows < 1_000_000


def test_refuses_to_overwrite_and_bad_arguments_exit_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert synth(tmp_path / "s") == 0
    assert synth(tmp_path / "s") == 1
    assert "already exists" in capsys.readouterr().err
    for bad in (
        ["--symbols", "btc"],
        ["--days", "0"],
        ["--rate", "0"],
        ["--start", "2025-13-01"],
        ["--seed", "-1"],
        ["--rate", "abc"],
    ):
        assert main(["synth", "--out", str(tmp_path / "x"), *bad]) == 1
        assert capsys.readouterr().err.strip() != ""


def test_unwritable_output_and_bad_values_report_errors_not_tracebacks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("x", encoding="utf-8")
    for extra in (
        ["--out", str(blocker / "sub")],
        ["--created-at", "yesterday"],
        ["--rate", "1e100000000"],
    ):
        args = ["synth", "--out", str(tmp_path / "o"), *extra]
        if extra[0] == "--out":
            args = ["synth", *extra]
        assert main(args) == 1
        assert capsys.readouterr().err.startswith("error:")
