import re
import subprocess
import sys
from pathlib import Path

import pytest

from dataset_prep.cli import main

from .conftest_helpers import FIXTURES


def test_validate_valid_prints_ok_and_exits_zero(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["validate", str(FIXTURES / "valid")]) == 0
    assert capsys.readouterr().out.strip() == "OK 80 rows"


def test_validate_invalid_prints_problems_and_exits_one(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["validate", str(FIXTURES / "invalid" / "seq-gap")]) == 1
    cap = capsys.readouterr()
    assert cap.out == ""
    assert re.search(r"BTCUSDT-2026-01-02\.csv\.gz:\d+: seq gap", cap.err)


def test_validate_missing_directory_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["validate", str(tmp_path / "nope")]) == 1
    assert "manifest" in capsys.readouterr().err


def test_installed_command_runs(valid_dir: Path) -> None:
    """The `dataset-prep` console script from pyproject, as acceptance check 3 runs it."""
    exe = Path(sys.executable).parent / (
        "dataset-prep.exe" if sys.platform == "win32" else "dataset-prep"
    )
    done = subprocess.run([str(exe), "validate", str(valid_dir)], capture_output=True, text=True)  # noqa: S603
    assert done.returncode == 0
    assert done.stdout.strip() == "OK 80 rows"
