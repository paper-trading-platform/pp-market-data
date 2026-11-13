"""Tests never touch the network, and the sample datasets are read-only fixtures."""

import shutil
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from .conftest_helpers import FIXTURES


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    def blocked(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("network access is blocked in tests")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    yield


@pytest.fixture
def valid_dir() -> Path:
    return FIXTURES / "valid"


@pytest.fixture
def valid_copy(tmp_path: Path) -> Path:
    """A writable copy of the valid sample, for tests that break it."""
    dest = tmp_path / "valid"
    shutil.copytree(FIXTURES / "valid", dest)
    return dest
