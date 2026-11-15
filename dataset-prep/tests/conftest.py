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
    real_connect = socket.socket.connect

    def only_loopback(self: socket.socket, address: Any, *a: Any, **k: Any) -> Any:
        host = address[0] if isinstance(address, tuple) else address
        if host not in ("127.0.0.1", "::1", "localhost"):
            raise RuntimeError(f"network access is blocked in tests (tried {host})")
        return real_connect(self, address, *a, **k)

    monkeypatch.setattr(socket.socket, "connect", only_loopback)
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
