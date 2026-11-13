"""Helpers to break a copy of the valid sample in one controlled way."""

import gzip
import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).parent / "fixtures" / "ticks"
INVALID_CASES = sorted(p.name for p in (FIXTURES / "invalid").iterdir())


def rewrite_manifest(root: Path, mutate: Callable[[dict[str, Any]], object]) -> None:
    path = root / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    mutate(manifest)
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def rewrite_file(root: Path, rel: str, change: Callable[[str], str]) -> None:
    """Change a tick file's text and keep the manifest's sha256 honest, so only the
    intended problem is left to find."""
    f = root / rel
    f.write_bytes(gzip.compress(change(gzip.decompress(f.read_bytes()).decode()).encode()))
    digest = hashlib.sha256(f.read_bytes()).hexdigest()

    def fix(manifest: dict[str, Any]) -> None:
        for s in manifest["symbols"]:
            for entry in s["files"]:
                if entry["path"] == rel:
                    entry["sha256"] = digest

    rewrite_manifest(root, fix)
