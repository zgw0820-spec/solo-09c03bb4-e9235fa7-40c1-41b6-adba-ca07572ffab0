"""Deterministic sample artifacts used by the verifier demo.

The manifest is the source of truth for expected SHA-256 values.  Everything is
generated from fixed byte patterns so a rebuild produces the same digests.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
from datetime import datetime, timezone
from pathlib import Path

SAMPLE_FILES = {
    "sample-alpha.bin": b"CI-ARTIFACT-ALPHA\n" + b"alpha-payload-0123456789\n" * 4096,
    "sample-beta.bin": b"CI-ARTIFACT-BETA\n" + b"beta-payload-abcdefghij\n" * 2048,
    "ping.txt": b"PING\n",
}

FIFO_NAME = "stall.fifo"
DEAF_FIXTURE = "deaf-hold"


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _write_if_changed(path: Path, payload: bytes) -> None:
    if path.is_file():
        if path.read_bytes() == payload:
            return
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(payload)
    os.replace(tmp, path)


def build_artifacts(out_dir: Path) -> dict:
    """Create sample files, the blocking FIFO fixture and manifest.json."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    entries = []
    for name, payload in SAMPLE_FILES.items():
        target = out_dir / name
        _write_if_changed(target, payload)
        entries.append(
            {
                "name": name,
                "path": str(target),
                "kind": "file",
                "size_bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
        )

    fifo = out_dir / FIFO_NAME
    if fifo.exists() and not stat.S_ISFIFO(fifo.lstat().st_mode):
        fifo.unlink()
    if not fifo.exists():
        os.mkfifo(fifo)
    entries.append(
        {
            "name": FIFO_NAME,
            "path": str(fifo),
            "kind": "blocking_fifo",
            "size_bytes": None,
            "sha256": None,
            "description": "Named pipe with no writer: a verify attempt blocks in open().",
        }
    )

    entries.append(
        {
            "name": DEAF_FIXTURE,
            "path": None,
            "kind": "deaf_fixture",
            "size_bytes": None,
            "sha256": None,
            "description": "Worker blocks SIGUSR1 and then sleeps: stack capture times out.",
        }
    )

    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "artifacts": entries,
    }
    manifest_path = out_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    return manifest


def load_manifest(path: Path) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def ensure_artifacts(out_dir: Path) -> dict:
    """Create missing fixtures without rewriting existing hashed files."""
    out_dir = Path(out_dir)
    manifest_path = out_dir / "manifest.json"
    if manifest_path.is_file():
        manifest = load_manifest(manifest_path)
        if all((out_dir / e["name"]).exists() or e["kind"] == "deaf_fixture" for e in manifest["artifacts"]):
            return manifest
    return build_artifacts(out_dir)
