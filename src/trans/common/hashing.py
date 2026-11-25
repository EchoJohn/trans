"""Streaming SHA-256 hashing helpers."""

from __future__ import annotations

import hashlib
from pathlib import Path

HASH_BUFFER_SIZE = 1024 * 1024  # 1 MiB


def sha256_file(path: Path) -> str:
    """Compute hex SHA-256 of a file on disk."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            buf = f.read(HASH_BUFFER_SIZE)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
