"""Optional domestic mirror probe (e.g. hf-mirror.com) to bypass VPS when available."""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path
from typing import Callable
from urllib.parse import quote

import httpx

from trans.common.models import Manifest, ManifestFile

logger = logging.getLogger("trans.client.mirror")

MIRROR_BLOCK_SIZE = 256 * 1024


async def try_download_hf_file_from_mirror(
    manifest: Manifest,
    mf: ManifestFile,
    dest_part: Path,
    mirror_base_url: str,
    *,
    on_bytes: Callable[[int], None] | None = None,
) -> bool:
    """Attempt to download an HF file directly from a domestic mirror and verify its SHA-256.

    Returns True only if downloaded completely AND verified (size + SHA-256 when known).
    Returns False on any failure so caller falls back to the VPS relay.
    """
    if manifest.source_type != "hf" or not manifest.repo_id or not manifest.resolved_revision:
        return False

    prefix = {"model": "", "dataset": "datasets/", "space": "spaces/"}.get(
        manifest.repo_type or "model", ""
    )
    url = (
        f"{mirror_base_url.rstrip('/')}/{prefix}{manifest.repo_id}/resolve/"
        f"{manifest.resolved_revision}/{quote(mf.rel_path, safe='/')}"
    )
    dest_part.parent.mkdir(parents=True, exist_ok=True)

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(connect=10.0, read=60.0, write=30.0, pool=10.0),
            follow_redirects=True,
        ) as client:
            async with client.stream("GET", url, headers={"Accept-Encoding": "identity"}) as resp:
                if resp.status_code != 200:
                    return False
                hasher = hashlib.sha256()
                written = 0
                with dest_part.open("wb") as f:
                    async for blk in resp.aiter_bytes(MIRROR_BLOCK_SIZE):
                        if not blk:
                            continue
                        f.write(blk)
                        hasher.update(blk)
                        written += len(blk)
                        if on_bytes:
                            on_bytes(len(blk))
                if written != mf.size:
                    dest_part.unlink(missing_ok=True)
                    return False
                if mf.sha256 and hasher.hexdigest().lower() != mf.sha256.lower():
                    logger.warning(
                        "Mirror SHA-256 mismatch for %s; falling back to VPS relay", mf.rel_path
                    )
                    dest_part.unlink(missing_ok=True)
                    return False
                return True
    except Exception as exc:
        logger.debug("Mirror download failed for %s: %s", mf.rel_path, exc)
        dest_part.unlink(missing_ok=True)
        return False
