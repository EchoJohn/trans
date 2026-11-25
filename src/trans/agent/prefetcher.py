"""Chunk prefetcher: Range HTTP, rclone, bundle packer, and non-Range sequential fallback."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
from pathlib import Path
from typing import Awaitable, Callable

import httpx

from trans.agent.resolvers.base import ResolvedFile
from trans.agent.state import AgentStore
from trans.common.config import AgentConfig
from trans.common.models import BundleEntry, ChunkKind, ChunkStatus, JobStatus

logger = logging.getLogger("trans.agent.prefetcher")

STREAM_BLOCK_SIZE = 256 * 1024  # 256 KiB


class PermanentFetchError(Exception):
    """Non-retryable fetch error (e.g. 404, 403, ETag mismatch)."""


class TransientFetchError(Exception):
    """Retryable fetch error (e.g. network drop, 429, 5xx)."""


class Prefetcher:
    """Executes origin downloads into chunk files on the VPS buffer directory."""

    def __init__(
        self,
        config: AgentConfig,
        store: AgentStore,
        http_client: httpx.AsyncClient,
    ) -> None:
        self.config = config
        self.store = store
        self.http_client = http_client

    async def fetch_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> str:
        """Download a single slice or bundle chunk with retry, returning its SHA-256 hex digest."""
        chunk = self.store.get_chunk(job_id, file_idx, chunk_idx)
        if not chunk:
            raise PermanentFetchError(f"Chunk not found: {job_id}/{file_idx}/{chunk_idx}")

        part_path = self.store.chunk_part_path(job_id, file_idx, chunk_idx)
        bin_path = self.store.chunk_path(job_id, file_idx, chunk_idx)
        part_path.parent.mkdir(parents=True, exist_ok=True)

        kind = ChunkKind(chunk["kind"])
        length = int(chunk["length"])
        offset = int(chunk["offset"])

        # Fast-path zero-length chunk
        if length == 0:
            part_path.write_bytes(b"")
            os.replace(part_path, bin_path)
            return hashlib.sha256(b"").hexdigest()

        max_attempts = max(1, self.config.max_retries)
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            # Stop if job cancelled
            job = self.store.get_job_row(job_id)
            if not job or job["status"] != JobStatus.ACTIVE.value:
                part_path.unlink(missing_ok=True)
                raise asyncio.CancelledError("Job is no longer active")
            try:
                if kind == ChunkKind.BUNDLE:
                    entries = [BundleEntry.model_validate(e) for e in json.loads(chunk["entries_json"])]
                    digest = await self._fetch_bundle(job_id, entries, part_path, length)
                else:
                    rf = self.store.get_file_meta(job_id, file_idx)
                    if not rf:
                        raise PermanentFetchError(f"Missing file metadata for {job_id}/{file_idx}")
                    digest = await self._fetch_slice(rf, offset, length, part_path)
                os.replace(part_path, bin_path)
                return digest
            except PermanentFetchError:
                part_path.unlink(missing_ok=True)
                raise
            except asyncio.CancelledError:
                part_path.unlink(missing_ok=True)
                raise
            except Exception as exc:
                last_exc = exc
                part_path.unlink(missing_ok=True)
                if attempt >= max_attempts:
                    break
                delay = min(30.0, (1.5 ** (attempt - 1)) + random.uniform(0, 0.5))
                logger.warning(
                    "Transient error fetching %s/%s/%s (attempt %d/%d): %s; retrying in %.1fs",
                    job_id,
                    file_idx,
                    chunk_idx,
                    attempt,
                    max_attempts,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)

        raise TransientFetchError(
            f"Failed after {max_attempts} attempts for {job_id}/{file_idx}/{chunk_idx}: {last_exc}"
        )

    async def _fetch_slice(
        self,
        rf: ResolvedFile,
        offset: int,
        length: int,
        dest_part: Path,
    ) -> str:
        if rf.backend == "rclone":
            return await self._fetch_rclone_range(rf, offset, length, dest_part)
        return await self._fetch_http_range(rf, offset, length, dest_part)

    async def _fetch_http_range(
        self,
        rf: ResolvedFile,
        offset: int,
        length: int,
        dest_part: Path,
    ) -> str:
        assert rf.url is not None
        headers = dict(rf.headers)
        end = offset + length - 1
        headers["Range"] = f"bytes={offset}-{end}"

        hasher = hashlib.sha256()
        written = 0
        try:
            async with self.http_client.stream(
                "GET", rf.url, headers=headers, follow_redirects=True
            ) as resp:
                if resp.status_code in (401, 403, 404, 410):
                    raise PermanentFetchError(f"Origin returned HTTP {resp.status_code} for {rf.rel_path}")
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise TransientFetchError(f"Origin returned HTTP {resp.status_code} for {rf.rel_path}")
                if resp.status_code == 200:
                    # Acceptable only if this slice covers the entire file from offset 0
                    if offset != 0 or length != rf.size:
                        raise PermanentFetchError(
                            f"Origin ignored Range header (returned 200) for {rf.rel_path}"
                        )
                elif resp.status_code != 206:
                    raise TransientFetchError(f"Unexpected HTTP {resp.status_code} for {rf.rel_path}")

                # Check ETag consistency if both present
                resp_etag = resp.headers.get("etag")
                if rf.etag and resp_etag and resp_etag != rf.etag:
                    raise PermanentFetchError(
                        f"Origin ETag changed for {rf.rel_path}: expected {rf.etag}, got {resp_etag}"
                    )

                with dest_part.open("wb") as f:
                    async for block in resp.aiter_bytes(STREAM_BLOCK_SIZE):
                        if not block:
                            continue
                        f.write(block)
                        hasher.update(block)
                        written += len(block)
        except (PermanentFetchError, TransientFetchError, asyncio.CancelledError):
            raise
        except httpx.HTTPError as exc:
            raise TransientFetchError(f"HTTP stream error for {rf.rel_path}: {exc}") from exc

        if written != length:
            raise TransientFetchError(
                f"Short/long read for {rf.rel_path}@{offset}: expected {length}, got {written}"
            )
        return hasher.hexdigest()

    async def _fetch_rclone_range(
        self,
        rf: ResolvedFile,
        offset: int,
        length: int,
        dest_part: Path,
    ) -> str:
        assert rf.rclone_spec is not None
        cmd = [
            self.config.rclone_bin,
            "cat",
            "--offset",
            str(offset),
            "--count",
            str(length),
            *rf.rclone_extra_args,
            rf.rclone_spec,
        ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as exc:
            raise PermanentFetchError(f"rclone binary not found: {self.config.rclone_bin}") from exc

        assert proc.stdout is not None and proc.stderr is not None
        hasher = hashlib.sha256()
        written = 0
        try:
            with dest_part.open("wb") as f:
                while True:
                    block = await proc.stdout.read(STREAM_BLOCK_SIZE)
                    if not block:
                        break
                    f.write(block)
                    hasher.update(block)
                    written += len(block)
            stderr_bytes = await proc.stderr.read()
            rc = await proc.wait()
        except asyncio.CancelledError:
            proc.kill()
            await proc.wait()
            raise

        if rc != 0:
            raise TransientFetchError(
                f"rclone cat failed (rc={rc}): {stderr_bytes.decode(errors='replace').strip()}"
            )
        if written != length:
            raise TransientFetchError(
                f"rclone cat size mismatch for {rf.rel_path}: expected {length}, got {written}"
            )
        return hasher.hexdigest()

    async def _fetch_bundle(
        self,
        job_id: str,
        entries: list[BundleEntry],
        dest_part: Path,
        expected_total: int,
    ) -> str:
        bundle_hasher = hashlib.sha256()
        total_written = 0
        with dest_part.open("wb") as out:
            for entry in entries:
                if entry.length == 0:
                    continue
                rf = self.store.get_file_meta(job_id, entry.file_idx)
                if not rf:
                    raise PermanentFetchError(f"Missing file meta {job_id}/{entry.file_idx}")
                file_hasher = hashlib.sha256()
                file_written = 0

                if rf.backend == "rclone":
                    assert rf.rclone_spec is not None
                    cmd = [self.config.rclone_bin, "cat", *rf.rclone_extra_args, rf.rclone_spec]
                    proc = await asyncio.create_subprocess_exec(
                        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
                    )
                    assert proc.stdout is not None and proc.stderr is not None
                    while True:
                        block = await proc.stdout.read(STREAM_BLOCK_SIZE)
                        if not block:
                            break
                        out.write(block)
                        bundle_hasher.update(block)
                        file_hasher.update(block)
                        file_written += len(block)
                    stderr_bytes = await proc.stderr.read()
                    rc = await proc.wait()
                    if rc != 0:
                        raise TransientFetchError(
                            f"rclone cat failed for bundle file {rf.rel_path}: "
                            f"{stderr_bytes.decode(errors='replace').strip()}"
                        )
                else:
                    assert rf.url is not None
                    try:
                        async with self.http_client.stream(
                            "GET", rf.url, headers=dict(rf.headers), follow_redirects=True
                        ) as resp:
                            if resp.status_code in (401, 403, 404, 410):
                                raise PermanentFetchError(
                                    f"Origin returned HTTP {resp.status_code} for {rf.rel_path}"
                                )
                            if resp.status_code >= 400:
                                raise TransientFetchError(
                                    f"Origin returned HTTP {resp.status_code} for {rf.rel_path}"
                                )
                            async for block in resp.aiter_bytes(STREAM_BLOCK_SIZE):
                                if not block:
                                    continue
                                out.write(block)
                                bundle_hasher.update(block)
                                file_hasher.update(block)
                                file_written += len(block)
                    except (PermanentFetchError, TransientFetchError, asyncio.CancelledError):
                        raise
                    except httpx.HTTPError as exc:
                        raise TransientFetchError(f"HTTP error for {rf.rel_path}: {exc}") from exc

                if file_written != entry.length:
                    raise TransientFetchError(
                        f"Bundle file size mismatch for {rf.rel_path}: expected {entry.length}, got {file_written}"
                    )
                if rf.sha256 and file_hasher.hexdigest().lower() != rf.sha256.lower():
                    raise TransientFetchError(f"Bundle file SHA-256 mismatch for {rf.rel_path}")
                total_written += file_written

        if total_written != expected_total:
            raise TransientFetchError(
                f"Bundle total mismatch: expected {expected_total}, got {total_written}"
            )
        return bundle_hasher.hexdigest()

    async def stream_non_range_file(
        self,
        job_id: str,
        file_idx: int,
        *,
        acquire_chunk_budget: Callable[[int, int], Awaitable[bool]],
        on_chunk_ready: Callable[[int, str], Awaitable[None]],
        on_chunk_reset: Callable[[int, str], Awaitable[None]],
    ) -> None:
        """Sequentially stream a non-Range origin file, slicing into chunks with budget backpressure.

        If the origin drops the connection mid-stream, restarts from byte 0 and skips already
        READY or ACKED chunks.
        """
        rf = self.store.get_file_meta(job_id, file_idx)
        if not rf or not rf.url:
            raise PermanentFetchError(f"Missing HTTP metadata for non-Range file {job_id}/{file_idx}")

        max_attempts = max(1, self.config.max_retries)
        for attempt in range(1, max_attempts + 1):
            chunks = self.store.get_file_chunks(job_id, file_idx)
            if all(c["status"] in (ChunkStatus.READY.value, ChunkStatus.ACKED.value) for c in chunks):
                return

            active_chunk_idx: int | None = None
            try:
                async with self.http_client.stream(
                    "GET", rf.url, headers=dict(rf.headers), follow_redirects=True
                ) as resp:
                    if resp.status_code in (401, 403, 404, 410):
                        raise PermanentFetchError(
                            f"Origin returned HTTP {resp.status_code} for {rf.rel_path}"
                        )
                    if resp.status_code >= 400:
                        raise TransientFetchError(
                            f"Origin returned HTTP {resp.status_code} for {rf.rel_path}"
                        )

                    aiter = resp.aiter_bytes(STREAM_BLOCK_SIZE)
                    leftover = bytearray()

                    async def read_exact(n: int) -> bytes:
                        out = bytearray()
                        while len(out) < n:
                            if leftover:
                                take = min(n - len(out), len(leftover))
                                out.extend(leftover[:take])
                                del leftover[:take]
                                continue
                            try:
                                blk = await aiter.__anext__()
                            except StopAsyncIteration as exc:
                                raise TransientFetchError(
                                    f"Premature EOF from non-Range origin {rf.rel_path}"
                                ) from exc
                            if blk:
                                leftover.extend(blk)
                        return bytes(out)

                    for ch in chunks:
                        c_idx = int(ch["chunk_idx"])
                        length = int(ch["length"])

                        # Re-check latest chunk status from DB
                        fresh = self.store.get_chunk(job_id, file_idx, c_idx)
                        if not fresh:
                            return
                        if fresh["status"] in (ChunkStatus.READY.value, ChunkStatus.ACKED.value):
                            # Discard bytes without consuming buffer budget
                            remaining = length
                            while remaining > 0:
                                step = min(remaining, STREAM_BLOCK_SIZE)
                                await read_exact(step)
                                remaining -= step
                            continue

                        # Wait for disk budget (pauses reading -> TCP backpressure)
                        acquired = await acquire_chunk_budget(c_idx, length)
                        if not acquired:
                            return
                        active_chunk_idx = c_idx

                        part_path = self.store.chunk_part_path(job_id, file_idx, c_idx)
                        bin_path = self.store.chunk_path(job_id, file_idx, c_idx)
                        part_path.parent.mkdir(parents=True, exist_ok=True)

                        hasher = hashlib.sha256()
                        remaining = length
                        with part_path.open("wb") as f:
                            while remaining > 0:
                                step = min(remaining, STREAM_BLOCK_SIZE)
                                data = await read_exact(step)
                                f.write(data)
                                hasher.update(data)
                                remaining -= len(data)
                        os.replace(part_path, bin_path)
                        active_chunk_idx = None
                        await on_chunk_ready(c_idx, hasher.hexdigest())
                return
            except PermanentFetchError:
                if active_chunk_idx is not None:
                    self.store.chunk_part_path(job_id, file_idx, active_chunk_idx).unlink(missing_ok=True)
                    await on_chunk_reset(active_chunk_idx, "permanent error")
                raise
            except asyncio.CancelledError:
                if active_chunk_idx is not None:
                    self.store.chunk_part_path(job_id, file_idx, active_chunk_idx).unlink(missing_ok=True)
                    await on_chunk_reset(active_chunk_idx, "cancelled")
                raise
            except Exception as exc:
                if active_chunk_idx is not None:
                    self.store.chunk_part_path(job_id, file_idx, active_chunk_idx).unlink(missing_ok=True)
                    await on_chunk_reset(active_chunk_idx, str(exc))
                if attempt >= max_attempts:
                    raise TransientFetchError(
                        f"Non-Range stream failed after {max_attempts} attempts: {exc}"
                    ) from exc
                delay = min(30.0, 1.5 ** (attempt - 1))
                logger.warning(
                    "Non-Range stream dropped for %s/%d (attempt %d/%d): %s; retrying in %.1fs",
                    job_id,
                    file_idx,
                    attempt,
                    max_attempts,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
