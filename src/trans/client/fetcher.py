"""Parallel chunk fetcher & job runner for the lab client."""

from __future__ import annotations

import asyncio
import logging
import shutil
from pathlib import Path
from typing import Callable

from trans.client.assembler import ChecksumMismatchError, FileAssembler
from trans.client.mirror import try_download_hf_file_from_mirror
from trans.client.state import ClientStore
from trans.client.transport import ChunkAlreadyAckedError, RelayTransport
from trans.common.config import ClientConfig
from trans.common.hashing import sha256_file
from trans.common.models import ChunkKind, Manifest, ManifestChunk

logger = logging.getLogger("trans.client.fetcher")


class JobRunner:
    """Orchestrates parallel chunk downloads, verification, assembly, ACK, and resume."""

    def __init__(
        self,
        config: ClientConfig,
        store: ClientStore,
        transport: RelayTransport,
    ) -> None:
        self.config = config
        self.store = store
        self.transport = transport

    def _staging_dir(self, job_id: str) -> Path:
        return self.config.state_dir / "staging" / job_id

    def _staging_chunk_path(self, job_id: str, file_idx: int, chunk_idx: int) -> Path:
        return self._staging_dir(job_id) / f"{file_idx}_{chunk_idx}.chunkpart"

    async def run_job(
        self,
        manifest: Manifest,
        output_dir: Path,
        *,
        layout: str = "dir",
        concurrency: int | None = None,
        try_mirror_first: bool | None = None,
        on_progress: Callable[[int], None] | None = None,
        on_status: Callable[[str], None] | None = None,
    ) -> Path:
        """Download and assemble all files in manifest, resuming any prior local progress."""
        self.store.register_job(manifest, output_dir, layout=layout)
        assembler = FileAssembler(manifest, output_dir, layout=layout)
        workers_count = max(1, concurrency or self.config.concurrency)
        use_mirror = self.config.try_mirror_first if try_mirror_first is None else try_mirror_first

        statuses = self.store.get_chunk_statuses(manifest.job_id)
        remaining_bytes = sum(
            ch.length
            for ch in manifest.chunks
            if statuses.get((ch.file_idx, ch.chunk_idx), "pending") == "pending"
        )
        completed_bytes = manifest.total_size - remaining_bytes
        if on_progress and completed_bytes > 0:
            on_progress(completed_bytes)

        assembler.check_free_space(remaining_bytes)

        # Optional domestic mirror shortcut for non-bundled HF files
        if use_mirror and self.config.hf_mirror_url and manifest.source_type == "hf":
            await self._try_mirror_files(
                manifest, assembler, statuses, on_progress=on_progress, on_status=on_status
            )
            statuses = self.store.get_chunk_statuses(manifest.job_id)

        # Pre-allocate non-finalized sliced files
        slice_file_indices = {
            ch.file_idx for ch in manifest.chunks if ch.kind == ChunkKind.SLICE
        }
        for f_idx in slice_file_indices:
            if not self.store.is_file_finalized(manifest.job_id, f_idx):
                assembler.prepare_file(f_idx)

        queue: asyncio.Queue[ManifestChunk] = asyncio.Queue()
        for ch in manifest.chunks:
            st = statuses.get((ch.file_idx, ch.chunk_idx), "pending")
            if st != "acked":
                queue.put_nowait(ch)

        loop = asyncio.get_running_loop()
        finalize_locks: dict[int, asyncio.Lock] = {f.file_idx: asyncio.Lock() for f in manifest.files}
        errors: list[BaseException] = []

        async def worker() -> None:
            while not errors:
                try:
                    ch = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await self._process_chunk(
                        manifest=manifest,
                        ch=ch,
                        assembler=assembler,
                        loop=loop,
                        finalize_locks=finalize_locks,
                        on_progress=on_progress,
                    )
                except BaseException as exc:
                    errors.append(exc)
                    return
                finally:
                    queue.task_done()

        tasks = [asyncio.create_task(worker()) for _ in range(min(workers_count, max(1, queue.qsize())))]
        if tasks:
            await asyncio.gather(*tasks)

        if errors:
            raise errors[0]

        # Ensure all sliced files are finalized (handles resume where all chunks were already written)
        for f_idx in slice_file_indices:
            if not self.store.is_file_finalized(manifest.job_id, f_idx):
                digest = await loop.run_in_executor(None, assembler.finalize_file, f_idx)
                self.store.mark_file_finalized(manifest.job_id, f_idx, sha256=digest)

        assembler.cleanup_hf_temp()
        shutil.rmtree(self._staging_dir(manifest.job_id), ignore_errors=True)
        self.store.set_job_status(manifest.job_id, "completed")
        return output_dir.resolve()

    async def _try_mirror_files(
        self,
        manifest: Manifest,
        assembler: FileAssembler,
        statuses: dict[tuple[int, int], str],
        *,
        on_progress: Callable[[int], None] | None,
        on_status: Callable[[str], None] | None,
    ) -> None:
        assert self.config.hf_mirror_url is not None
        chunks_by_file: dict[int, list[ManifestChunk]] = {}
        for ch in manifest.chunks:
            if ch.kind == ChunkKind.SLICE:
                chunks_by_file.setdefault(ch.file_idx, []).append(ch)

        loop = asyncio.get_running_loop()
        for mf in manifest.files:
            file_chunks = chunks_by_file.get(mf.file_idx)
            if not file_chunks or self.store.is_file_finalized(manifest.job_id, mf.file_idx):
                continue
            if not all(
                statuses.get((c.file_idx, c.chunk_idx), "pending") == "pending" for c in file_chunks
            ):
                continue
            if on_status:
                on_status(f"Probing domestic mirror for {mf.rel_path}...")
            pp = assembler.part_path(mf.file_idx)
            ok = await try_download_hf_file_from_mirror(
                manifest, mf, pp, self.config.hf_mirror_url, on_bytes=on_progress
            )
            if ok:
                digest = await loop.run_in_executor(None, assembler.finalize_file, mf.file_idx)
                self.store.mark_file_finalized(manifest.job_id, mf.file_idx, sha256=digest)
                for c in file_chunks:
                    self.store.set_chunk_status(manifest.job_id, c.file_idx, c.chunk_idx, "written")
                    await self.transport.ack_chunk(manifest.job_id, c.file_idx, c.chunk_idx)
                    self.store.set_chunk_status(manifest.job_id, c.file_idx, c.chunk_idx, "acked")

    async def _process_chunk(
        self,
        *,
        manifest: Manifest,
        ch: ManifestChunk,
        assembler: FileAssembler,
        loop: asyncio.AbstractEventLoop,
        finalize_locks: dict[int, asyncio.Lock],
        on_progress: Callable[[int], None] | None,
    ) -> None:
        job_id = manifest.job_id
        current_status = self.store.get_chunk_statuses(job_id).get((ch.file_idx, ch.chunk_idx), "pending")

        if current_status == "written":
            # Previously written & fsynced before crash; just send ACK
            await self.transport.ack_chunk(job_id, ch.file_idx, ch.chunk_idx)
            self.store.set_chunk_status(job_id, ch.file_idx, ch.chunk_idx, "acked")
            return

        stage_path = self._staging_chunk_path(job_id, ch.file_idx, ch.chunk_idx)
        max_checksum_attempts = 3

        for attempt in range(1, max_checksum_attempts + 1):
            bytes_reported = 0

            def _cb(n: int) -> None:
                nonlocal bytes_reported
                bytes_reported += n
                if on_progress:
                    on_progress(n)

            # Account for any partial staging bytes already on disk from a previous run
            pre_existing = stage_path.stat().st_size if stage_path.exists() else 0
            if pre_existing > 0 and pre_existing <= ch.length and on_progress:
                on_progress(pre_existing)
                bytes_reported += pre_existing

            try:
                server_sha = await self.transport.download_chunk_to_file(
                    job_id,
                    ch.file_idx,
                    ch.chunk_idx,
                    stage_path,
                    expected_length=ch.length,
                    on_bytes=_cb,
                )
            except ChunkAlreadyAckedError:
                # Already ACKed on server; treat as done if local file already finalized
                self.store.set_chunk_status(job_id, ch.file_idx, ch.chunk_idx, "acked")
                return

            actual_sha = await loop.run_in_executor(None, sha256_file, stage_path)
            if server_sha and actual_sha.lower() != server_sha.lower():
                stage_path.unlink(missing_ok=True)
                if on_progress and bytes_reported > 0:
                    on_progress(-bytes_reported)
                logger.warning(
                    "Chunk %s/%d/%d SHA-256 mismatch (attempt %d/%d): expected %s, got %s",
                    job_id,
                    ch.file_idx,
                    ch.chunk_idx,
                    attempt,
                    max_checksum_attempts,
                    server_sha,
                    actual_sha,
                )
                if attempt >= 2:
                    # Ask VPS to re-fetch from origin
                    await self.transport.nack_chunk(
                        job_id,
                        ch.file_idx,
                        ch.chunk_idx,
                        f"client checksum mismatch: expected {server_sha}, got {actual_sha}",
                    )
                if attempt == max_checksum_attempts:
                    raise ChecksumMismatchError(
                        f"Chunk {job_id}/{ch.file_idx}/{ch.chunk_idx} failed checksum after "
                        f"{max_checksum_attempts} attempts"
                    )
                continue

            # Verified! Write into target file(s) and fsync
            if ch.kind == ChunkKind.BUNDLE:
                finalized = await loop.run_in_executor(
                    None, assembler.write_bundle_from_file, ch.entries, stage_path
                )
                for f_idx, digest in finalized:
                    self.store.mark_file_finalized(job_id, f_idx, sha256=digest)
            else:
                await loop.run_in_executor(
                    None, assembler.write_slice_from_file, ch.file_idx, ch.offset, stage_path
                )

            self.store.set_chunk_status(
                job_id, ch.file_idx, ch.chunk_idx, "written", sha256=actual_sha
            )
            stage_path.unlink(missing_ok=True)

            # ACK to VPS so it immediately deletes the buffered chunk and frees disk space
            await self.transport.ack_chunk(job_id, ch.file_idx, ch.chunk_idx)
            self.store.set_chunk_status(job_id, ch.file_idx, ch.chunk_idx, "acked")

            # If this was the last chunk of a sliced file, verify whole-file hash and rename
            if ch.kind == ChunkKind.SLICE:
                async with finalize_locks[ch.file_idx]:
                    if (
                        not self.store.is_file_finalized(job_id, ch.file_idx)
                        and self.store.are_all_file_chunks_written(job_id, ch.file_idx)
                    ):
                        digest = await loop.run_in_executor(
                            None, assembler.finalize_file, ch.file_idx
                        )
                        self.store.mark_file_finalized(job_id, ch.file_idx, sha256=digest)
            return
