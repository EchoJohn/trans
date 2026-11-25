"""Disk-budgeted sliding-window chunk scheduler for trans-agent."""

from __future__ import annotations

import asyncio
import logging
import shutil
import time
import uuid

import httpx

from trans.agent.prefetcher import Prefetcher
from trans.agent.resolvers import ResolverRegistry
from trans.agent.state import AgentStore, build_manifest
from trans.common.config import AgentConfig
from trans.common.models import ChunkStatus, CreateJobRequest, JobStatus, JobSummary

logger = logging.getLogger("trans.agent.scheduler")


class AgentScheduler:
    """Manages job resolution, disk budget enforcement, priority prefetching, and long-poll wakes."""

    def __init__(
        self,
        config: AgentConfig,
        store: AgentStore,
        registry: ResolverRegistry,
        http_client: httpx.AsyncClient,
    ) -> None:
        self.config = config
        self.store = store
        self.registry = registry
        self.http_client = http_client
        self.prefetcher = Prefetcher(config, store, http_client)

        self._cond = asyncio.Condition()
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

        self._in_flight: dict[tuple[str, int, int], asyncio.Task[None]] = {}
        self._seq_tasks: dict[tuple[str, int], asyncio.Task[None]] = {}
        self._resolve_tasks: dict[str, asyncio.Task[None]] = {}

        # High-priority chunks actively waited on by clients: (job_id, file_idx, chunk_idx) -> timestamp
        self._wanted: dict[tuple[str, int, int], float] = {}
        # Per-chunk events to wake long-polling GET /chunks callers
        self._chunk_events: dict[tuple[str, int, int], asyncio.Event] = {}

    async def start(self) -> None:
        self.store.recover_on_startup()
        self._stop_event.clear()
        self._loop_task = asyncio.create_task(self._schedule_loop(), name="trans-scheduler")
        await self.notify()

    async def stop(self) -> None:
        self._stop_event.set()
        await self.notify()
        tasks: list[asyncio.Task[None]] = []
        if self._loop_task:
            tasks.append(self._loop_task)
        tasks.extend(self._in_flight.values())
        tasks.extend(self._seq_tasks.values())
        tasks.extend(self._resolve_tasks.values())
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._in_flight.clear()
        self._seq_tasks.clear()
        self._resolve_tasks.clear()

    async def notify(self) -> None:
        async with self._cond:
            self._cond.notify_all()

    def _wake_chunk_waiters(self, key: tuple[str, int, int]) -> None:
        ev = self._chunk_events.get(key)
        if ev:
            ev.set()

    def _wake_job_waiters(self, job_id: str) -> None:
        for key, ev in list(self._chunk_events.items()):
            if key[0] == job_id:
                ev.set()

    async def submit_job(self, req: CreateJobRequest) -> JobSummary:
        job_id = uuid.uuid4().hex[:12]
        summary = self.store.create_job(job_id, req.source, req.chunk_size)
        task = asyncio.create_task(self._resolve_job(job_id, req), name=f"resolve-{job_id}")
        self._resolve_tasks[job_id] = task
        task.add_done_callback(lambda _t: self._resolve_tasks.pop(job_id, None))
        return summary

    async def _resolve_job(self, job_id: str, req: CreateJobRequest) -> None:
        try:
            resolved = await self.registry.resolve(
                req.source,
                revision=req.revision,
                include=req.include,
                exclude=req.exclude,
                config=self.config,
                http_client=self.http_client,
            )
            manifest = build_manifest(
                job_id=job_id,
                source_uri=req.source,
                resolved=resolved,
                chunk_size=req.chunk_size,
                bundle_threshold=req.bundle_threshold,
            )
            self.store.populate_resolved_job(job_id, resolved, manifest)
            logger.info(
                "Resolved job %s (%s): %d files, %d chunks, %d bytes",
                job_id,
                req.source,
                len(manifest.files),
                len(manifest.chunks),
                manifest.total_size,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Failed to resolve job %s (%s)", job_id, req.source)
            self.store.set_job_status(job_id, JobStatus.FAILED, str(exc))
            self._wake_job_waiters(job_id)
        finally:
            await self.notify()

    async def cancel_job(self, job_id: str) -> bool:
        row = self.store.get_job_row(job_id)
        if not row:
            return False
        self.store.set_job_status(job_id, JobStatus.CANCELLED, "Cancelled by client")

        # Cancel any running tasks for this job
        rt = self._resolve_tasks.pop(job_id, None)
        if rt:
            rt.cancel()
        for key, task in list(self._in_flight.items()):
            if key[0] == job_id:
                task.cancel()
        for key, task in list(self._seq_tasks.items()):
            if key[0] == job_id:
                task.cancel()
        for key in list(self._wanted.keys()):
            if key[0] == job_id:
                self._wanted.pop(key, None)

        shutil.rmtree(self.store.job_buffer_dir(job_id), ignore_errors=True)
        self._wake_job_waiters(job_id)
        await self.notify()
        return True

    async def ack_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> tuple[bool, bool]:
        existed, completed = self.store.ack_chunk(job_id, file_idx, chunk_idx)
        self._wanted.pop((job_id, file_idx, chunk_idx), None)
        self._chunk_events.pop((job_id, file_idx, chunk_idx), None)
        if existed:
            await self.notify()
        return existed, completed

    async def nack_chunk(self, job_id: str, file_idx: int, chunk_idx: int, reason: str) -> bool:
        changed = self.store.nack_chunk(job_id, file_idx, chunk_idx, reason)
        if changed:
            self._wanted[(job_id, file_idx, chunk_idx)] = time.monotonic()
            await self.notify()
        return changed

    async def wait_for_chunk_ready(
        self,
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        timeout: float,
    ) -> dict | None:
        """Register high-priority interest in a chunk and wait until READY, ACKED, or timeout."""
        key = (job_id, file_idx, chunk_idx)
        self.store.touch_job_activity(job_id)

        chunk = self.store.get_chunk(job_id, file_idx, chunk_idx)
        if not chunk:
            return None
        if chunk["status"] in (ChunkStatus.READY.value, ChunkStatus.ACKED.value):
            return chunk

        self._wanted[key] = time.monotonic()
        ev = self._chunk_events.setdefault(key, asyncio.Event())
        ev.clear()
        await self.notify()

        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            chunk = self.store.get_chunk(job_id, file_idx, chunk_idx)
            job = self.store.get_job_row(job_id)
            if not chunk or not job:
                return None
            if chunk["status"] in (ChunkStatus.READY.value, ChunkStatus.ACKED.value):
                self._wanted.pop(key, None)
                return chunk
            if job["status"] in (JobStatus.FAILED.value, JobStatus.CANCELLED.value):
                self._wanted.pop(key, None)
                return chunk
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return chunk
            ev.clear()
            try:
                await asyncio.wait_for(ev.wait(), timeout=min(remaining, 2.0))
            except asyncio.TimeoutError:
                pass

    def _can_reserve(self, chunk_length: int) -> bool:
        """Check both buffer_max_bytes and real filesystem min_free_bytes."""
        stats = self.store.get_budget_stats()
        reserved = stats["buffer_reserved_bytes"]

        # Buffer budget check (allow single chunk > buffer_max_bytes only if buffer is completely empty)
        if reserved > 0 and reserved + chunk_length > self.config.buffer_max_bytes:
            return False

        # Filesystem free space check
        try:
            disk_free = shutil.disk_usage(self.config.buffer_dir).free
        except OSError:
            return True
        if disk_free - chunk_length < self.config.min_free_bytes:
            return False
        return True

    async def _schedule_loop(self) -> None:
        while not self._stop_event.is_set():
            dispatched = False
            try:
                dispatched = await self._dispatch_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in scheduler loop")

            if dispatched:
                # Immediately try to fill more slots
                await asyncio.sleep(0)
                continue

            async with self._cond:
                if self._stop_event.is_set():
                    break
                try:
                    await asyncio.wait_for(self._cond.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass

    async def _dispatch_once(self) -> bool:
        total_workers = len(self._in_flight) + len(self._seq_tasks)
        if total_workers >= self.config.prefetch_concurrency:
            return False

        pending = self.store.list_pending_chunks_for_active_jobs()
        if not pending:
            return False

        # Prioritize client-wanted chunks first, then natural order
        def sort_key(c: dict) -> tuple[int, float]:
            k = (c["job_id"], int(c["file_idx"]), int(c["chunk_idx"]))
            ts = self._wanted.get(k)
            if ts is not None:
                return (0, ts)
            return (1, 0.0)

        pending.sort(key=sort_key)

        for c in pending:
            if len(self._in_flight) + len(self._seq_tasks) >= self.config.prefetch_concurrency:
                break
            job_id = c["job_id"]
            file_idx = int(c["file_idx"])
            chunk_idx = int(c["chunk_idx"])
            length = int(c["length"])
            supports_range = bool(c["file_supports_range"])

            # Non-Range slice file: hand off to a single sequential streamer for that file
            if file_idx >= 0 and not supports_range:
                seq_key = (job_id, file_idx)
                if seq_key in self._seq_tasks:
                    continue
                if not self._can_reserve(length):
                    continue
                task = asyncio.create_task(
                    self._run_seq_file(job_id, file_idx),
                    name=f"seq-{job_id}-{file_idx}",
                )
                self._seq_tasks[seq_key] = task
                return True

            # Normal Range slice or bundle chunk
            key = (job_id, file_idx, chunk_idx)
            if key in self._in_flight:
                continue
            if not self._can_reserve(length):
                continue

            # Atomically claim PENDING -> FETCHING
            claimed = self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.FETCHING,
                expected_status=ChunkStatus.PENDING,
            )
            if not claimed:
                continue

            task = asyncio.create_task(
                self._run_chunk_fetch(job_id, file_idx, chunk_idx),
                name=f"fetch-{job_id}-{file_idx}-{chunk_idx}",
            )
            self._in_flight[key] = task
            return True

        return False

    async def _run_chunk_fetch(self, job_id: str, file_idx: int, chunk_idx: int) -> None:
        key = (job_id, file_idx, chunk_idx)
        try:
            digest = await self.prefetcher.fetch_chunk(job_id, file_idx, chunk_idx)
            self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.READY,
                sha256=digest,
                expected_status=ChunkStatus.FETCHING,
            )
            self._wake_chunk_waiters(key)
        except asyncio.CancelledError:
            self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.PENDING,
                expected_status=ChunkStatus.FETCHING,
            )
            raise
        except Exception as exc:
            logger.error("Chunk fetch failed permanently for %s: %s", key, exc)
            self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.PENDING,
                last_error=str(exc),
                increment_retries=True,
                expected_status=ChunkStatus.FETCHING,
            )
            self.store.set_job_status(job_id, JobStatus.FAILED, str(exc))
            self._wake_job_waiters(job_id)
        finally:
            self._in_flight.pop(key, None)
            await self.notify()

    async def _run_seq_file(self, job_id: str, file_idx: int) -> None:
        seq_key = (job_id, file_idx)

        async def acquire_budget(chunk_idx: int, length: int) -> bool:
            while not self._stop_event.is_set():
                job = self.store.get_job_row(job_id)
                if not job or job["status"] != JobStatus.ACTIVE.value:
                    return False
                if self._can_reserve(length):
                    ok = self.store.set_chunk_status(
                        job_id,
                        file_idx,
                        chunk_idx,
                        ChunkStatus.FETCHING,
                        expected_status=ChunkStatus.PENDING,
                    )
                    if ok:
                        return True
                    # Check if already ready/acked
                    ch = self.store.get_chunk(job_id, file_idx, chunk_idx)
                    if not ch or ch["status"] != ChunkStatus.PENDING.value:
                        return False
                async with self._cond:
                    try:
                        await asyncio.wait_for(self._cond.wait(), timeout=1.0)
                    except asyncio.TimeoutError:
                        pass
            return False

        async def on_ready(chunk_idx: int, digest: str) -> None:
            self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.READY,
                sha256=digest,
                expected_status=ChunkStatus.FETCHING,
            )
            self._wake_chunk_waiters((job_id, file_idx, chunk_idx))
            await self.notify()

        async def on_reset(chunk_idx: int, reason: str) -> None:
            self.store.set_chunk_status(
                job_id,
                file_idx,
                chunk_idx,
                ChunkStatus.PENDING,
                last_error=reason,
                expected_status=ChunkStatus.FETCHING,
            )
            await self.notify()

        try:
            await self.prefetcher.stream_non_range_file(
                job_id,
                file_idx,
                acquire_chunk_budget=acquire_budget,
                on_chunk_ready=on_ready,
                on_chunk_reset=on_reset,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Sequential stream failed for %s/%d: %s", job_id, file_idx, exc)
            self.store.set_job_status(job_id, JobStatus.FAILED, str(exc))
            self._wake_job_waiters(job_id)
        finally:
            self._seq_tasks.pop(seq_key, None)
            await self.notify()
