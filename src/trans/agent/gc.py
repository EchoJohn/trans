"""Background garbage collector for stalled jobs and orphan chunk files."""

from __future__ import annotations

import asyncio
import logging
import shutil
from datetime import datetime, timedelta, timezone

from trans.agent.scheduler import AgentScheduler
from trans.agent.state import AgentStore
from trans.common.config import AgentConfig

logger = logging.getLogger("trans.agent.gc")


class GarbageCollector:
    def __init__(
        self,
        config: AgentConfig,
        store: AgentStore,
        scheduler: AgentScheduler,
    ) -> None:
        self.config = config
        self.store = store
        self.scheduler = scheduler
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="trans-gc")

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def run_once(self) -> dict[str, int]:
        stalled_count = 0
        orphan_dirs = 0

        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=self.config.stalled_timeout_seconds)
        ).isoformat()
        for job_id in self.store.find_stalled_jobs(cutoff):
            logger.info("Marking inactive job %s as STALLED and freeing buffered chunks", job_id)
            self.store.stall_job(job_id)
            stalled_count += 1

        active_ids = self.store.get_active_job_ids()
        if self.store.buffer_dir.exists():
            for child in self.store.buffer_dir.iterdir():
                if child.is_dir() and child.name not in active_ids:
                    shutil.rmtree(child, ignore_errors=True)
                    orphan_dirs += 1

        if stalled_count > 0:
            await self.scheduler.notify()
        return {"stalled_jobs": stalled_count, "orphan_dirs_removed": orphan_dirs}

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=max(5, self.config.gc_interval_seconds)
                )
            except asyncio.TimeoutError:
                pass
            if self._stop.is_set():
                break
            try:
                await self.run_once()
            except Exception:
                logger.exception("GC sweep failed")
