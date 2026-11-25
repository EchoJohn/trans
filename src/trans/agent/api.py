"""FastAPI HTTPS server for trans-agent (VPS side)."""

from __future__ import annotations

import asyncio
import re
import secrets
import shutil
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse

from trans import __version__
from trans.agent.gc import GarbageCollector
from trans.agent.resolvers import ResolverRegistry, create_default_registry
from trans.agent.scheduler import AgentScheduler
from trans.agent.state import AgentStore
from trans.common.config import AgentConfig
from trans.common.models import (
    ChunkAckRequest,
    ChunkNackRequest,
    ChunkStatus,
    CreateJobRequest,
    HealthResponse,
    JobStatus,
    JobSummary,
    Manifest,
)

_RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")
_SERVE_BLOCK_SIZE = 256 * 1024


def _parse_range_header(range_header: str, total_size: int) -> tuple[int, int]:
    """Parse a single byte-range header against total_size. Raises ValueError if invalid."""
    m = _RANGE_RE.match(range_header.strip())
    if not m:
        raise ValueError("Unsupported Range header format")
    start_s, end_s = m.groups()
    if start_s == "" and end_s == "":
        raise ValueError("Empty Range header")
    if start_s == "":
        # Suffix range: last N bytes
        suffix = int(end_s)
        if suffix <= 0:
            raise ValueError("Invalid suffix range")
        start = max(0, total_size - suffix)
        end = total_size - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s != "" else total_size - 1
    if start < 0 or start >= total_size or end < start:
        raise ValueError("Range not satisfiable")
    end = min(end, total_size - 1)
    return start, end


async def _iter_file_range(path: Path, start: int, length: int) -> AsyncIterator[bytes]:
    """Stream bytes [start, start+length) from a chunk file without blocking the event loop."""
    loop = asyncio.get_running_loop()
    with path.open("rb") as f:
        f.seek(start)
        remaining = length
        while remaining > 0:
            to_read = min(remaining, _SERVE_BLOCK_SIZE)
            data = await loop.run_in_executor(None, f.read, to_read)
            if not data:
                break
            remaining -= len(data)
            yield data


def create_app(
    config: AgentConfig,
    *,
    registry: ResolverRegistry | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Create the trans-agent FastAPI application."""
    own_http_client = http_client is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        config.data_dir.mkdir(parents=True, exist_ok=True)
        config.buffer_dir.mkdir(parents=True, exist_ok=True)
        store = AgentStore(config.db_path, config.buffer_dir)
        client = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(connect=30.0, read=120.0, write=60.0, pool=30.0),
            limits=httpx.Limits(max_connections=64, max_keepalive_connections=32),
        )
        reg = registry or create_default_registry()
        scheduler = AgentScheduler(config, store, reg, client)
        gc = GarbageCollector(config, store, scheduler)

        app.state.config = config
        app.state.store = store
        app.state.scheduler = scheduler
        app.state.gc = gc

        await scheduler.start()
        await gc.start()
        try:
            yield
        finally:
            await gc.stop()
            await scheduler.stop()
            if own_http_client:
                await client.aclose()
            store.close()

    app = FastAPI(title="trans-agent", version=__version__, lifespan=lifespan)

    def require_auth(authorization: str | None = Header(default=None)) -> None:
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing Bearer token",
            )
        provided = authorization[len("Bearer ") :].strip()
        if not secrets.compare_digest(provided, config.token):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Invalid token",
            )

    @app.get("/health", response_model=HealthResponse, dependencies=[Depends(require_auth)])
    async def health(request: Request) -> HealthResponse:
        store: AgentStore = request.app.state.store
        stats = store.get_budget_stats()
        try:
            disk_free = shutil.disk_usage(config.buffer_dir).free
        except OSError:
            disk_free = 0
        return HealthResponse(
            version=__version__,
            buffer_dir=str(config.buffer_dir),
            buffer_max_bytes=config.buffer_max_bytes,
            buffer_used_bytes=stats["buffer_used_bytes"],
            buffer_reserved_bytes=stats["buffer_reserved_bytes"],
            disk_free_bytes=disk_free,
            min_free_bytes=config.min_free_bytes,
            active_jobs=stats["active_jobs"],
            ready_chunks=stats["ready_chunks"],
            fetching_chunks=stats["fetching_chunks"],
        )

    @app.post(
        "/jobs",
        response_model=JobSummary,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(require_auth)],
    )
    async def create_job(req: CreateJobRequest, request: Request) -> JobSummary:
        scheduler: AgentScheduler = request.app.state.scheduler
        return await scheduler.submit_job(req)

    @app.get("/jobs", response_model=list[JobSummary], dependencies=[Depends(require_auth)])
    async def list_jobs(request: Request) -> list[JobSummary]:
        store: AgentStore = request.app.state.store
        return store.list_jobs()

    @app.get("/jobs/{job_id}", response_model=JobSummary, dependencies=[Depends(require_auth)])
    async def get_job(job_id: str, request: Request) -> JobSummary:
        store: AgentStore = request.app.state.store
        summary = store.get_job_summary(job_id)
        if not summary:
            raise HTTPException(status_code=404, detail="Job not found")
        return summary

    @app.get("/jobs/{job_id}/manifest", dependencies=[Depends(require_auth)])
    async def get_manifest(job_id: str, request: Request) -> Response:
        store: AgentStore = request.app.state.store
        row = store.get_job_row(job_id)
        if not row:
            raise HTTPException(status_code=404, detail="Job not found")
        job_status = JobStatus(row["status"])
        if job_status == JobStatus.RESOLVING:
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content={"status": job_status.value, "detail": "Job is still resolving"},
            )
        if job_status == JobStatus.FAILED and not row["manifest_json"]:
            raise HTTPException(status_code=500, detail=row["error"] or "Job failed")
        if job_status == JobStatus.CANCELLED and not row["manifest_json"]:
            raise HTTPException(status_code=410, detail="Job was cancelled")
        manifest: Manifest | None = store.get_manifest(job_id)
        if not manifest:
            raise HTTPException(status_code=404, detail="Manifest unavailable")
        return JSONResponse(content=manifest.model_dump(mode="json"))

    @app.delete("/jobs/{job_id}", dependencies=[Depends(require_auth)])
    async def cancel_job(job_id: str, request: Request) -> dict[str, object]:
        scheduler: AgentScheduler = request.app.state.scheduler
        ok = await scheduler.cancel_job(job_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Job not found")
        return {"job_id": job_id, "status": JobStatus.CANCELLED.value}

    @app.get(
        "/chunks/{job_id}/{file_idx}/{chunk_idx}",
        dependencies=[Depends(require_auth)],
    )
    async def get_chunk(
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        request: Request,
        wait: float | None = Query(default=None, ge=0.0, le=120.0),
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        store: AgentStore = request.app.state.store
        scheduler: AgentScheduler = request.app.state.scheduler

        timeout = config.long_poll_timeout_seconds if wait is None else wait
        chunk = await scheduler.wait_for_chunk_ready(job_id, file_idx, chunk_idx, timeout=timeout)
        if not chunk:
            raise HTTPException(status_code=404, detail="Chunk not found")

        job = store.get_job_row(job_id)
        if job and job["status"] == JobStatus.FAILED.value:
            raise HTTPException(status_code=500, detail=job["error"] or "Job failed")
        if job and job["status"] == JobStatus.CANCELLED.value:
            raise HTTPException(status_code=410, detail="Job cancelled")

        ch_status = ChunkStatus(chunk["status"])
        if ch_status == ChunkStatus.ACKED:
            raise HTTPException(status_code=410, detail="Chunk already ACKed and deleted")
        if ch_status != ChunkStatus.READY:
            return JSONResponse(
                status_code=425,
                content={"status": ch_status.value, "detail": "Chunk not ready yet"},
            )

        path = store.chunk_path(job_id, file_idx, chunk_idx)
        if not path.exists():
            # File disappeared unexpectedly; reset and ask client to retry
            await scheduler.nack_chunk(job_id, file_idx, chunk_idx, "buffered file missing")
            return JSONResponse(
                status_code=425,
                content={"status": ChunkStatus.PENDING.value, "detail": "Chunk re-queued"},
            )

        total_size = int(chunk["length"])
        sha256 = chunk["sha256"] or ""
        common_headers = {
            "Accept-Ranges": "bytes",
            "X-Chunk-SHA256": sha256,
            "X-Chunk-Size": str(total_size),
        }

        if total_size == 0:
            return Response(content=b"", status_code=200, media_type="application/octet-stream", headers={
                **common_headers,
                "Content-Length": "0",
            })

        if range_header:
            try:
                start, end = _parse_range_header(range_header, total_size)
            except ValueError as exc:
                raise HTTPException(
                    status_code=416,
                    detail=str(exc),
                    headers={"Content-Range": f"bytes */{total_size}"},
                ) from exc
            length = end - start + 1
            return StreamingResponse(
                _iter_file_range(path, start, length),
                status_code=206,
                media_type="application/octet-stream",
                headers={
                    **common_headers,
                    "Content-Range": f"bytes {start}-{end}/{total_size}",
                    "Content-Length": str(length),
                },
            )

        return StreamingResponse(
            _iter_file_range(path, 0, total_size),
            status_code=200,
            media_type="application/octet-stream",
            headers={
                **common_headers,
                "Content-Length": str(total_size),
            },
        )

    @app.post(
        "/chunks/{job_id}/{file_idx}/{chunk_idx}/ack",
        dependencies=[Depends(require_auth)],
    )
    async def ack_chunk(
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        request: Request,
        body: ChunkAckRequest | None = None,
    ) -> dict[str, object]:
        scheduler: AgentScheduler = request.app.state.scheduler
        existed, completed = await scheduler.ack_chunk(job_id, file_idx, chunk_idx)
        if not existed:
            raise HTTPException(status_code=404, detail="Chunk not found")
        return {"acked": True, "job_completed": completed}

    @app.post(
        "/chunks/{job_id}/{file_idx}/{chunk_idx}/nack",
        dependencies=[Depends(require_auth)],
    )
    async def nack_chunk(
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        body: ChunkNackRequest,
        request: Request,
    ) -> dict[str, object]:
        scheduler: AgentScheduler = request.app.state.scheduler
        changed = await scheduler.nack_chunk(job_id, file_idx, chunk_idx, body.reason)
        if not changed:
            raise HTTPException(status_code=404, detail="Chunk not found or already ACKed")
        return {"requeued": True}

    @app.post("/gc", dependencies=[Depends(require_auth)])
    async def trigger_gc(request: Request) -> dict[str, int]:
        gc: GarbageCollector = request.app.state.gc
        return await gc.run_once()

    return app
